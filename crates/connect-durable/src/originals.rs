//! One installation-wide admission namespace. Only the ordered writer sees
//! provisional entries. The normal savepoint undo log removes them on refusal.
//! Store commands awaiting cutover share the same SQLite writer fence.
use crate::worker::Undo;
use crate::{Command, Error, Result, Tx};
use sha2::{Digest, Sha256};
use std::collections::HashMap;

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub(crate) struct Name(pub(crate) [u8; 32]);

impl Name {
    pub(crate) fn new(tenant: i64, actor: i64, id: &[u8]) -> Self {
        // Fixed-width scope followed by the unmodified ID bytes. The
        // binding belongs to this installation and never carries a grant.
        Self(
            Sha256::new()
                .chain_update(tenant.to_be_bytes())
                .chain_update(actor.to_be_bytes())
                .chain_update(id)
                .finalize()
                .into(),
        )
    }
}

#[derive(Eq, PartialEq)]
pub(crate) enum Owner {
    Operation,
    Journal,
    Expired(Box<(Command, [u8; 32])>),
}

pub(crate) struct Originals {
    pub(crate) store:
        Option<std::sync::Arc<std::sync::Mutex<crate::movement::store_originals::StoreOriginals>>>,
    pub(crate) pending: Vec<crate::movement::store_originals::Change>,
    names: HashMap<Name, Owner>,
    pub(crate) principals: HashMap<i64, i64>,
    pub(crate) addresses: crate::provisioning::Addresses,
    pub(crate) retired: std::sync::Arc<crate::replacement_expiry::Index>,
}

impl Originals {
    pub(crate) fn new(retired: std::sync::Arc<crate::replacement_expiry::Index>) -> Self {
        Self {
            names: HashMap::new(),
            store: None,
            pending: Vec::new(),
            principals: HashMap::new(),
            addresses: Default::default(),
            retired,
        }
    }

    pub(crate) fn restore(&mut self, name: Name, owner: Owner) -> Result<()> {
        if self.names.insert(name, owner).is_some() {
            return Err(Error::Conflict("ambiguous operation owner"));
        }
        Ok(())
    }

    pub(crate) fn occupied(&self, name: Name) -> bool {
        self.names.contains_key(&name)
    }
    pub(crate) fn release(&mut self, name: Name) {
        self.names.remove(&name);
    }

    pub(crate) fn operation_names(&self) -> impl Iterator<Item = Name> + '_ {
        self.names
            .iter()
            .filter_map(|(&name, owner)| matches!(owner, Owner::Operation).then_some(name))
    }

    pub(crate) fn holds_operation(&self, name: Name) -> bool {
        matches!(self.names.get(&name), Some(Owner::Operation))
    }

    pub(crate) fn check_operation(
        &self,
        name: Name,
        command: Command,
        digest: &[u8; 32],
    ) -> Result<()> {
        match self.names.get(&name) {
            None | Some(Owner::Operation) => Ok(()),
            Some(Owner::Expired(witness)) if **witness == (command, *digest) => Err(Error::Gone),
            Some(_) => Err(Error::Conflict("operation ID already in use")),
        }
    }

    pub(crate) fn retire(&mut self, name: Name, command: Command, digest: [u8; 32]) -> Result<()> {
        if !self.holds_operation(name) {
            return Err(Error::Conflict("missing operation for expiry"));
        }
        self.names
            .insert(name, Owner::Expired(Box::new((command, digest))));
        Ok(())
    }
    pub(crate) fn undo_expiry(&mut self, name: Name) {
        self.names.insert(name, Owner::Operation);
    }
}

impl Tx<'_> {
    /// A private decision may only reference a retained original. A
    /// maintenance job could retire a target after command admission.
    pub fn require_operation_target(&self, tenant: i64, actor: i64, id: &[u8]) -> Result<()> {
        let name = Name::new(tenant, actor, id);
        match self.live.originals.names.get(&name) {
            Some(Owner::Operation) => Ok(()),
            Some(Owner::Expired(_)) => Err(Error::Gone),
            _ => Err(Error::NotFound),
        }
    }

    pub(crate) fn expire_original(
        &mut self,
        name: Name,
        command: Command,
        digest: [u8; 32],
        witness: Option<crate::replacement_expiry::Witness>,
    ) -> Result<()> {
        if let Err(error) = self.live.originals.retire(name, command, digest) {
            return self.poison(error);
        }
        self.undo.push(Undo::Expired(name, witness));
        Ok(())
    }

    pub(crate) fn claim_original(&mut self, name: Name, owner: Owner) -> Result<()> {
        if self.live.originals.names.contains_key(&name) {
            return self.poison(Error::Conflict("operation ID already in use"));
        }
        let operation = matches!(owner, Owner::Operation);
        self.live.originals.names.insert(name, owner);
        self.undo.push(Undo::Original(name, operation));
        Ok(())
    }
}
