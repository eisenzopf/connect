//! Installation-scoped identity authority. A principal binding is part of
//! the signed creation decision. The directory publishes only after COMMIT
//! and rebuilds from installation parents and signed decisions at activation.
use crate::operations::application;
use connect_protocol::{provisioning::ProvisioningOutcome, Error, Identity, Result};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

mod projection;
#[cfg(test)]
mod tests;
pub(crate) use projection::register;

fn err<T>(_: T) -> Error {
    Error::storage()
}
fn conflict() -> Error {
    Error::new("conflict", "Identity or principal is already assigned")
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Person {
    pub id: String,
    pub alias: String,
    pub tenant_id: String,
    pub kind: String,
    pub display_name: Option<String>,
    pub capabilities: Vec<String>,
    pub revoked: bool,
    pub revision: i64,
    pub keys: Option<(i64, i64)>,
}
impl Person {
    pub(crate) fn identity(self) -> Identity {
        Identity {
            id: self.id,
            alias: self.alias,
            capabilities: self.capabilities,
        }
    }
    pub(crate) fn outcome(&self) -> Result<ProvisioningOutcome> {
        Ok(ProvisioningOutcome::Identity {
            identity_id: self.id.clone(),
            alias: self.alias.clone(),
            identity_kind: serde_json::from_value(serde_json::Value::String(self.kind.clone()))
                .map_err(err)?,
            revision: self.revision.try_into().map_err(err)?,
            revoked: self.revoked,
        })
    }
}

fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Person> {
    Ok(Person {
        id: r.get(0)?,
        alias: r.get(1)?,
        capabilities: serde_json::from_str(&r.get::<_, String>(2)?)
            .map_err(|_| rusqlite::Error::InvalidQuery)?,
        tenant_id: r.get(3)?,
        kind: r.get(4)?,
        display_name: r.get(5)?,
        revoked: r.get(6)?,
        revision: r.get(7)?,
        keys: match (r.get::<_, Option<i64>>(8)?, r.get::<_, Option<i64>>(9)?) {
            (Some(t), Some(p)) if t > 0 && p > 0 => Some((t, p)),
            (None, None) => None,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
    })
}
#[derive(Default)]
struct State {
    installation: String,
    people: HashMap<String, Arc<Person>>,
    // Only these principals could have a credential before activation.
    // Journal-created identities never acquire a legacy SQL parent.
    bootstrap: std::collections::HashSet<String>,
    aliases: HashMap<String, String>,
    tenants: HashMap<String, i64>,
    tenant_names: HashMap<i64, String>,
    principals: HashMap<i64, (i64, String)>,
    owners: HashMap<(i64, String), i64>,
    last_tenant: i64,
    last_principal: i64,
}
impl State {
    fn tenant(&mut self, name: &str, key: i64) -> Result<()> {
        if key <= 0
            || name.is_empty()
            || self.tenants.get(name).is_some_and(|k| *k != key)
            || self.tenant_names.get(&key).is_some_and(|n| n != name)
        {
            return Err(Error::storage());
        }
        self.last_tenant = self.last_tenant.max(key);
        self.tenants.insert(name.into(), key);
        self.tenant_names.insert(key, name.into());
        Ok(())
    }
    fn principal(&mut self, id: &str, (t, p): (i64, i64)) -> Result<()> {
        let owner = (t, id.to_owned());
        if p <= 0
            || id.is_empty()
            || !self.tenant_names.contains_key(&t)
            || self.principals.get(&p).is_some_and(|prior| prior != &owner)
            || self.owners.get(&owner).is_some_and(|prior| *prior != p)
        {
            return Err(Error::storage());
        }
        self.last_principal = self.last_principal.max(p);
        self.principals.insert(p, owner.clone());
        self.owners.insert(owner, p);
        Ok(())
    }
    fn next(&self, person: &Person) -> Result<(i64, i64)> {
        let t = self
            .tenants
            .get(&person.tenant_id)
            .copied()
            .or_else(|| self.last_tenant.checked_add(1))
            .ok_or_else(Error::storage)?;
        let p = self
            .owners
            .get(&(t, person.id.clone()))
            .copied()
            .or_else(|| self.last_principal.checked_add(1))
            .ok_or_else(Error::storage)?;
        Ok((t, p))
    }
}

#[derive(Default)]
pub(crate) struct Directory(RwLock<State>);
impl Directory {
    #[cfg(test)]
    pub(crate) fn person_for_test(&self, alias: &str) -> Person {
        let state = self.0.read().unwrap();
        let mut found = state.people.values().filter(|p| p.alias == alias);
        let person = Person::clone(found.next().unwrap());
        assert!(found.next().is_none());
        person
    }
    /// Only the person's own state. Memberships and credentials stay as they
    /// are, which no provisioning command leaves behind.
    #[cfg(test)]
    pub(crate) fn revoke_person_for_test(&self, id: &str) {
        let mut state = self.0.write().unwrap();
        Arc::make_mut(state.people.get_mut(id).unwrap()).revoked = true;
    }

    pub(crate) fn bootstrap(&self, c: &Connection) -> Result<()> {
        let mut state = self.0.write().map_err(err)?;
        state.installation = c
            .query_row(
                "SELECT id FROM main.installation WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(err)?;
        let mut tenants = c
            .prepare("SELECT tenant_id,tenant_k FROM main.durable_tenants")
            .map_err(err)?;
        let mut rows = tenants.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            state.tenant(&r.get::<_, String>(0).map_err(err)?, r.get(1).map_err(err)?)?;
        }
        let mut principals = c
            .prepare("SELECT principal_id,tenant_k,principal_k FROM main.durable_principals")
            .map_err(err)?;
        let mut rows = principals.query([]).map_err(err)?;
        while let Some(r) = rows.next().map_err(err)? {
            state.principal(
                &r.get::<_, String>(0).map_err(err)?,
                (r.get(1).map_err(err)?, r.get(2).map_err(err)?),
            )?;
        }
        let mut q=c.prepare("SELECT id,alias,capabilities,tenant_id,kind,display_name,revoked,revision,durable_tenant_k,durable_principal_k FROM main.identities").map_err(err)?;
        for p in q.query_map([], row).map_err(err)? {
            let person = p.map_err(err)?;
            state.bootstrap.insert(person.id.clone());
            if let Some((t, k)) = person.keys {
                if state.tenants.get(&person.tenant_id) != Some(&t)
                    || state.principals.get(&k) != Some(&(t, person.id.clone()))
                {
                    return Err(Error::storage());
                }
            }
            if state
                .aliases
                .insert(person.alias.clone(), person.id.clone())
                .is_some()
                || state
                    .people
                    .insert(person.id.clone(), Arc::new(person))
                    .is_some()
            {
                return Err(Error::storage());
            }
        }
        Ok(())
    }
    pub(crate) fn has_bootstrap_identity(&self, id: &str) -> Result<bool> {
        Ok(self.0.read().map_err(err)?.bootstrap.contains(id))
    }
    pub(crate) fn tenant_address(&self, name: &str) -> Result<i64> {
        self.0
            .read()
            .map_err(err)?
            .tenants
            .get(name)
            .copied()
            .ok_or_else(Error::storage)
    }
    pub(crate) fn installation(&self) -> Result<String> {
        Ok(self.0.read().map_err(err)?.installation.clone())
    }
    pub(crate) fn unassigned(&self) -> Result<Vec<Person>> {
        let state = self.0.read().map_err(err)?;
        let mut result: Vec<_> = state
            .people
            .values()
            .filter(|p| !p.revoked && p.keys.is_none())
            .map(|p| p.as_ref().clone())
            .collect();
        result.sort_unstable_by(|a, b| (&a.tenant_id, &a.id).cmp(&(&b.tenant_id, &b.id)));
        Ok(result)
    }
    /// Whether this identity was ever installed, in `tenant` when given. A
    /// withdrawn identity still owns the history it produced.
    pub(crate) fn contains(&self, id: &str, tenant: Option<&str>) -> Result<bool> {
        Ok(self
            .0
            .read()
            .map_err(err)?
            .people
            .get(id)
            .is_some_and(|p| tenant.is_none_or(|tenant| p.tenant_id == tenant)))
    }
    /// Resolve both identities under one read lock. A personal device still
    /// needs a same-tenant provisioner, but does not use its account.
    pub(crate) fn endpoint_principals(
        &self,
        tenant: &str,
        identity: &str,
        route_owner: &str,
        personal: bool,
    ) -> Result<bool> {
        let state = self.0.read().map_err(err)?;
        Ok(state
            .people
            .get(identity)
            .is_some_and(|person| person.tenant_id == tenant && !person.revoked)
            && state
                .people
                .get(route_owner)
                .is_some_and(|owner| owner.tenant_id == tenant && (personal || !owner.revoked)))
    }

    pub(crate) fn get(&self, id: &str) -> Result<Person> {
        let state = self.0.read().map_err(err)?;
        state
            .people
            .get(id)
            .map(|p| p.as_ref().clone())
            .ok_or_else(Error::forbidden)
    }
    /// Read both principals under one guard. A withdrawn or out-of-tenant
    /// alias is indistinguishable from an unknown one.
    pub(crate) fn resolve(&self, issuer: &str, alias: &str) -> Result<Identity> {
        let state = self.0.read().map_err(err)?;
        let owner = state
            .people
            .get(issuer)
            .filter(|p| !p.revoked)
            .ok_or_else(Error::forbidden)?;
        let id = state.aliases.get(alias).ok_or_else(Error::forbidden)?;
        let target = state.people.get(id).ok_or_else(Error::storage)?;
        if target.revoked || target.tenant_id != owner.tenant_id {
            return Err(Error::forbidden());
        }
        Ok(target.as_ref().clone().identity())
    }
    // The caller serializes key and alias proposals with resources.writer
    // from this check through the post-commit install, or holds activation.
    pub(crate) fn create(
        &self,
        id: &str,
        alias: &str,
        tenant: &str,
        kind: &str,
        name: Option<String>,
    ) -> Result<Person> {
        let state = self.0.read().map_err(err)?;
        if state.aliases.contains_key(alias) || state.people.contains_key(id) {
            return Err(conflict());
        }
        let mut p = Person {
            id: id.into(),
            alias: alias.into(),
            tenant_id: tenant.into(),
            kind: kind.into(),
            display_name: name,
            capabilities: vec!["messaging".into()],
            revision: 0,
            revoked: false,
            keys: None,
        };
        p.keys = Some(state.next(&p)?);
        Ok(p)
    }
    pub(crate) fn bind(&self, mut p: Person) -> Result<Person> {
        let state = self.0.read().map_err(err)?;
        if p.keys.is_some() || p.revoked || state.people.get(&p.id).map(Arc::as_ref) != Some(&p) {
            return Err(conflict());
        }
        p.keys = Some(state.next(&p)?);
        Ok(p)
    }
    pub(crate) fn install(&self, p: Person, binding: bool) -> Result<()> {
        let mut state = self.0.write().map_err(err)?;
        let (t, k) = p.keys.ok_or_else(Error::storage)?;
        if p.revoked || p.alias.is_empty() || p.id.is_empty() {
            return Err(Error::storage());
        }
        if binding {
            let mut prior = p.clone();
            prior.keys = None;
            if state.people.get(&p.id).map(Arc::as_ref) != Some(&prior) {
                return Err(Error::storage());
            }
        } else if state.people.contains_key(&p.id)
            || state.aliases.contains_key(&p.alias)
            || p.revision != 0
            || p.capabilities != ["messaging"]
        {
            return Err(Error::storage());
        }
        state.tenant(&p.tenant_id, t)?;
        state.principal(&p.id, (t, k))?;
        state.aliases.insert(p.alias.clone(), p.id.clone());
        state.people.insert(p.id.clone(), Arc::new(p));
        Ok(())
    }
    pub(crate) fn withdraw(&self, id: &str, revision: u64) -> Result<()> {
        let mut state = self.0.write().map_err(err)?;
        let p = Arc::make_mut(state.people.get_mut(id).ok_or_else(Error::storage)?);
        let revision = i64::try_from(revision).map_err(err)?;
        if p.revoked || p.revision.checked_add(1) != Some(revision) {
            return Err(Error::storage());
        }
        p.revoked = true;
        p.revision = revision;
        Ok(())
    }
}

/// Preparing principal keys publishes the directory before the remaining
/// reducers. A failed or offline activation must never reopen parent writes.
pub(crate) fn require_unmounted(c: &Connection) -> Result<()> {
    if crate::authority_facts::active_owner(c).is_some_and(|owner| owner.identities.get().is_some())
    {
        return Err(Error::storage());
    }
    Ok(())
}

pub(crate) fn lookup(c: &Connection, id: &str) -> Result<Person> {
    if let Some(owner) = crate::authority_facts::active_owner(c) {
        if let Some(index) = owner.identities.get() {
            crate::authority_facts::used_process_state();
            return index.get(id);
        }
    }
    c.query_row("SELECT id,alias,capabilities,tenant_id,kind,display_name,revoked,revision,durable_tenant_k,durable_principal_k FROM identities WHERE id=?1",
        [id],row).optional().map_err(err)?.ok_or_else(Error::forbidden)
}

pub(crate) fn keys(c: &Connection, id: &str, tenant: &str) -> Result<(i64, i64)> {
    let p = lookup(c, id)?;
    if p.revoked || p.tenant_id != tenant {
        return Err(Error::forbidden());
    }
    p.keys.ok_or_else(Error::storage)
}

impl crate::Store {
    /// Establish stable numeric ownership before dependent domain recovery.
    /// Activation is serialized with writer binding. Each missing installation
    /// parent gets a signed assignment once, including a parent whose first
    /// credential already exists. A partial startup resumes from the journal.
    pub fn prepare_runtime_identities(&self, writer: &connect_durable::Durable) -> Result<()> {
        let owner = self.runtime_ownership.activation_owner(&self.path)?;
        if !writer.journals_to(self.transition_database()) {
            return Err(Error::forbidden());
        }
        let _activation = owner.session_activation.lock().map_err(err)?;
        owner.check_physical(&self.path)?;
        // Order the handoff ahead of the initial snapshot, even when an
        // installation has already loaded its identities for another handle.
        writer.seal_identity_setup().map_err(err)?;
        if owner.identities.get().is_some() {
            return Ok(());
        }
        let mut c = self.connection()?;
        let directory = Arc::new(Directory::default());
        directory.bootstrap(&c)?;
        crate::provisioning::journal::recover_identities(&c, writer, &directory)?;
        for prior in directory.unassigned()? {
            let person = directory.bind(prior)?;
            let tx = c
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(err)?;
            crate::provisioning::journal::register(tx, writer, &owner, &directory, person, true)?;
        }
        owner.check(&self.path)?;
        owner.identities.set(directory).map_err(err)?;
        crate::provisioning::resources::install_authority(&c)?;
        Ok(())
    }
}
