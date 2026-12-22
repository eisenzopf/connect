//! A shared Store changes ownership once, after its imports. Freeze public
//! receipt identities in the same transaction as the bounded inventory.
//! Neither writer can observe another writer’s provisional reservations.
use super::*;
use crate::check::storage;
use crate::provisioning::Assignment;
use crate::session_journal::{SUBJECT_DIRECTORY, SUBJECT_RETENTION};
use crate::worker::Undo;
use crate::Tx;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

type Hash = [u8; 32];
fn scope(domain: &[u8], name: &[u8]) -> Hash {
    // Length-prefix the public namespace. Numeric principal keys can be
    // assigned later, including after a historical owner's revocation.
    Sha256::new()
        .chain_update((domain.len() as u64).to_be_bytes())
        .chain_update(domain)
        .chain_update(name)
        .finalize()
        .into()
}

#[derive(Default)]
pub(crate) struct StoreOriginals {
    tenants: HashMap<i64, Hash>,
    principals: HashMap<i64, (i64, Hash)>,
    historical: HashSet<Hash>,
    physical: HashSet<Name>,
    // Only names that are still held by an imported or transitional
    // operation. Journal device names have their own lifetime directory.
    offers: HashSet<String>,
}

pub(crate) enum Change {
    Tenant(i64, Hash),
    Principal(i64, i64, Hash),
    Physical(Name),
    Offer(String, bool),
}

fn conflict() -> Error {
    Error::Conflict("operation ID already in use")
}

impl StoreOriginals {
    fn restore(c: &Connection, originals: &Originals, limit: u64) -> Result<Self> {
        let mut index = Self::default();
        crate::provisioning::visit_tenant_names(c, |key, id| {
            index
                .tenants
                .insert(key, Sha256::digest(id.as_bytes()).into());
            Ok(())
        })?;
        for (id, key) in &originals.addresses.tenants {
            let hash = Sha256::digest(id.as_bytes()).into();
            if index
                .tenants
                .insert(*key, hash)
                .is_some_and(|old| old != hash)
            {
                return Err(Error::Invalid("ambiguous tenant address"));
            }
        }
        let mut by_scope = HashMap::new();
        let mut register = |tenant: i64, actor: i64, id: &str| -> Result<()> {
            let hash = scope(
                index.tenants.get(&tenant).ok_or(Error::Storage)?,
                id.as_bytes(),
            );
            if originals.principals.get(&actor) != Some(&tenant)
                || by_scope
                    .insert(hash, (tenant, actor))
                    .is_some_and(|old| old != (tenant, actor))
                || index
                    .principals
                    .insert(actor, (tenant, hash))
                    .is_some_and(|old| old != (tenant, hash))
            {
                return Err(Error::Invalid("ambiguous principal address"));
            }
            Ok(())
        };
        crate::provisioning::visit_principal_names(c, &mut register)?;
        for ((tenant, id), actor) in &originals.addresses.principals {
            register(*tenant, *actor, id)?;
        }
        // Legacy tables are never consulted again by a mounted append.
        // Read only name columns, stopping at the first excess receipt.
        let mut legacy = c
            .prepare("SELECT tenant_id,owner_id,operation_id FROM main.operations")
            .map_err(storage)?;
        let mut rows = legacy.query([]).map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            if index.historical.len() as u64 >= limit {
                return Err(Error::Invalid("Store receipt budget"));
            }
            let text = |i: usize| {
                row.get_ref(i)
                    .map_err(storage)?
                    .as_str()
                    .map_err(|_| Error::Storage)
            };
            let owner = scope(&Sha256::digest(text(0)?.as_bytes()), text(1)?.as_bytes());
            let operation = text(2)?.as_bytes();
            if by_scope
                .get(&owner)
                .is_some_and(|(t, a)| originals.occupied(Name::new(*t, *a, operation)))
                || !index.historical.insert(scope(&owner, operation))
            {
                return Err(conflict());
            }
        }
        crate::operations::visit_original_names(c, |name, offer| {
            if index.physical.len() as u64 >= limit {
                return Err(Error::Invalid("physical receipt budget"));
            }
            if !originals.holds_operation(name) || !index.physical.insert(name) {
                return Err(conflict());
            }
            if offer.is_some_and(|id| !index.offers.insert(id)) {
                return Err(conflict());
            }
            Ok(())
        })?;
        Ok(index)
    }

    fn owner(&self, tenant: i64, actor: i64, pending: &[Change]) -> Result<Hash> {
        if let Some(&(t, hash)) = self.principals.get(&actor) {
            return (t == tenant).then_some(hash).ok_or_else(conflict);
        }
        pending
            .iter()
            .rev()
            .find_map(|change| match change {
                Change::Principal(t, a, hash) if (*t, *a) == (tenant, actor) => Some(*hash),
                _ => None,
            })
            .ok_or_else(conflict)
    }

    pub(super) fn external(
        &self,
        facts: &[Fact],
        assignment: Option<&Assignment>,
        names: &[Name],
    ) -> Result<()> {
        if names.iter().any(|name| self.physical.contains(name)) {
            return Err(conflict());
        }
        self.check(facts, assignment, &[])
    }

    pub(crate) fn check(
        &self,
        facts: &[Fact],
        assignment: Option<&Assignment>,
        pending: &[Change],
    ) -> Result<()> {
        if let Some(a) = assignment {
            let tenant: Hash = Sha256::digest(a.tenant_id.as_bytes()).into();
            let owner = scope(&tenant, a.id.as_bytes());
            if self
                .principals
                .get(&a.principal)
                .is_some_and(|prior| *prior != (a.tenant, owner))
                || self
                    .tenants
                    .get(&a.tenant)
                    .is_some_and(|prior| *prior != tenant)
            {
                return Err(Error::Invalid("crossed identity binding"));
            }
        }
        for f in facts {
            let (Phase::Immediate { mutation_id, .. } | Phase::Admission { mutation_id, .. }) =
                &f.phase
            else {
                continue;
            };
            if matches!(f.subject_kind, SUBJECT_RETENTION | SUBJECT_DIRECTORY)
                || f.is_record_policy()
                || f.is_idle_close()
                || f.is_system_route()
            {
                continue;
            }
            let owner = if let Some(a) = assignment.filter(|a| {
                a.principal == f.actor_k
                    && a.tenant == f.tenant_k
                    && f.subject_k == f.actor_k
                    && mutation_id.starts_with("identity_binding_")
            }) {
                scope(&Sha256::digest(a.tenant_id.as_bytes()), a.id.as_bytes())
            } else {
                self.owner(f.tenant_k, f.actor_k, pending)?
            };
            if !self.historical.is_empty()
                && self
                    .historical
                    .contains(&scope(&owner, mutation_id.as_bytes()))
            {
                return Err(conflict());
            }
        }
        Ok(())
    }

    pub(super) fn publish_binding(&mut self, a: &Assignment) {
        let tenant = *self
            .tenants
            .entry(a.tenant)
            .or_insert_with(|| Sha256::digest(a.tenant_id.as_bytes()).into());
        self.principals
            .insert(a.principal, (a.tenant, scope(&tenant, a.id.as_bytes())));
    }

    pub(super) fn publish(&mut self, changes: &mut Vec<Change>) {
        for change in changes.drain(..) {
            match change {
                Change::Tenant(t, hash) => {
                    self.tenants.insert(t, hash);
                }
                Change::Principal(t, p, hash) => {
                    self.principals.insert(p, (t, hash));
                }
                Change::Physical(name) => {
                    self.physical.insert(name);
                }
                Change::Offer(id, true) => {
                    self.offers.insert(id);
                }
                Change::Offer(id, false) => {
                    self.offers.remove(&id);
                }
            }
        }
    }
}

// The pre-cutover Store allows fresh names on other open connections.
// The guards touch only the retired relation. No journal trigger, DML,
// temporary cache or connection-local flag stands between the two owners.
fn freeze(c: &Connection) -> Result<()> {
    for (suffix, event) in [
        ("insert", "INSERT"),
        ("reassign", "UPDATE OF tenant_id,owner_id,operation_id"),
        ("delete", "DELETE"),
    ] {
        let name = format!("retired_operations_{suffix}_v1");
        let sql = format!("CREATE TRIGGER {name} BEFORE {event} ON operations BEGIN SELECT RAISE(ABORT,'operation names have moved to the journal'); END");
        let current = c.query_row(
            "SELECT sql FROM main.sqlite_schema WHERE type='trigger' AND name=?1 AND tbl_name='operations'",
            [&name], |row| row.get::<_,String>(0),
        ).optional().map_err(storage)?;
        match current {
            Some(stored) if stored != sql => {
                return Err(Error::Invalid("invalid operation name guard"))
            }
            Some(_) => (),
            None => c.execute_batch(&sql).map_err(storage)?,
        }
    }
    Ok(())
}

impl crate::Durable {
    /// For the installed Store's name veto only. Read under the same
    /// publication lock as commit_group, including uncertain outcomes.
    pub fn store_offer_name_taken(&self, id: &str) -> Result<bool> {
        crate::check::id(id, "connection_id")?;
        let head = self.sequence().head()?;
        let store = head
            .store
            .as_ref()
            .ok_or(Error::Storage)?
            .lock()
            .map_err(|_| Error::Storage)?;
        Ok(store.offers.contains(id))
    }
}

impl Sequence {
    pub(crate) fn mount_originals(
        &self,
        connection: &mut Connection,
        keys: &mut crate::keys::Keys,
        originals: &mut Originals,
        limit: u64,
    ) -> Result<()> {
        if !keys.shared_operations {
            return Err(Error::Invalid("missing Store operations"));
        }
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        self.adopt(keys, originals)?;
        let mut head = self.head()?;
        if head.store.is_some() {
            return Err(Error::Conflict("operation names already mounted"));
        }
        let index = Arc::new(Mutex::new(StoreOriginals::restore(&tx, originals, limit)?));
        freeze(&tx)?;
        if tx.commit().is_err() {
            head.fenced = true;
            return Err(Error::Storage);
        }
        originals.store = Some(index.clone());
        head.store = Some(index);
        Ok(())
    }
}

impl Tx<'_> {
    fn stage_name(&mut self, change: Change) {
        self.live.originals.pending.push(change);
        self.undo.push(Undo::StoreName);
    }

    pub(crate) fn stage_physical(&mut self, name: Name) {
        if self.live.originals.store.is_some() {
            self.stage_name(Change::Physical(name));
        }
    }

    pub(crate) fn stage_store_offer(&mut self, id: &str, occupied: bool) {
        if self.live.originals.store.is_some() {
            self.stage_name(Change::Offer(id.to_owned(), occupied));
        }
    }

    pub(crate) fn stage_tenant(&mut self, tenant: i64, id: &str) {
        if self.live.originals.store.is_some() {
            self.stage_name(Change::Tenant(tenant, Sha256::digest(id.as_bytes()).into()));
        }
    }

    pub(crate) fn stage_principal(&mut self, tenant: i64, actor: i64, id: &str) -> Result<()> {
        let originals = &self.live.originals;
        let Some(store) = originals.store.as_ref() else {
            return Ok(());
        };
        let hash = {
            let store = store.lock().map_err(|_| Error::Storage)?;
            let domain = store
                .tenants
                .get(&tenant)
                .or_else(|| {
                    originals
                        .pending
                        .iter()
                        .rev()
                        .find_map(|change| match change {
                            Change::Tenant(t, hash) if *t == tenant => Some(hash),
                            _ => None,
                        })
                })
                .ok_or(Error::Storage)?;
            scope(domain, id.as_bytes())
        };
        self.stage_name(Change::Principal(tenant, actor, hash));
        Ok(())
    }

    pub(crate) fn check_store_owner(&self, tenant: i64, actor: i64, id: &[u8]) -> Result<()> {
        let originals = &self.live.originals;
        if let Some(store) = &originals.store {
            let store = store.lock().map_err(|_| Error::Storage)?;
            let hash = store.owner(tenant, actor, &originals.pending)?;
            if !store.historical.is_empty() && store.historical.contains(&scope(&hash, id)) {
                return Err(conflict());
            }
        }
        Ok(())
    }
}
