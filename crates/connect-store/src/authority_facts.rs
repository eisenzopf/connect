//! Committed authority facts kept in memory while one runtime owns the Store.
//!
//! The installation lock excludes every other writing process, and each write
//! here passes one SQL Unit. TEMP triggers drop all facts when a statement
//! touches an authority table, and nothing is cached again until that Unit
//! ends. A revocation is therefore seen by the first read after its commit.
//! A fact is a row, never a grant: expiry, scopes and file custody are still
//! checked by every caller.
use crate::installation_ownership::InstallationOwnership;
use connect_protocol::{Error, Result};
use rusqlite::{functions::FunctionFlags, Connection};
use std::{
    any::Any,
    cell::RefCell,
    collections::HashMap,
    marker::PhantomData,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

const CHANGE: &str = "connect_store_authority_fact_v1";
const MAX_FACTS: usize = 8_192;
/// Every table a cached fact reads, and the columns whose update changes one.
const TABLES: [(&str, &str); 11] = [
    ("identities", ""),
    ("credentials", ""),
    ("user_delegations", ""),
    ("participants", ""),
    ("conversations", " OF id,tenant_id"),
    ("audience_resources", ""),
    ("resource_audiences", ""),
    ("message_audiences", ""),
    ("artifact_audiences", ""),
    ("history_shares", ""),
    ("history_share_items", ""),
];

/// Changes by a handle that had no installation owner to tell.
static UNOWNED: AtomicU64 = AtomicU64::new(0);

type Key = (&'static str, Vec<Box<str>>);

#[derive(Default)]
pub(crate) struct Facts(Mutex<Inner>);
#[derive(Default)]
struct Inner {
    epoch: u64,
    /// Units that changed a fact and have not ended. Nothing is cached then.
    changing: u64,
    unowned: u64,
    rows: HashMap<Key, Arc<dyn Any + Send + Sync>>,
}
impl Inner {
    fn drop_facts(&mut self) {
        self.epoch += 1;
        self.rows.clear();
    }
    /// The epoch new reads belong to, or none while a change is in progress.
    fn current(&mut self) -> Option<u64> {
        let unowned = UNOWNED.load(Ordering::Acquire);
        if self.unowned != unowned {
            self.unowned = unowned;
            self.drop_facts();
        }
        (self.changing == 0).then_some(self.epoch)
    }
}
impl Facts {
    fn current(&self) -> Option<u64> {
        self.0.lock().ok()?.current()
    }
}

/// One SQL Unit's change to a fact, held from its first row until the Unit has
/// committed or rolled back.
pub(crate) struct Change(Option<Arc<InstallationOwnership>>);
impl Change {
    pub(crate) fn begin(owner: Option<Arc<InstallationOwnership>>) -> Self {
        match &owner {
            // A poisoned map stays unused, so every read goes to SQL.
            Some(owner) => {
                if let Ok(mut inner) = owner.facts().0.lock() {
                    inner.changing += 1;
                    inner.drop_facts();
                }
            }
            None => {
                UNOWNED.fetch_add(1, Ordering::AcqRel);
            }
        }
        Self(owner)
    }
}
impl Drop for Change {
    fn drop(&mut self) {
        match &self.0 {
            Some(owner) => {
                if let Ok(mut inner) = owner.facts().0.lock() {
                    inner.changing -= 1;
                    inner.drop_facts();
                }
            }
            None => {
                UNOWNED.fetch_add(1, Ordering::AcqRel);
            }
        }
    }
}

struct Active {
    id: u64,
    connection: usize,
    owner: Arc<InstallationOwnership>,
    epoch: Option<u64>,
}
thread_local! {
    // SQL guards stay on the thread that took them, so this names the facts
    // that belong to a borrowed Connection without changing every reader.
    static ACTIVE: RefCell<Vec<Active>> = const { RefCell::new(Vec::new()) };
}
static NEXT: AtomicU64 = AtomicU64::new(0);

/// Facts may be used on this connection until the guard drops. Take it before
/// the first read: that fixes the oldest state a transaction here can see.
#[must_use]
pub(crate) struct Interval {
    id: u64,
    _thread: PhantomData<*const ()>,
}
impl Interval {
    pub(crate) fn begin(
        connection: &Connection,
        owner: Option<&Arc<InstallationOwnership>>,
    ) -> Option<Self> {
        let owner = owner?.clone();
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let epoch = owner.facts().current();
        ACTIVE
            .try_with(|active| {
                active.borrow_mut().push(Active {
                    id,
                    connection: connection as *const Connection as usize,
                    owner,
                    epoch,
                })
            })
            .ok()?;
        Some(Self {
            id,
            _thread: PhantomData,
        })
    }
}
impl Drop for Interval {
    fn drop(&mut self) {
        // Release the owner outside the borrow: its last drop runs callbacks.
        let ended = ACTIVE.try_with(|active| {
            let mut active = active.borrow_mut();
            let at = active.iter().rposition(|entry| entry.id == self.id)?;
            Some(active.remove(at))
        });
        drop(ended);
    }
}

/// Read one committed fact from memory, or with `load` and remember it.
/// Errors are never remembered.
pub(crate) fn read<T: Clone + Send + Sync + 'static>(
    connection: &Connection,
    kind: &'static str,
    key: &[&str],
    load: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let tag = connection as *const Connection as usize;
    let found = ACTIVE
        .try_with(|active| {
            let mut active = active.borrow_mut();
            let entry = active.iter_mut().rev().find(|e| e.connection == tag)?;
            let current = entry.owner.facts().current();
            if entry.epoch != current && connection.is_autocommit() {
                // No transaction pins an older state, so this read is current.
                entry.epoch = current;
            }
            let epoch = entry.epoch.filter(|_| entry.epoch == current)?;
            Some((entry.owner.clone(), epoch))
        })
        .ok()
        .flatten();
    let Some((owner, epoch)) = found else {
        return load();
    };
    let key = (kind, key.iter().map(|part| Box::from(*part)).collect());
    let known = {
        let mut inner = owner.facts().0.lock().map_err(|_| Error::storage())?;
        if inner.current() == Some(epoch) {
            inner.rows.get(&key).cloned()
        } else {
            None
        }
    };
    if let Some(value) = known {
        return value
            .downcast_ref::<T>()
            .cloned()
            .ok_or_else(Error::storage);
    }
    let value = load()?;
    if let Ok(mut inner) = owner.facts().0.lock() {
        if inner.current() == Some(epoch) {
            if inner.rows.len() >= MAX_FACTS {
                inner.rows.clear();
            }
            inner.rows.insert(key, Arc::new(value.clone()));
        }
    }
    Ok(value)
}

/// `changed` runs for every changed row and keeps one `Change` for its Unit.
/// The statement fails if it cannot: an unseen change must not commit.
pub(crate) fn register(
    connection: &Connection,
    changed: impl Fn() -> bool + Send + 'static,
) -> Result<()> {
    connection
        .create_scalar_function(CHANGE, 0, FunctionFlags::SQLITE_UTF8, move |_| {
            if changed() {
                Ok(1_i64)
            } else {
                Err(rusqlite::Error::InvalidQuery)
            }
        })
        .map_err(|_| Error::storage())
}

/// TEMP triggers are connection-local, so every writable handle installs them.
pub(crate) fn install_triggers(connection: &Connection) -> Result<()> {
    let mut sql = String::new();
    for (table, columns) in TABLES {
        for (name, event) in [
            ("insert", "INSERT".to_owned()),
            ("update", format!("UPDATE{columns}")),
            ("delete", "DELETE".to_owned()),
        ] {
            sql.push_str(&format!(
                "CREATE TEMP TRIGGER IF NOT EXISTS connect_fact_{table}_{name}
                 AFTER {event} ON main.{table} BEGIN SELECT {CHANGE}(); END;\n"
            ));
        }
    }
    connection.execute_batch(&sql).map_err(|_| Error::storage())
}

#[cfg(test)]
mod tests;
