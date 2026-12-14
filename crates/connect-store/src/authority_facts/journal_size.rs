//! How many events the journal can hold at most, without counting them again.
//!
//! One changed row adds at most one event. So the last count plus every row
//! changed since is an upper bound, and the events are counted again only when
//! that bound no longer fits.
use super::{footprint, ACTIVE};
use crate::installation_ownership::InstallationOwnership;
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};

const COUNT: &str = "SELECT (SELECT COUNT(*) FROM journal)+(SELECT COUNT(*) FROM task_events)";

#[derive(Clone, Copy)]
struct Counted {
    events: u64,
    unowned: u64,
    /// Rows that ended Units had changed, and rows this connection had.
    ended: u64,
    connection: usize,
    changes: u64,
}
#[derive(Default)]
pub(crate) struct Size(Mutex<Option<Counted>>, AtomicU64);

/// A Unit changed this many rows, committed or not.
pub(crate) fn changed(owner: &InstallationOwnership, rows: u64) {
    owner.facts().2 .1.fetch_add(rows, Ordering::AcqRel);
}

/// Whether the events `journal` holds satisfy `enough`, which must be true for
/// fewer events whenever it is true for more.
pub(crate) fn fits(
    connection: &Connection,
    mut enough: impl FnMut(u64) -> Result<bool>,
) -> Result<bool> {
    let owner = owner(connection);
    let now = |owner: &InstallationOwnership, events| Counted {
        events,
        unowned: super::UNOWNED.load(Ordering::Acquire),
        ended: owner.facts().2 .1.load(Ordering::Acquire),
        connection: connection as *const Connection as usize,
        changes: connection.total_changes(),
    };
    if let Some(owner) = &owner {
        let last = *owner.facts().2 .0.lock().map_err(|_| Error::storage())?;
        let most = last.and_then(|last| {
            let now = now(owner, 0);
            (last.connection == now.connection && last.unowned == now.unowned).then_some(())?;
            let ended = now.ended.checked_sub(last.ended)?;
            let own = now.changes.checked_sub(last.changes)?;
            last.events.checked_add(ended)?.checked_add(own)
        });
        if let Some(most) = most {
            if enough(most)? {
                return Ok(true);
            }
        }
    }
    let events: u64 = connection
        .prepare_cached(COUNT)
        .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
        .map_err(|_| Error::storage())?;
    if let Some(owner) = owner.as_ref().filter(|_| may_publish(connection)) {
        *owner.facts().2 .0.lock().map_err(|_| Error::storage())? = Some(now(owner, events));
    }
    enough(events)
}

// A retention delete can be rolled back after an exact count. Only seed
// the bound before this Unit writes anything, under SQLite's writer lock.
// Counts after a mutation still answer their own caller in this transaction.
fn may_publish(c: &Connection) -> bool {
    let tag = c as *const _ as usize;
    c.transaction_state(Some(rusqlite::DatabaseName::Main))
        .is_ok_and(|state| state == rusqlite::TransactionState::Write)
        && ACTIVE
            .try_with(|active| {
                active
                    .borrow()
                    .iter()
                    .filter(|e| e.connection == tag)
                    .all(|entry| entry.written == c.total_changes())
            })
            .unwrap_or(false)
}

/// Only inside a Unit: its end is what reports the rows it changed.
fn owner(connection: &Connection) -> Option<Arc<InstallationOwnership>> {
    if !footprint::in_unit() {
        return None;
    }
    active_owner(connection)
}

pub(crate) fn active_owner(connection: &Connection) -> Option<Arc<InstallationOwnership>> {
    let tag = connection as *const Connection as usize;
    ACTIVE
        .try_with(|active| {
            let active = active.borrow();
            let entry = active.iter().rev().find(|e| e.connection == tag)?;
            Some(entry.owner.clone())
        })
        .ok()?
}
