//! What an open transaction read after its own first change.
//!
//! Only that transaction may use it, until it changes what the fact was read
//! from. When the transaction commits, what still holds is the committed state
//! and joins the shared facts; when it is undone, all of it is dropped.
use super::{footprint, Fact, Key};
use rusqlite::Connection;
use std::{cell::RefCell, collections::HashMap};

struct Pending {
    fact: Fact,
    /// Statements this thread and rows this connection had when it was read.
    point: u64,
    changes: u64,
}
thread_local! {
    static PENDING: RefCell<HashMap<(usize, Key), Pending>> = RefCell::default();
}
fn tag(connection: &Connection) -> usize {
    connection as *const Connection as usize
}

pub(super) fn get(known: &footprint::Known, connection: &Connection, key: &Key) -> Option<Fact> {
    let at = (tag(connection), key.clone());
    let (fact, point, changes) = PENDING
        .try_with(|pending| {
            let pending = pending.borrow();
            let found = pending.get(&at)?;
            Some((found.fact.clone(), found.point, found.changes))
        })
        .ok()??;
    let written = footprint::unit_since(known, connection, point)?;
    // Rows changed by a statement that has not finished yet, so has no name.
    if written.is_empty() && connection.total_changes() != changes {
        return None;
    }
    let sources = fact.sources.as_ref()?;
    (!sources.iter().any(|source| written.alters(source))).then_some(fact)
}

/// `point` and `changes` as they were before the fact was read.
pub(super) fn keep(connection: &Connection, key: Key, fact: Fact, point: u64, changes: u64) {
    if fact.sources.is_none() || connection.total_changes() != changes {
        return;
    }
    let _ = PENDING.try_with(|pending| {
        let mut pending = pending.borrow_mut();
        if pending.len() >= super::MAX_FACTS {
            pending.clear();
        }
        let entry = Pending {
            fact,
            point,
            changes,
        };
        pending.insert((tag(connection), key), entry);
    });
}

/// The Unit is over. Every fact of its connection leaves here; those that no
/// later statement altered are returned.
pub(crate) fn settle(
    known: Option<&footprint::Known>,
    connection: &Connection,
    statements: Option<&footprint::Texts>,
) -> Vec<(Key, Fact)> {
    let tag = tag(connection);
    let taken: Vec<_> = PENDING
        .try_with(|pending| {
            let mut pending = pending.borrow_mut();
            let keys: Vec<_> = pending.keys().filter(|key| key.0 == tag).cloned().collect();
            keys.into_iter()
                .filter_map(|key| pending.remove(&key).map(|entry| (key.1, entry)))
                .collect()
        })
        .unwrap_or_default();
    let (Some(known), Some(statements)) = (known, statements) else {
        return Vec::new();
    };
    // Most were read at the same few points between two changes.
    let mut written = HashMap::new();
    taken
        .into_iter()
        .filter_map(|(key, entry)| {
            let written = written
                .entry(entry.point)
                .or_insert_with(|| {
                    footprint::since(known, connection, entry.point, statements.clone())
                })
                .as_ref()?;
            if written.is_empty() && connection.total_changes() != entry.changes {
                return None;
            }
            let sources = entry.fact.sources.as_ref()?;
            (!sources.iter().any(|source| written.alters(source))).then_some((key, entry.fact))
        })
        .collect()
}
