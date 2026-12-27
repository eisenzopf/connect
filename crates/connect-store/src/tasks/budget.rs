//! Protect terminal work in each independent durable capacity budget.
use crate::session_control::ending::budget::Book;
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use std::sync::Arc;

// Both budgets promise one slot per live task or operation. The remaining
// obligations differ. One statement reads every contributor from the same
// snapshot: shared promises, journal charges, receipt charges, then bytes.
// A first uncertain observation consumes its extra fanout, leaving cleanup
// protected. Cancellation consumes its own reservation independently.
// The first explicit cancel decision needs a separate receipt.
const FOLD: &str = "SELECT
     (SELECT COUNT(*) FROM tasks WHERE state IN ('ready','running','waiting')),
     (SELECT COUNT(*) FROM operations WHERE ledger_version=1
        AND state NOT IN ('completed','cancelled','failed')),
     (SELECT COUNT(*) FROM journal),
     (SELECT COUNT(*) FROM task_events),
     (SELECT COALESCE(SUM(
          CASE WHEN o.state='unknown' THEN n.terminal_reserve ELSE 2*n.terminal_reserve+1 END
          + CASE WHEN o.cancel_requested=1 THEN 0 ELSE 1 END),0)
        FROM native_admission_sources n JOIN operations o ON o.record_id=n.operation_record_id
        WHERE o.state NOT IN ('completed','cancelled','failed')),
     (SELECT COALESCE(SUM(n.terminal_reserve),0)
        FROM native_connection_lifetimes life
        JOIN native_admission_sources n ON n.operation_record_id=life.operation_record_id
        WHERE life.retired=0),
     (SELECT COALESCE(SUM(
          CASE o.state WHEN 'accepted' THEN 3 WHEN 'preparing' THEN 2 ELSE 1 END
          + CASE WHEN o.cancel_requested=1 THEN 0 ELSE 2 END),0)
        FROM native_stream_operations n JOIN operations o ON o.record_id=n.operation_record_id
        WHERE o.state NOT IN ('completed','cancelled','failed')),
     (SELECT COUNT(*) FROM native_data_writes WHERE disposition IS NULL),
     (SELECT COUNT(*) FROM native_dtmf_deliveries WHERE disposition IS NULL),
     (SELECT COUNT(*) FROM operations),
     (SELECT COUNT(*) FROM task_requests),
     (SELECT COUNT(*) FROM native_admission_sources n
        JOIN operations o ON o.record_id=n.operation_record_id
        WHERE o.state NOT IN ('completed','cancelled','failed') AND o.cancel_requested=0),
     (SELECT COUNT(*) FROM native_stream_operations n
        JOIN operations o ON o.record_id=n.operation_record_id
        WHERE o.state NOT IN ('completed','cancelled','failed') AND o.cancel_requested=0),
     (SELECT COALESCE(SUM(length(CAST(body AS BLOB))),0) FROM messages)";
const SHARED: std::ops::Range<usize> = 0..2;
const JOURNAL: std::ops::Range<usize> = 2..9;
const RECEIPTS: std::ops::Range<usize> = 9..13;
const BYTES: usize = 13;

/// The SQLite part of the installation's durable capacity.
pub(crate) struct Fold {
    pub(crate) events: u64,
    pub(crate) receipts: u64,
    pub(crate) bytes: u64,
}

/// Cold reconstruction under exclusive writer custody. Only the one Rust
/// budget calls this. Every admission reads that budget instead.
pub(crate) fn fold(c: &Connection) -> Result<Fold> {
    // Keep checked integer accounting in Rust. Summing the columns in SQL
    // could promote an overflow to floating point.
    let (events, receipts, bytes) = c
        .query_row(FOLD, [], |row| {
            let sum = |own: std::ops::Range<usize>| {
                SHARED.chain(own).try_fold(Some(0u64), |sum, i| {
                    let n: u64 = row.get(i)?;
                    Ok::<_, rusqlite::Error>(sum.and_then(|prior| prior.checked_add(n)))
                })
            };
            Ok((sum(JOURNAL)?, sum(RECEIPTS)?, row.get(BYTES)?))
        })
        .map_err(|_| Error::storage())?;
    let work = super::journal::installed(c);
    let with_live = |n: Option<u64>| {
        let n = n.ok_or_else(Error::storage)?;
        work.as_ref().map_or(Ok(n), |index| index.adjust_usage(n))
    };
    Ok(Fold {
        events: with_live(events)?,
        receipts: with_live(receipts)?,
        bytes,
    })
}

#[cfg(test)]
pub(crate) fn restore(c: &Connection) -> Result<(u64, u64)> {
    let fold = fold(c)?;
    Ok((fold.events, fold.receipts))
}

/// The one owner of these counts. Inside a write transaction it is exact:
/// SQLite excludes every other debit, and an invalidated count is rebuilt
/// first. A reader sees the same resident count, and must not admit on it:
/// another writer's uncommitted change can be included. With no owner, or
/// with no valid count outside a writer, refuse. Never count the database.
fn live(c: &Connection) -> Result<Arc<Book>> {
    let owner = crate::authority_facts::active_owner(c).ok_or_else(|| {
        Error::new(
            "authority-unavailable",
            "Durable capacity has no installation owner",
        )
    })?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let book = owner.facts().session_budget().clone();
    if c.transaction_state(Some(rusqlite::DatabaseName::Main))
        .map_err(|_| Error::storage())?
        == rusqlite::TransactionState::Write
    {
        book.activate(c)?;
    }
    Ok(book)
}

fn occupancy(c: &Connection) -> Result<(u64, u64)> {
    live(c)?.occupancy()?.ok_or_else(rebuilding)
}

fn rebuilding() -> Error {
    Error::new(
        "authority-busy",
        "Durable capacity awaits its next writer transaction",
    )
}

pub(crate) fn journal(c: &Connection, limit: u64, additional: u64) -> Result<bool> {
    let (held, _) = crate::session_control::ending::budget::pending(c);
    Ok(occupancy(c)?
        .0
        .checked_add(held)
        .and_then(|n| n.checked_add(additional))
        .is_some_and(|n| n <= limit))
}

pub(crate) fn receipts(c: &Connection, limit: u64, additional: u64) -> Result<bool> {
    let (_, consumed) = crate::session_control::ending::budget::pending(c);
    Ok(occupancy(c)?
        .1
        .checked_add(consumed)
        .and_then(|n| n.checked_add(additional))
        .is_some_and(|n| n <= limit))
}

/// Message bodies in the ordinary table and in the immutable journal share
/// one ceiling.
pub(crate) fn message_bytes(c: &Connection, limit: u64, additional: u64) -> Result<bool> {
    Ok(live(c)?
        .message_bytes()?
        .ok_or_else(rebuilding)?
        .checked_add(additional)
        .is_some_and(|n| n <= limit))
}
