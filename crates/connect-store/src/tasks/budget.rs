//! Protect terminal work in each independent durable capacity budget.
use connect_protocol::{Error, Result};
use rusqlite::Connection;

// Both budgets promise one slot per live task or operation. The remaining
// obligations differ. Count each contributor once in the caller's transaction.
// No count survives the call. SQLite can use its COUNT fast path on both logs.
macro_rules! charges {
    ($specific:literal) => {
        concat!(
            "SELECT
                (SELECT COUNT(*) FROM tasks WHERE state IN ('ready','running','waiting')),
                (SELECT COUNT(*) FROM operations WHERE ledger_version=1
                   AND state NOT IN ('completed','cancelled','failed')),",
            $specific
        )
    };
}

// A first uncertain observation consumes its extra fanout, leaving cleanup
// protected. Cancellation consumes its own reservation independently.
const JOURNAL: &str = charges!(
    "(SELECT COUNT(*) FROM journal),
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
     (SELECT COUNT(*) FROM native_dtmf_deliveries WHERE disposition IS NULL)"
);

// The first explicit cancel decision needs a separate receipt.
const RECEIPTS: &str = charges!(
    "(SELECT COUNT(*) FROM native_admission_sources n
        JOIN operations o ON o.record_id=n.operation_record_id
        WHERE o.state NOT IN ('completed','cancelled','failed') AND o.cancel_requested=0),
     (SELECT COUNT(*) FROM native_stream_operations n
        JOIN operations o ON o.record_id=n.operation_record_id
        WHERE o.state NOT IN ('completed','cancelled','failed') AND o.cancel_requested=0)"
);

fn outstanding(c: &Connection, sql: &'static str) -> Result<u64> {
    // Keep checked integer accounting in Rust. Summing the columns in SQL
    // could promote an overflow to floating point.
    crate::authority_facts::one(c, sql, &[], |row| {
        (0..row.as_ref().column_count()).try_fold(Some(0u64), |sum, i| {
            let n: u64 = row.get(i)?;
            Ok(sum.and_then(|prior| prior.checked_add(n)))
        })
    })?
    .ok_or_else(Error::storage)
}

/// Occupancy outside the Rust Session ledger, including outstanding cleanup.
pub(crate) fn journal_usage(c: &Connection) -> Result<u64> {
    outstanding(c, JOURNAL)
}

pub(crate) fn journal(c: &Connection, limit: u64, additional: u64) -> Result<bool> {
    let (held, _) = crate::session_control::ending::budget::pending(c);
    Ok(journal_usage(c)?
        .checked_add(held)
        .and_then(|n| n.checked_add(additional))
        .is_some_and(|n| n <= limit))
}

pub(crate) fn receipts(c: &Connection, limit: u64, consumed: u64, additional: u64) -> Result<bool> {
    Ok(outstanding(c, RECEIPTS)?
        .checked_add(consumed)
        .and_then(|n| n.checked_add(additional))
        .is_some_and(|n| n <= limit))
}
