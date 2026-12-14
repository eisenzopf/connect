//! Check actual journal occupancy in the ordered writer's transaction.
//! The Rust ledger owns outstanding reservations only.
use super::*;

#[derive(Clone, Copy)]
pub(super) struct Usage {
    events: u64,
    pub(super) facts: u64,
}

impl Book {
    pub(super) fn usage(&self, c: &Connection) -> durable::Result<Usage> {
        if crate::authority_facts::active_owner(c).is_some()
            || c.transaction_state(Some(rusqlite::DatabaseName::Main))
                .map_err(|_| durable::Error::Storage)?
                != rusqlite::TransactionState::Write
        {
            return Err(durable::Error::Storage);
        }
        let (used, facts): (u64, u64) = c
            .prepare_cached(
                "SELECT (SELECT COUNT(*) FROM journal)+(SELECT COUNT(*) FROM task_events),
                    (SELECT COUNT(*) FROM session_participant_facts)",
            )
            .and_then(|mut s| s.query_row([], |r| Ok((r.get(0)?, r.get(1)?))))
            .map_err(|_| durable::Error::Storage)?;
        let legacy =
            crate::tasks::budget::outstanding_journal(c).map_err(|_| durable::Error::Storage)?;
        Ok(Usage {
            events: used.checked_add(legacy).ok_or(durable::Error::Busy)?,
            facts,
        })
    }
}

/// Consumable ordinary append permits in the ordered writer. Unlike a
/// terminal promise, these are preemptible: another Store writer can use
/// the space, and discards the entire outstanding batch before COMMIT.
/// No row, aggregate query result or projection is kept between calls.
#[derive(Default)]
pub(super) struct Allowance {
    permits: u64,
    limit: u64,
    unowned: u64,
}

impl Book {
    pub(crate) fn preempt(&self) {
        self.totals().ordinary = Allowance::default();
    }

    pub(super) fn spend_ordinary(
        &self,
        c: &Connection,
        rows: u64,
        limit: u64,
    ) -> durable::Result<()> {
        // Only the ordered worker can draw from this batch, while SQLite
        // excludes competing writers. Never carry a lock over SQL.
        if c.transaction_state(Some(rusqlite::DatabaseName::Main))
            .map_err(|_| durable::Error::Storage)?
            != rusqlite::TransactionState::Write
            || crate::authority_facts::active_owner(c).is_some()
        {
            return Err(durable::Error::Storage);
        }
        {
            let mut t = self.lock()?;
            let batch = &mut t.ordinary;
            if batch.limit == limit
                && batch.unowned == crate::authority_facts::unowned_writes()
                && batch.permits >= rows
            {
                batch.permits -= rows;
                return Ok(());
            }
        }
        let usage = self.usage(c)?;
        let mut t = self.lock()?;
        t.reserve(usage, 0, rows, limit)?;
        t.ordinary.permits -= rows;
        Ok(())
    }
}

impl Totals {
    /// Issue at most one ordinary journal batch in addition to the mandatory
    /// terminal holds. Pending deliveries already in this group have spent
    /// their own holds and are included in the transaction's occupancy.
    pub(super) fn reserve(
        &mut self,
        usage: Usage,
        promised: u64,
        immediate: u64,
        limit: u64,
    ) -> durable::Result<()> {
        let mandatory = self
            .charged
            .events
            .checked_sub(self.covered)
            .ok_or(durable::Error::Storage)?;
        let available = limit
            .checked_sub(usage.events)
            .and_then(|n| n.checked_sub(mandatory))
            .and_then(|n| n.checked_sub(promised))
            .filter(|n| *n >= immediate)
            .ok_or(durable::Error::Busy)?;
        self.ordinary = Allowance {
            permits: available
                .min(crate::events::JOURNAL_WRITE_BATCH as u64)
                .max(immediate),
            limit,
            unowned: crate::authority_facts::unowned_writes(),
        };
        Ok(())
    }
    pub(super) fn delivery(&mut self, covered: u64) -> durable::Result<()> {
        self.covered = self
            .covered
            .checked_add(covered)
            .ok_or(durable::Error::Storage)?;
        Ok(())
    }
}
