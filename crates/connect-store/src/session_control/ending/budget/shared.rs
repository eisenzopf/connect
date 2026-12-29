//! Check actual journal occupancy in the ordered writer's transaction.
//! Rust owns reservations and committed device delivery occupancy.
use super::*;
use std::sync::MutexGuard;

#[derive(Clone, Copy)]
struct Usage {
    events: u64,
}

impl Book {
    fn usage(&self, c: &Connection) -> durable::Result<Usage> {
        // Bootstrap and a foreign writer epoch require reconstruction
        // under the same exclusive writer interval as this reservation.
        let (events, _) = self.activate(c).map_err(|_| durable::Error::Storage)?;
        Ok(Usage { events })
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

    /// Transfer consumable permits to an operation's mandatory hold.
    /// Keep the ledger locked until the caller installs that operation.
    /// The immediate append draws its own permits later in this transaction.
    pub(super) fn hold(
        &self,
        c: &Connection,
        op: durable::OpKey,
        promised: u64,
        immediate: u64,
        limit: u64,
    ) -> durable::Result<MutexGuard<'_, Totals>> {
        let rows = promised
            .checked_add(immediate)
            .ok_or(durable::Error::Busy)?;
        let mut t = self.permits(c, rows, limit, Some(op))?;
        t.charged = t
            .charged
            .checked_add(promised)
            .ok_or(durable::Error::Busy)?;
        t.ordinary.permits -= promised;
        Ok(t)
    }

    pub(super) fn spend_ordinary(
        &self,
        c: &Connection,
        rows: u64,
        limit: u64,
    ) -> durable::Result<()> {
        self.permits(c, rows, limit, None)?.ordinary.permits -= rows;
        Ok(())
    }

    fn permits(
        &self,
        c: &Connection,
        rows: u64,
        limit: u64,
        admission: Option<durable::OpKey>,
    ) -> durable::Result<MutexGuard<'_, Totals>> {
        // Only this ordered worker can add holds or spend permits while
        // SQLite excludes competing writers. Never carry a lock over SQL.
        if c.transaction_state(Some(rusqlite::DatabaseName::Main))
            .map_err(|_| durable::Error::Storage)?
            != rusqlite::TransactionState::Write
            || crate::authority_facts::active_owner(c).is_some()
        {
            return Err(durable::Error::Storage);
        }
        let t = self.lock()?;
        if admission.is_some_and(|op| t.reserved(op)) {
            return Err(durable::Error::Conflict("duplicate connection reservation"));
        }
        let batch = &t.ordinary;
        if batch.limit == limit
            && batch.unowned == crate::authority_facts::unowned_writes()
            && batch.permits >= rows
        {
            return Ok(t);
        }
        drop(t);
        let usage = self.usage(c)?;
        let mut t = self.lock()?;
        t.refill(usage, rows, limit)?;
        Ok(t)
    }
}

impl Totals {
    /// Shared by the nonblocking admission hint and the definitive writer
    /// check. Retirement can exhaust the ordinary budget, leaving zero room.
    pub(super) fn journal_room(&self, events: u64, limit: u64) -> durable::Result<u64> {
        let mandatory = self
            .charged
            .checked_sub(self.covered)
            .and_then(|held| held.checked_add(self.sessions.promised.rows))
            .ok_or(durable::Error::Storage)?;
        limit
            .checked_sub(events)
            .and_then(|n| n.checked_sub(self.addressed))
            .and_then(|n| n.checked_sub(mandatory))
            .ok_or(durable::Error::Busy)
    }

    /// A permit batch covers at least this request, even for a large
    /// fan-out. Pending deliveries already in this group have spent their
    /// own holds and are included in the transaction's occupancy.
    fn refill(&mut self, usage: Usage, rows: u64, limit: u64) -> durable::Result<()> {
        let available = self.journal_room(usage.events, limit)?;
        if available < rows {
            return Err(durable::Error::Busy);
        }
        self.ordinary = Allowance {
            permits: available
                .min(crate::events::JOURNAL_WRITE_BATCH as u64)
                .max(rows),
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
