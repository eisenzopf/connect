//! One upper bound on committed Store journal work. Only an ordinary
//! durable write transaction may seed it. The Store's existing commit hook
//! discards it before another writer could observe any changed legacy rows.
use super::*;

#[derive(Clone, Copy)]
pub(super) struct Usage {
    unowned: u64,
    events: u64,
    pub(super) facts: u64,
}

impl Book {
    pub(crate) fn invalidate(&self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).usage = None;
    }

    pub(super) fn usage(&self, c: &Connection) -> durable::Result<Usage> {
        let unowned = crate::authority_facts::unowned_writes();
        if let Some(usage) = self.lock()?.usage.filter(|u| u.unowned == unowned) {
            return Ok(usage);
        }
        // Never cache a count from an ordinary Store transaction which
        // could have tentatively pruned rows and might still roll back.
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
        let usage = Usage {
            unowned,
            events: used.checked_add(legacy).ok_or(durable::Error::Busy)?,
            facts,
        };
        self.lock()?.usage = Some(usage);
        Ok(usage)
    }
}

impl Totals {
    // Earlier jobs in this group can already have spent held rows. Their
    // writes are in usage, but other writers must see their holds until COMMIT.
    pub(super) fn check(&self, usage: Usage, needed: u64, limit: u64) -> durable::Result<()> {
        let remaining = self
            .charged
            .events
            .checked_sub(self.covered)
            .ok_or(durable::Error::Storage)?;
        if usage
            .events
            .checked_add(remaining)
            .and_then(|n| n.checked_add(needed))
            .is_some_and(|n| n <= limit)
        {
            Ok(())
        } else {
            Err(durable::Error::Busy)
        }
    }

    pub(super) fn delivery(&mut self, rows: u64, covered: u64) -> durable::Result<()> {
        if let Some(usage) = &mut self.usage {
            usage.events = usage
                .events
                .checked_add(rows)
                .ok_or(durable::Error::Storage)?;
        }
        self.covered += covered;
        Ok(())
    }
}
