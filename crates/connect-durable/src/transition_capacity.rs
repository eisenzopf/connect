//! Installation-wide promises belong to the accepting transaction. A
//! savepoint error, proved rollback or abandoned job drops only its
//! provisional changes. Previously committed promises survive until spent.
use crate::{
    AcceptIntent, Command, Error, OpKey, OperationRecord, OperationSource, Result,
    TransitionJournal, Tx,
};
use rusqlite::Connection;
use std::sync::Arc;

pub trait TransitionCapacity: Send + Sync {
    /// Opening supplies (database path or URI, uses private memory VFS).
    /// At activation and transaction commit, None requests a current owner
    /// using only live process state, with no I/O or blocking. Custody lasts
    /// through setup or transaction settlement.
    fn installation_lease(
        &self,
        _opening: Option<(&std::path::Path, bool)>,
    ) -> Result<Option<Arc<dyn Send + Sync>>> {
        Ok(None)
    }

    /// Reserve exclusive ownership of the in-memory installation counters.
    /// An opening attempt cannot replace a running writer's pending holds.
    /// This token does not extend the lifetime of the authority owner.
    fn claim_writer(&self) -> Result<Option<Box<dyn Send>>> {
        Ok(None)
    }

    /// Recover the exact addressed device and movement delivery count
    /// from the validated journal fold before accepting commands.
    fn restore_deliveries(
        &self,
        _rows: u64,
        _application_receipts: u64,
        _holds: &mut dyn Iterator<Item = &OperationRecord>,
    ) -> Result<()> {
        Ok(())
    }
    /// Charge the addressed rows consumed by journal-only operations. The
    /// transaction has already checked their holds or ordinary allowance.
    fn record_deliveries(&self, _rows: u64) -> Result<()> {
        Ok(())
    }
    fn rollback_deliveries(&self, _rows: u64) {}
    /// Count the rows of a call's membership and lifecycle facts. Nothing
    /// checked them against an allowance, so an implementation that hands
    /// out permits ahead of time must work them out again.
    fn record_session_deliveries(&self, rows: u64) -> Result<()> {
        self.record_deliveries(rows)
    }

    /// Account for one batch of a Session's membership journal. A new
    /// invitation is refused with [`Error::Busy`] unless its rows, its
    /// receipt and everything it promises fit beside every other promise.
    /// Every other command is counted and never refused. The rows
    /// themselves follow through [`Self::record_deliveries`].
    fn charge_session(&self, _db: &Connection, _charge: &SessionCharge) -> Result<()> {
        Ok(())
    }
    fn rollback_session(&self, _charge: &SessionCharge) {}

    /// Only ordinary rows actually inserted by this writer use these
    /// debits. Addressed Session rows have their own recovery fold.
    fn record_ordinary(&self, _rows: u64) -> Result<()> {
        Ok(())
    }
    fn rollback_ordinary(&self, _rows: u64) {}
    /// Reconstruct the ordinary occupancy on the next writer admission.
    /// A lost acknowledgement cannot prove rollback or publication.
    fn uncertain_ordinary(&self) {}

    /// Session ends use the membership journal. A writer must not admit an
    /// alternate end path without its own explicit reservation authority.
    fn reserve_end(
        &self,
        _db: &Connection,
        _op: OpKey,
        _accepted_revision: u64,
        _source: &OperationSource,
        _receipts: i64,
    ) -> Result<()> {
        Err(Error::Invalid(
            "Session end requires the membership journal",
        ))
    }
    /// The current physical connection owes one acceptance and one finish
    /// for its end. Count both even when ordinary admission has no room.
    fn reserve_connection_end(&self, _op: OpKey, _accepted_revision: u64) -> Result<()> {
        Err(Error::Invalid("no connection retirement budget"))
    }
    fn reserve_offer(
        &self,
        db: &Connection,
        op: OpKey,
        accepted_revision: u64,
        reserve: u16,
        receipts: i64,
    ) -> Result<()>;
    fn reserve_replace(
        &self,
        db: &Connection,
        op: OpKey,
        accepted_revision: u64,
        reserve: u16,
        receipts: i64,
    ) -> Result<()>;
    /// Claim the lifetime until this transaction commits or rolls back.
    fn retiring(&self, row: &OperationRecord, events: usize) -> Result<()>;
    /// The return value is the number of rows covered by a held reservation.
    fn append(
        &self,
        db: &Connection,
        rows: usize,
        finishing: &[OperationRecord],
        retiring: Option<OpKey>,
    ) -> Result<u64>;
    fn release(&self, op: OpKey);
    fn committed(&self, finished: &[OperationRecord], covered: u64, retiring: Option<OpKey>);
    fn rolled_back(&self, covered: u64, retiring: Option<OpKey>);
}

/// What a live Session may still write without asking again: the answer
/// and the departure of everyone invited, the departure of everyone
/// present, and its end. A function of the live Session alone, so a restart
/// derives the same value from the journal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionPromise {
    pub rows: u64,
    pub receipts: u64,
}

/// One membership batch as the installation's capacity sees it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionCharge {
    /// A new invitation. Only this can be refused for room.
    pub admission: bool,
    /// Addressed deliveries in this batch.
    pub rows: u64,
    /// One when the command keeps a new receipt.
    pub receipts: u64,
    pub before: SessionPromise,
    pub after: SessionPromise,
}

pub(crate) fn installation_lease(
    journal: Option<&TransitionJournal>,
    opening: Option<(&std::path::Path, bool)>,
) -> Result<Option<Arc<dyn Send + Sync>>> {
    match journal.and_then(|j| j.capacity.as_ref()) {
        Some(budget) => budget.installation_lease(opening),
        None => Ok(None),
    }
}

impl TransitionJournal {
    pub fn with_capacity(mut self, capacity: Arc<dyn TransitionCapacity>) -> Self {
        self.capacity = Some(capacity);
        self
    }
}

#[derive(Default)]
pub(crate) struct Charges {
    budget: Option<Arc<dyn TransitionCapacity>>,
    reserved: Vec<OpKey>,
    /// Only this operation's acceptance can use the lifecycle allowance.
    pub(crate) ending_connection: Option<OpKey>,
    // A lifetime can fund exactly the next append in its retirement job.
    retiring: Option<(OpKey, usize)>,
    finished: usize,
    covered: u64,
    deliveries: u64,
    ordinary: u64,
    session: Option<SessionCharge>,
    unregistered: Vec<OpKey>,
    // Publish the immutable end audience after COMMIT even if the
    // submitting request is cancelled before the worker replies.
    end_audience: Option<Box<dyn FnOnce() + Send>>,
}

impl Charges {
    /// An unproved COMMIT cannot release an admission promise or confirm
    /// its retirement. Retain the debit until the owner rebuilds its ledger.
    pub(crate) fn uncertain(&mut self) {
        if let Some(budget) = self.budget.take() {
            if self.ordinary != 0 {
                budget.uncertain_ordinary();
            }
        }
    }

    pub(crate) fn incomplete(&self) -> bool {
        self.ending_connection.is_some() || self.retiring.is_some_and(|(_, rows)| rows != 0)
    }

    pub(crate) fn committed(&mut self, journal: &TransitionJournal, finished: &[OperationRecord]) {
        self.budget = None;
        if let Some(publish) = self.end_audience.take() {
            publish();
        }
        if let Some(budget) = &journal.capacity {
            if !finished.is_empty() || self.retiring.is_some() {
                budget.committed(finished, self.covered, self.retiring.map(|r| r.0));
                // An unregistered Unknown can never have a public release.
                // Only an actual registration may keep lifetime capacity.
                for op in self.unregistered.drain(..) {
                    budget.release(op);
                }
            }
        }
    }
}

impl Drop for Charges {
    fn drop(&mut self) {
        if let Some(budget) = self.budget.take() {
            if self.ordinary != 0 {
                budget.rollback_ordinary(self.ordinary);
            }
            if self.deliveries != 0 {
                budget.rollback_deliveries(self.deliveries);
            }
            if let Some(charge) = self.session.take() {
                budget.rollback_session(&charge);
            }
            budget.rolled_back(self.covered, self.retiring.map(|r| r.0));
            for op in self.reserved.drain(..) {
                budget.release(op);
            }
        }
    }
}

impl Tx<'_> {
    /// Attach the Store's prepared publication to this fresh acceptance.
    /// The callback must do no I/O and cannot issue another writer job.
    pub fn publish_end_audience(&mut self, publish: impl FnOnce() + Send + 'static) -> Result<()> {
        if self.transition.is_none()
            || self.issuance.is_none()
            || self.charges.end_audience.is_some()
        {
            return self.poison(Error::Invalid("expected a fresh end admission"));
        }
        self.charges.end_audience = Some(Box::new(publish));
        Ok(())
    }

    pub(crate) fn reserve_connection_end(&mut self, op: OpKey, revision: u64) -> Result<()> {
        let Some(budget) = self.transition.and_then(|j| j.capacity.as_ref()) else {
            return Ok(());
        };
        if self.charges.ending_connection.is_some() {
            return self.poison(Error::Conflict("missing end acceptance"));
        }
        if let Err(error) = budget.reserve_connection_end(op, revision) {
            return self.poison(error);
        }
        self.charges.budget = Some(budget.clone());
        self.charges.reserved.push(op);
        self.charges.ending_connection = Some(op);
        Ok(())
    }

    pub(crate) fn reserve_terminal(
        &mut self,
        intent: AcceptIntent<'_>,
        op: i64,
        accepted_revision: u64,
        source: Option<&OperationSource>,
    ) -> Result<()> {
        let Some(budget) = self.transition.and_then(|j| j.capacity.as_ref()) else {
            return Ok(());
        };
        let op = OpKey(op);
        let count = self.tally.counters(self.keys).live_operations;
        let result = match (intent.command, source, intent.terminal_reserve) {
            (Command::SessionEnd, Some(source), _) => {
                budget.reserve_end(self.sql, op, accepted_revision, source, count)
            }
            (Command::ConnectionOffer, Some(source), Some(reserve)) if source.offer().is_some() => {
                budget.reserve_offer(self.sql, op, accepted_revision, reserve, count)
            }
            (Command::ConnectionReplace, Some(source), Some(reserve))
                if source.replacement().is_some() && intent.journal.is_some() =>
            {
                budget.reserve_replace(self.sql, op, accepted_revision, reserve, count)
            }
            // A shared writer must be able to address a terminal delivery,
            // including an interrupted original after owner restart.
            (command, Some(source), None)
                if self.transition.is_some_and(|j| j.device)
                    && source.control(command).is_some() =>
            {
                // A control has one owner response, no public lifetime.
                budget.reserve_offer(self.sql, op, accepted_revision, 1, count)
            }
            (Command::ConnectionReplace, _, _) => Err(Error::Invalid("unscoped replacement")),
            _ => return Ok(()),
        };
        if let Err(error) = result {
            // This callback checked the installed counters synchronously.
            // A negative budget decision is distinct from contention or a
            // sibling rollback, both reported outside this call.
            if matches!(error, Error::Busy)
                && self.transition.is_some_and(|j| {
                    match intent.command {
                        Command::ConnectionReplace => j.movement,
                        // reserve_offer checks the offer and its lifetime
                        // under a distinct authority from stream controls.
                        Command::ConnectionOffer => j.device,
                        _ => {
                            j.device && source.is_some_and(|s| s.control(intent.command).is_some())
                        }
                    }
                })
            {
                return self.poison(Error::Capacity);
            }
            return self.poison(error);
        }
        self.charges.budget = Some(budget.clone());
        self.charges.reserved.push(op);
        Ok(())
    }

    /// The observation must name this installation's committed original.
    /// The next append must cover the entire frozen retirement audience.
    pub fn retiring_offer(&mut self, row: &OperationRecord, entries: usize) -> Result<()> {
        if row.command != Command::ConnectionOffer
            || entries == 0
            || row.terminal_reserve.map(usize::from) != entries.checked_add(1)
            || self.charges.retiring.is_some()
        {
            return self.poison(Error::Conflict("invalid offer retirement"));
        }
        let Some(budget) = self.transition.and_then(|j| j.capacity.as_ref()) else {
            return Ok(());
        };
        if let Err(error) = budget.retiring(row, entries) {
            return self.poison(error);
        }
        self.charges.budget = Some(budget.clone());
        self.charges.retiring = Some((row.op, entries));
        Ok(())
    }

    pub(crate) fn no_lifetime(&mut self, op: OpKey) {
        self.charges.unregistered.push(op);
    }

    pub(crate) fn record_ordinary(&mut self, rows: u64) -> Result<()> {
        let Some(budget) = self.transition.and_then(|j| j.capacity.as_ref()) else {
            return Ok(());
        };
        let total = self
            .charges
            .ordinary
            .checked_add(rows)
            .ok_or(Error::Storage)?;
        budget.record_ordinary(rows)?;
        self.charges.budget = Some(budget.clone());
        self.charges.ordinary = total;
        Ok(())
    }

    pub(crate) fn record_deliveries(&mut self, rows: u64) -> Result<()> {
        let Some(budget) = self.transition.and_then(|j| j.capacity.as_ref()) else {
            return Ok(());
        };
        if rows == 0 {
            return Ok(());
        }
        let total = self
            .charges
            .deliveries
            .checked_add(rows)
            .ok_or(Error::Storage)?;
        budget.record_deliveries(rows)?;
        self.charges.budget = Some(budget.clone());
        self.charges.deliveries = total;
        Ok(())
    }

    pub(crate) fn record_session_deliveries(&mut self, rows: u64) -> Result<()> {
        let Some(budget) = self.transition.and_then(|j| j.capacity.as_ref()) else {
            return Ok(());
        };
        if rows == 0 {
            return Ok(());
        }
        let total = self
            .charges
            .deliveries
            .checked_add(rows)
            .ok_or(Error::Storage)?;
        budget.record_session_deliveries(rows)?;
        self.charges.budget = Some(budget.clone());
        self.charges.deliveries = total;
        Ok(())
    }

    /// Once per job, before its membership batch is appended.
    pub fn charge_session(&mut self, charge: SessionCharge) -> Result<()> {
        if self.charges.session.is_some() || self.session_appended {
            return self.poison(Error::Conflict("one Session charge per job"));
        }
        let Some(budget) = self.transition.and_then(|j| j.capacity.as_ref()) else {
            return Ok(());
        };
        if let Err(error) = budget.charge_session(self.sql, &charge) {
            return self.poison(error);
        }
        self.charges.budget = Some(budget.clone());
        self.charges.session = Some(charge);
        Ok(())
    }

    /// Private task events consume ordinary space and replay as addressed
    /// occupancy. They cannot borrow a connection's terminal or retirement hold.
    pub(crate) fn charge_task_events(&mut self, rows: u64) -> Result<()> {
        if self.charges.retiring.is_some() || self.charges.finished != self.finished.len() {
            return Err(Error::Conflict("unexpected transition in Session task"));
        }
        self.charge_append(usize::try_from(rows).map_err(|_| Error::Storage)?)?;
        self.record_deliveries(rows)
    }

    pub(crate) fn charge_append(&mut self, rows: usize) -> Result<()> {
        let Some(budget) = self.transition.and_then(|j| j.capacity.as_ref()) else {
            return Ok(());
        };
        let retiring = match self.charges.retiring {
            Some((op, expected)) if expected == rows => Some(op),
            Some(_) => return self.poison(Error::Conflict("retirement delivery count")),
            None => None,
        };
        let finishing = &self.finished[self.charges.finished..];
        match budget.append(self.sql, rows, finishing, retiring) {
            Ok(covered) => {
                self.charges.budget = Some(budget.clone());
                self.charges.finished = self.finished.len();
                self.charges.covered += covered;
                self.charges.retiring = retiring.map(|op| (op, 0));
                Ok(())
            }
            Err(error) => self.poison(error),
        }
    }
}
