//! Installation-wide occupancy outside the ordered Session journal.
//! The SQLite writer lock serializes debit ownership. A Store SQL unit
//! retains an inverse until commit, including marks for nested rollback.
//! The ordered writer carries its own inverse in connect_durable::Charges.
use super::*;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Delta {
    pub events: i128,
    pub receipts: i128,
    /// Message body bytes in the ordinary table.
    pub bytes: i128,
}

impl Delta {
    pub(super) fn ordinary(rows: u64) -> Self {
        Self {
            events: rows.into(),
            ..Default::default()
        }
    }

    pub(crate) fn add(self, change: Self) -> Result<Self> {
        Ok(Self {
            events: self
                .events
                .checked_add(change.events)
                .ok_or_else(Error::storage)?,
            receipts: self
                .receipts
                .checked_add(change.receipts)
                .ok_or_else(Error::storage)?,
            bytes: self
                .bytes
                .checked_add(change.bytes)
                .ok_or_else(Error::storage)?,
        })
    }
}

impl std::ops::Neg for Delta {
    type Output = Self;
    fn neg(self) -> Self {
        Self {
            events: -self.events,
            receipts: -self.receipts,
            bytes: -self.bytes,
        }
    }
}

/// Counts folded from SQLite once, then debited with each Store commit.
#[derive(Clone, Copy)]
struct Counts {
    events: u64,
    receipts: u64,
    bytes: u64,
    epoch: u64,
}

#[derive(Default)]
pub(super) struct Ledger {
    active: bool,
    // The immutable terminal fact releases the open historical operation's
    // event and completion promises. It leaves the original receipt consumed.
    finished: u64,
    handoffs: u64,
    native: (u64, u64),
    /// Message bodies whose only durable copy is an immutable journal fact.
    /// The table fold cannot see them, so a refold leaves them in place.
    journaled: u64,
    current: Option<Counts>,
    // The ordered durable writer has no Store connection owner. An epoch
    // refresh on that writer must still protect mounted task cancellation.
    work: Option<Weak<crate::tasks::journal::Work>>,
}

/// An issuer notice is an addressed delivery, including when it shares
/// a commit with a public Session receipt. Keep it charged until the
/// transaction rolls back or the durable fold takes over on restart.
pub(crate) struct DeliveryDebit {
    book: Arc<Book>,
    rows: u64,
    receipts: u64,
    bytes: u64,
}

impl DeliveryDebit {
    pub(crate) fn committed(mut self) {
        self.rows = 0;
        self.receipts = 0;
        self.bytes = 0;
    }
}

impl Drop for DeliveryDebit {
    fn drop(&mut self) {
        if self.rows != 0 || self.receipts != 0 {
            let mut totals = self.book.totals();
            totals.addressed = totals
                .addressed
                .checked_sub(self.rows)
                .expect("owned application delivery debit");
            totals.application_receipts = totals
                .application_receipts
                .checked_sub(self.receipts)
                .expect("owned application receipt debit");
        }
        if self.bytes != 0 {
            let mut ledger = self.book.2.lock().unwrap_or_else(|e| e.into_inner());
            ledger.journaled = ledger
                .journaled
                .checked_sub(self.bytes)
                .expect("owned message byte debit");
        }
    }
}

impl Store {
    /// Bind once at startup. A full installation can reject a new device
    /// command before a Session allocates an intent or queues a write. If
    /// counters are changing, let the ordered writer make the decision.
    /// This observation never grants capacity or takes a reservation.
    pub fn device_journal_room(&self) -> Box<dyn Fn() -> Option<u64> + Send + Sync> {
        let owner = self
            .require_runtime_owner()
            .ok()
            .map(|owner| Arc::downgrade(&owner));
        let limit = self.limits.journal_events;
        Box::new(move || {
            let owner = owner.as_ref()?.upgrade().filter(|owner| owner.current())?;
            let book = owner.facts().session_budget();
            let ledger = book.2.try_lock().ok()?;
            let totals = book.0.try_lock().ok()?;
            let counts = ledger.counts()?;
            let (events, _) = ledger.effective(counts.events, counts.receipts).ok()?;
            match totals.journal_room(events, limit) {
                Ok(rows) => Some(rows),
                Err(durable::Error::Busy) => Some(0),
                Err(_) => None,
            }
        })
    }

    /// Called within the exact Store writer transaction. Count the addresses
    /// of the immutable fact, including the sender if they have a delivery.
    pub(crate) fn reserve_journal_deliveries(
        &self,
        tx: &connect_durable::MovementTransaction<'_>,
        rows: usize,
    ) -> Result<DeliveryDebit> {
        let owner = self.delivery_owner(tx)?;
        let rows = u64::try_from(rows).map_err(|_| Error::storage())?;
        owner
            .facts()
            .session_budget()
            .deliveries(tx, self.limits.journal_events, rows, rows)
    }

    pub(crate) fn reserve_application_receipt(
        &self,
        tx: &connect_durable::MovementTransaction<'_>,
    ) -> Result<DeliveryDebit> {
        self.reserve_movement_receipt(tx, false)
    }

    pub(crate) fn reserve_movement_receipt(
        &self,
        tx: &connect_durable::MovementTransaction<'_>,
        release: bool,
    ) -> Result<DeliveryDebit> {
        let owner = self.delivery_owner(tx)?;
        if !crate::tasks::budget::receipts(tx, self.limits.operation_receipts, u64::from(!release))?
        {
            return Err(Error::new(
                "capacity-exceeded",
                "Durable receipt capacity exhausted",
            ));
        }
        let book = owner.facts().session_budget().clone();
        {
            let mut totals = book.totals();
            totals.application_receipts = totals
                .application_receipts
                .checked_add(1)
                .ok_or_else(Error::storage)?;
        }
        Ok(DeliveryDebit {
            book,
            rows: 0,
            receipts: 1,
            bytes: 0,
        })
    }

    /// Charge one journaled message body to the shared byte ceiling before
    /// its commit. Dropping the debit returns the bytes after a rollback.
    pub(crate) fn reserve_message_bytes(
        &self,
        tx: &connect_durable::MovementTransaction<'_>,
        bytes: u64,
    ) -> Result<DeliveryDebit> {
        let owner = self.delivery_owner(tx)?;
        if bytes != 0
            && !crate::tasks::budget::message_bytes(tx, self.limits.message_storage_bytes, bytes)?
        {
            return Err(Error::new(
                "capacity-exceeded",
                "Message storage capacity exhausted",
            ));
        }
        let book = owner.facts().session_budget().clone();
        {
            let mut ledger = book.2.lock().map_err(|_| Error::storage())?;
            ledger.journaled = ledger
                .journaled
                .checked_add(bytes)
                .ok_or_else(Error::storage)?;
        }
        Ok(DeliveryDebit {
            book,
            rows: 0,
            receipts: 0,
            bytes,
        })
    }

    /// Compare the incremental byte ledger with a direct fold of both
    /// durable copies. Returns the table bytes and the journaled bytes.
    #[cfg(test)]
    pub(crate) fn audit_message_bytes(&self) -> (u64, u64) {
        let owner = self.require_runtime_owner().unwrap();
        let mut c = self.connection_for_local_mutation().unwrap();
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let book = owner.facts().session_budget();
        book.activate(&tx).unwrap();
        let table = crate::tasks::budget::fold(&tx).unwrap().bytes;
        let journaled = owner
            .session_writer
            .get()
            .map_or(0, |w| w.messages.body_bytes().unwrap());
        assert_eq!(book.message_bytes().unwrap(), Some(table + journaled));
        (table, journaled)
    }

    fn delivery_owner(
        &self,
        tx: &connect_durable::MovementTransaction<'_>,
    ) -> Result<Arc<InstallationOwnership>> {
        let owner = self.require_runtime_owner()?;
        if !crate::authority_facts::active_owner(tx).is_some_and(|held| Arc::ptr_eq(&held, &owner))
            || tx
                .transaction_state(Some(rusqlite::DatabaseName::Main))
                .map_err(|_| Error::storage())?
                != rusqlite::TransactionState::Write
        {
            return Err(Error::forbidden());
        }
        Ok(owner)
    }
}

impl Book {
    /// Compare the resident count with a direct count of the same rows, after
    /// a Store SQL unit. Set `CONNECT_TEST_COUNT_AUDIT` to a file name to add
    /// each mismatch to that file with the name of its test. Another writer can
    /// commit between the two counts, so only a lasting difference is reported.
    #[cfg(test)]
    pub(crate) fn audit(&self, c: &Connection) {
        use std::io::Write as _;
        let Some(report) = std::env::var_os("CONNECT_TEST_COUNT_AUDIT") else {
            return;
        };
        let mut found = None;
        for _ in 0..5 {
            let resident = self
                .2
                .lock()
                .unwrap()
                .counts()
                .map(|n| (n.events, n.receipts));
            let (Some(resident), Ok(stored)) = (resident, crate::tasks::budget::restore(c)) else {
                return;
            };
            if resident == stored {
                return;
            }
            found = Some((resident, stored));
            std::thread::sleep(std::time::Duration::from_millis(15));
        }
        let thread = std::thread::current();
        let mut report = std::fs::File::options()
            .create(true)
            .append(true)
            .open(report)
            .unwrap();
        let (resident, stored) = found.unwrap();
        writeln!(
            report,
            "{}\tresident {resident:?}\tstored {stored:?}",
            thread.name().unwrap_or("unnamed")
        )
        .unwrap();
    }

    /// `confirmed` rows of the Session's own fact are counted without
    /// asking: the switch they record has happened.
    pub(crate) fn movement(
        self: &Arc<Self>,
        c: &Connection,
        limit: u64,
        rows: u64,
        released: u64,
        confirmed: u64,
    ) -> Result<DeliveryDebit> {
        // Each settled operation releases one terminal promise. A return
        // may also cancel the pending parent consultation in this group.
        // A group that settles accepted work records what has happened: it
        // is counted and not refused, also when rows that are never refused
        // have put the journal over its limit. Only an admission is checked.
        let mut debit = if released != 0 {
            self.counted(rows)?
        } else {
            self.deliveries(c, limit, rows, rows)?
        };
        if confirmed != 0 {
            let mut totals = self.totals();
            totals.addressed = totals
                .addressed
                .checked_add(confirmed)
                .ok_or_else(Error::storage)?;
            // Permits handed out before these rows arrived are void.
            totals.ordinary = Default::default();
            debit.rows = debit
                .rows
                .checked_add(confirmed)
                .ok_or_else(Error::storage)?;
        }
        Ok(debit)
    }

    fn deliveries(
        self: &Arc<Self>,
        c: &Connection,
        limit: u64,
        rows: u64,
        additional: u64,
    ) -> Result<DeliveryDebit> {
        if rows != 0 && !crate::tasks::budget::journal(c, limit, additional)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Journal capacity exhausted",
            ));
        }
        self.counted(rows)
    }

    fn counted(self: &Arc<Self>, rows: u64) -> Result<DeliveryDebit> {
        if rows != 0 {
            let mut totals = self.totals();
            totals.addressed = totals
                .addressed
                .checked_add(rows)
                .ok_or_else(Error::storage)?;
        }
        Ok(DeliveryDebit {
            book: self.clone(),
            rows,
            receipts: 0,
            bytes: 0,
        })
    }

    pub(crate) fn activated(&self) -> bool {
        self.2.lock().unwrap_or_else(|e| e.into_inner()).active
    }

    pub(crate) fn occupancy(&self) -> Result<Option<(u64, u64)>> {
        let ledger = self.2.lock().map_err(|_| Error::storage())?;
        ledger
            .counts()
            .map(|now| ledger.effective(now.events, now.receipts))
            .transpose()
    }

    /// Every stored message body, in the table or in the journal.
    pub(crate) fn message_bytes(&self) -> Result<Option<u64>> {
        let ledger = self.2.lock().map_err(|_| Error::storage())?;
        ledger
            .counts()
            .map(|now| {
                now.bytes
                    .checked_add(ledger.journaled)
                    .ok_or_else(Error::storage)
            })
            .transpose()
    }

    /// Set once, from the recovered message history, before admission.
    pub(crate) fn restore_message_bytes(&self, bytes: u64) {
        self.2.lock().unwrap_or_else(|e| e.into_inner()).journaled = bytes;
    }

    pub(crate) fn restore_native(&self, held: (u64, u64)) {
        self.2.lock().unwrap_or_else(|e| e.into_inner()).native = held;
    }
    pub(crate) fn transfer_native(
        self: &Arc<Self>,
        before: (u64, u64),
        after: (u64, u64),
    ) -> Result<NativeHold> {
        let mut ledger = self.2.lock().map_err(|_| Error::storage())?;
        let (events, receipts) = ledger.native;
        ledger.native = (
            events
                .checked_sub(before.0)
                .and_then(|v| v.checked_add(after.0))
                .ok_or_else(Error::storage)?,
            receipts
                .checked_sub(before.1)
                .and_then(|v| v.checked_add(after.1))
                .ok_or_else(Error::storage)?,
        );
        Ok(NativeHold {
            book: self.clone(),
            before,
            after,
        })
    }
    pub(crate) fn restore_finished(&self, count: u64) {
        self.2.lock().unwrap_or_else(|e| e.into_inner()).finished = count;
    }

    // Journal-only admissions hold one terminal event and receipt promise.
    // Include the promises absent from the historical SQL occupancy fold.
    pub(crate) fn restore_handoffs(&self, count: u64) {
        self.2.lock().unwrap_or_else(|e| e.into_inner()).handoffs = count;
    }
    pub(crate) fn open_handoff(&self) {
        self.2.lock().unwrap_or_else(|e| e.into_inner()).handoffs += 1;
    }
    pub(crate) fn finish_one(&self) {
        let mut ledger = self.2.lock().unwrap_or_else(|e| e.into_inner());
        ledger.finished += 1;
    }

    pub(crate) fn activate(&self, c: &Connection) -> Result<(u64, u64)> {
        if let Some(live) = self.occupancy()? {
            return Ok(live);
        }
        if c.transaction_state(Some(rusqlite::DatabaseName::Main))
            .map_err(|_| Error::storage())?
            != rusqlite::TransactionState::Write
        {
            return Err(Error::storage());
        }
        let epoch = crate::authority_facts::unowned_writes();
        let crate::tasks::budget::Fold {
            mut events,
            mut receipts,
            bytes,
        } = crate::tasks::budget::fold(c)?;
        let installed = crate::tasks::journal::installed(c);
        if installed.is_none() {
            let work = self.2.lock().map_err(|_| Error::storage())?.work.clone();
            if let Some(work) = work {
                let work = work.upgrade().ok_or_else(Error::forbidden)?;
                events = work.adjust_usage(events)?;
                receipts = work.adjust_usage(receipts)?;
            }
        }
        let mut ledger = self.2.lock().map_err(|_| Error::storage())?;
        if let Some(work) = installed {
            ledger.work = Some(Arc::downgrade(&work));
        }
        ledger.active = true;
        ledger.current = Some(Counts {
            events,
            receipts,
            bytes,
            epoch,
        });
        ledger.effective(events, receipts)
    }

    pub(crate) fn adjust(&self, delta: Delta) -> Result<()> {
        let mut ledger = self.2.lock().map_err(|_| Error::storage())?;
        let Some(now) = ledger.counts() else {
            ledger.current = None;
            return Ok(());
        };
        let next = Delta {
            events: now.events.into(),
            receipts: now.receipts.into(),
            bytes: now.bytes.into(),
        }
        .add(delta)?;
        ledger.current = Some(Counts {
            events: next.events.try_into().map_err(|_| Error::storage())?,
            receipts: next.receipts.try_into().map_err(|_| Error::storage())?,
            bytes: next.bytes.try_into().map_err(|_| Error::storage())?,
            epoch: now.epoch,
        });
        Ok(())
    }

    pub(crate) fn invalidate_occupancy(&self) {
        self.2.lock().unwrap_or_else(|e| e.into_inner()).current = None;
        self.preempt();
    }
}

impl Ledger {
    /// No count survives an unowned commit.
    fn counts(&self) -> Option<Counts> {
        self.current
            .filter(|now| now.epoch == crate::authority_facts::unowned_writes())
    }

    fn effective(&self, events: u64, receipts: u64) -> Result<(u64, u64)> {
        Ok((
            events
                .checked_add(self.native.0)
                .and_then(|n| n.checked_add(self.handoffs))
                .and_then(|n| n.checked_sub(self.finished))
                .ok_or_else(Error::storage)?,
            receipts
                .checked_add(self.native.1)
                .and_then(|n| n.checked_add(self.handoffs))
                .and_then(|n| n.checked_sub(self.finished))
                .ok_or_else(Error::storage)?,
        ))
    }
}

/// Native dispatch reserves the exact remaining obligations. Delivery and
/// receipt charges transfer separately, once per committed journal entry.
pub(crate) struct NativeHold {
    book: Arc<Book>,
    before: (u64, u64),
    after: (u64, u64),
}
impl NativeHold {
    pub(crate) fn committed(mut self) {
        self.before = self.after;
    }
}
impl Drop for NativeHold {
    fn drop(&mut self) {
        if self.before == self.after {
            return;
        }
        let mut ledger = self.book.2.lock().unwrap_or_else(|e| e.into_inner());
        let now = ledger.native;
        ledger.native = (
            now.0 - self.after.0 + self.before.0,
            now.1 - self.after.1 + self.before.1,
        );
    }
}
