//! [`DurableSink`] bound to `connect-durable` (D6).
//!
//! Each call is one transaction on the durable crate's ordered worker:
//!
//! - `accept`: one operation row (`Tx::accept`);
//! - `begin_external`: the attempt as Submitting plus the operation's move to
//!   Committing (`Tx::begin_effect`), committed before the attempt is sent;
//! - `finish`: the outcome (`Tx::finish_kept`) and the client journal
//!   entries, appended by connect-store's one journal writer inside the same
//!   transaction ([`JournalWriter`], boundary entry 6), never
//!   `durable_journal`. Both commit or neither does: nothing is owed and
//!   nothing is cleared afterwards.
//!
//! The binding keeps the durable crate's `Accepted` handle of every open
//! command so that only the accepting process can finish it. A finish whose
//! write fails keeps the handle: the caller retries the same finish under the
//! same operation ID once the writer recovers (ruling 3); a failed journal
//! append fails the whole finish the same way. If the process ends first,
//! start-up recovery closes the operation and journals the close-out in the
//! same transaction.
//!
//! Methods block on the worker; they run on the service's durable lane
//! (`spawn_blocking`), never in an owner turn or on a media path.
//!
//! Durable states: a deadline is the close-out Failed `expired`
//! (Unknown if an attempt was already sent); a cancel is `cancelled`. The
//! client failure code travels in the outcome payload (`{"problem": ..}`) beside
//! the coarse stored [`durable::FailureCode`].
//!
//! Keys: `tenant_k` and `principal_k` are assigned once at provisioning
//! (credential or identity creation, [`super::durable_keys`]) and arrive in
//! the operation key from the submitter's credential binding. Accept is one
//! INSERT: no lookup and no provisioning (integrator ruling 1, pinned by
//! `accept_is_one_statement_and_reads_nothing`). The client record ID is the
//! keyed-permutation encoding of `op_k`.
use super::durable_sink::{
    Accept, AcceptRecord, AcceptedRef, DurableError, DurableRecord, DurableSink, DurableState,
    ExternalAttempt, Finish, JournalNote, OperationKey,
};
use connect_durable as durable;
use connect_protocol::transitions::OperationState;
use connect_store::RuntimeJournalEntry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// connect-store's single journal writer, as the binding uses it: it
/// appends inside a durable job's transaction (the Store's file is the
/// durable file, boundary entry 6).
pub(crate) trait JournalWriter: Send + Sync + 'static {
    /// A nonblocking hint after the matching authorized status is visible.
    /// No SQL, receipt authority or effect dispatch belongs to this callback.
    #[cfg(not(test))]
    fn announce(
        &self,
        owner: &str,
        operation: &str,
        record: &str,
        state: OperationState,
        revision: u64,
    );
    #[cfg(test)]
    fn announce(&self, _: &str, _: &str, _: &str, _: OperationState, _: u64) {}
    /// Append `entries` in `tx`. An error fails the job, so the finish or
    /// close-out it belongs to rolls back with it.
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[RuntimeJournalEntry],
    ) -> durable::Result<()>;
    fn append_end_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entry: RuntimeJournalEntry,
    ) -> durable::Result<()> {
        self.append_in(tx, &[entry])
    }
    /// Held from before the job is queued until its commit or rollback is
    /// reported, so the Store's in-process facts see the append.
    fn unit(&self) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError>;
    /// Resolve a conversation key in the installed Rust directory for
    /// fresh admission or restart close-out. This performs no SQL read.
    fn conversation_in(
        &self,
        tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>>;
}

impl JournalWriter for connect_store::Store {
    fn announce(
        &self,
        owner: &str,
        operation: &str,
        record: &str,
        state: OperationState,
        revision: u64,
    ) {
        if state.terminal()
            || matches!(
                state,
                OperationState::Preparing
                    | OperationState::Ready
                    | OperationState::Committing
                    | OperationState::Unknown
            )
        {
            self.announce_runtime_operation(
                owner,
                operation,
                record,
                state.as_str(),
                revision,
                state == OperationState::Preparing,
            );
        }
    }
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[RuntimeJournalEntry],
    ) -> durable::Result<()> {
        tx.append_transition_journal(entries)
    }
    fn append_end_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entry: RuntimeJournalEntry,
    ) -> durable::Result<()> {
        self.append_runtime_end(tx, entry)
    }
    fn unit(&self) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
        self.runtime_journal_unit()
            .map(Some)
            .map_err(|_| DurableError::Refused)
    }
    fn conversation_in(
        &self,
        _tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>> {
        self.recovery_conversation(key)
            .map_err(|_| durable::Error::Storage)
    }
}

struct Open {
    // Serialize only this original's begins and finish. The worker sees
    // an immutable handle until a begin has committed.
    attempt: Arc<Mutex<Attempt>>,
    op: durable::OpKey,
    accepted_revision: u64,
    conversation: String,
}

#[path = "durable_begin.rs"]
mod begin;
use begin::Attempt;

pub(crate) struct DurableBinding {
    pub(crate) offers: super::offer_journal::Operations,
    durable: Arc<durable::Durable>,
    journal: Arc<dyn JournalWriter>,
    runtime: tokio::runtime::Handle,
    open: Mutex<HashMap<OperationKey, Open>>,
    #[cfg(feature = "test-support")]
    pub(crate) sip_readers:
        Mutex<Option<Arc<crate::canonical_media::continuation_fixture::SipReaders>>>,
    #[cfg(feature = "test-support")]
    pub(crate) stop_probe: Mutex<std::sync::Weak<super::replace::stop_probe::NativeStopProbe>>,
    spent: Mutex<durable::Cost>,
}

impl DurableBinding {
    pub(crate) fn new(
        durable: Arc<durable::Durable>,
        journal: Arc<dyn JournalWriter>,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self {
            offers: Default::default(),
            durable,
            journal,
            runtime,
            open: Mutex::new(HashMap::new()),
            #[cfg(feature = "test-support")]
            sip_readers: Default::default(),
            #[cfg(feature = "test-support")]
            stop_probe: Default::default(),
            spent: Mutex::new(durable::Cost::default()),
        }
    }

    pub(crate) fn durable(&self) -> &Arc<durable::Durable> {
        &self.durable
    }

    /// SQL work of every call so far (counted when the durable worker meters).
    pub(crate) fn spent(&self) -> durable::Cost {
        *self.spent.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn charge<R>(&self, done: durable::Done<R>) -> R {
        let mut spent = self.spent.lock().unwrap_or_else(|p| p.into_inner());
        spent.statements += done.cost.statements;
        spent.control_statements += done.cost.control_statements;
        spent.vm_steps += done.cost.vm_steps;
        done.value
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<OperationKey, Open>> {
        self.open.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn write<R, F>(&self, body: F) -> Result<R, durable::Error>
    where
        F: for<'t, 'c> FnOnce(&'t mut durable::Tx<'c>) -> durable::Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let result = self
            .runtime
            .block_on(self.durable.write(body))
            .map(|done| self.charge(done));
        #[cfg(test)]
        if tests::telephone::lose_reply() && result.is_ok() {
            return Err(durable::Error::Storage);
        }
        result
    }

    fn record_id(&self, op: durable::OpKey) -> String {
        self.durable.ids().encode(op)
    }

    /// A replay, including a lost acknowledgment after a successful
    /// commit, must answer from the exact completed admission. A different
    /// outcome or a stale pre-interruption handle cannot finish it again.
    fn finished_answer(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
    ) -> Result<DurableRecord, DurableError> {
        let (row, pending_setup, withdrawn_cut) = self
            .read_with_setup(&accepted.key)?
            .ok_or(DurableError::NotOpen)?;
        // The first send advances the row exactly once. Further attempts
        // leave it Committing. An additional reconciliation revision is
        // outside the original finish and cannot answer as its retry.
        let begun = match row.revision.checked_sub(row.accepted_revision) {
            Some(1) => false,
            Some(2) => true,
            _ => return Err(DurableError::NotOpen),
        };
        let mut stored = record_of(
            &row,
            &accepted.key,
            &self.record_id(row.op),
            self.durable.ids(),
        )
        .map_err(error)?;
        if withdrawn_cut {
            stored.outcome = Some(Finish::UnknownAfterCut);
        }
        // A committed setup attempt with no confirmation precedes the
        // device cut. Its journal owner converts a negative answer to
        // Unknown without advancing through Committing. Only this exact
        // original's pending attempt can supply that proof.
        let normalized = if pending_setup
            && !begun
            && !matches!(outcome, Finish::Completed { .. } | Finish::UnknownAfterCut)
        {
            Some(Finish::Unknown)
        } else {
            mapping::terminal_override(outcome, begun)
        };
        if stored.accepted != *accepted
            || !stored.state.is_final()
            || stored.outcome.as_ref() != Some(normalized.as_ref().unwrap_or(outcome))
        {
            return Err(DurableError::NotOpen);
        }
        Ok(stored)
    }

    /// The stored record of `key` (status and replay after this process
    /// finished it, or after a restart): one read on the unique key.
    fn read_operation(
        &self,
        key: &OperationKey,
    ) -> Result<Option<durable::OperationRecord>, DurableError> {
        self.read_with_setup(key)
            .map(|found| found.map(|(row, _, _)| row))
    }

    fn read_with_setup(
        &self,
        key: &OperationKey,
    ) -> Result<Option<(durable::OperationRecord, bool, bool)>, DurableError> {
        use durable::movement_ledger::SessionLookup;
        let owner = owner_key(key);
        match self
            .durable
            .committed_session_operation(owner, key.operation.as_bytes())
            .map_err(error)?
        {
            SessionLookup::Absent => return Ok(None),
            SessionLookup::Found {
                row,
                pending_setup,
                withdrawn_cut,
            } => return Ok(Some((row, pending_setup, withdrawn_cut))),
            SessionLookup::OtherOwner => {}
        }
        // Only an exact name outside the Session ledger can enter its
        // separate reader. A miss never probes a physical table.
        let operation = key.operation.clone();
        self.runtime
            .block_on(self.durable.read(move |r| {
                Ok(r.operation(owner, operation.as_bytes())?.map(|row| {
                    let pending = row.state == durable::OperationState::Unknown
                        && r.movement_setup_pending(row.op);
                    let withdrawn = row.state == durable::OperationState::Unknown
                        && r.movement_withdrawn_cut(row.op);
                    (row, pending, withdrawn)
                }))
            }))
            .map(|done| self.charge(done))
            .map_err(error)
    }
}

#[path = "durable_admission.rs"]
mod admission;
pub(crate) use admission::Reservation;
#[path = "durable_journal.rs"]
mod journal;
#[path = "durable_lookup.rs"]
mod lookup;
#[path = "durable_mapping.rs"]
mod mapping;
pub(crate) use journal::closeout_entry;
use journal::entries_of;
use mapping::{command_of, error, finish_in, owner_key, provider_of, record_of};
pub(crate) use mapping::{digest_bytes, replacement_source};

mod finish;
impl DurableSink for DurableBinding {
    fn progress(&self) -> Option<Arc<durable::WriteProgress>> {
        Some(self.durable.write_progress())
    }

    fn announce_replacement(&self, original: &AcceptedRef, state: OperationState) {
        self.journal.announce(
            &original.key.owner,
            &original.key.operation,
            &original.record_id,
            state,
            super::replace_submit::revision_of(state),
        );
    }
    #[cfg(test)]
    fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        self.read_operation(key)?
            .filter(|record| record.command == durable::Command::ConnectionReplace)
            .map(|record| record_of(&record, key, &self.record_id(record.op), self.durable.ids()))
            .transpose()
            .map_err(error)
    }

    fn reserve(
        &self,
        record: &AcceptRecord,
        reservation: &Reservation,
    ) -> Result<Accept, DurableError> {
        self.reserve_original(record, reservation)
    }

    fn begin_external(
        &self,
        accepted: &AcceptedRef,
        attempt: &ExternalAttempt,
    ) -> Result<(), DurableError> {
        let provider = provider_of(attempt.provider).ok_or(DurableError::Refused)?;
        let current = self
            .lock()
            .get(&accepted.key)
            .filter(|o| {
                self.record_id(o.op) == accepted.record_id
                    && o.accepted_revision == accepted.accepted_revision
            })
            .map(|o| o.attempt.clone())
            .ok_or(DurableError::NotOpen)?;
        let mut open = current.lock().unwrap_or_else(|p| p.into_inner());
        // A concurrent finish could have removed this handle while this
        // begin was waiting. Never permit a resend after a committed finish.
        if !self
            .lock()
            .get(&accepted.key)
            .is_some_and(|o| Arc::ptr_eq(&o.attempt, &current))
        {
            return Err(DurableError::NotOpen);
        }
        open.begin(self, accepted, attempt, provider)
    }

    fn finish(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<DurableRecord, DurableError> {
        self.commit_finish(accepted, outcome, journal)
            .map(|(record, _)| record)
    }

    fn finish_installed(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
        pin: super::durable_sink::PublicationPin,
    ) -> Result<super::durable_sink::Finished, DurableError> {
        self.commit_pinned_finish(accepted, outcome, journal, Some(pin))
    }

    fn finish_published(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<super::durable_sink::Finished, DurableError> {
        self.commit_finish(accepted, outcome, journal)
    }
}

#[cfg(test)]
#[path = "durable_binding_tests.rs"]
mod tests;
