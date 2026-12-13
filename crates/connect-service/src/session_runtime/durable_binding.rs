//! [`DurableSink`] bound to `connect-durable` (D6).
//!
//! Each call is one transaction on the durable crate's ordered worker:
//!
//! - `accept`: one operation row (`Tx::accept`);
//! - `begin_external`: the attempt as Submitting plus the operation's move to
//!   Committing (`Tx::begin_effect`), committed before the attempt is sent;
//! - `finish`: the outcome (`Tx::finish_kept`), then the client journal
//!   entries through connect-store's one journal writer
//!   ([`JournalWriter`], boundary entry 6), never `durable_journal`.
//!
//! The binding keeps the durable crate's `Accepted` handle of every open
//! command so that only the accepting process can finish it. A finish whose
//! write fails keeps the handle: the caller retries the same finish under the
//! same operation ID once the writer recovers (ruling 3). A finish that
//! committed but whose journal entries were not appended keeps them owed; the
//! retry appends them, each once (stable entry IDs). If the process ends
//! first, start-up recovery closes the operation.
//!
//! Methods block on the worker; they run on the service's durable lane
//! (`spawn_blocking`), never in an owner turn or on a media path.
//!
//! Durable states (schema v3): a deadline is the close-out Failed `expired`
//! (Unknown if an attempt was already sent); a cancel is `cancelled`. The
//! client failure code travels in the outcome payload (`{"code": ..}`) beside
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
use connect_store::RuntimeJournalEntry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// connect-store's single journal writer, as the binding uses it.
pub(crate) trait JournalWriter: Send + Sync + 'static {
    fn append(&self, entries: &[RuntimeJournalEntry]) -> Result<(), DurableError>;
}

impl JournalWriter for connect_store::Store {
    fn append(&self, entries: &[RuntimeJournalEntry]) -> Result<(), DurableError> {
        match self.append_runtime_journal(entries) {
            Ok(_) => Ok(()),
            // A failed COMMIT may still have reached the file; the stable
            // entry IDs make the retry safe.
            Err(error) if error.code == "storage" => Err(DurableError::Unknown),
            Err(_) => Err(DurableError::Refused),
        }
    }
}

struct Open {
    /// Shared with the worker job that uses it; locked only inside a job.
    handle: Arc<Mutex<durable::Accepted>>,
    op: durable::OpKey,
    conversation: String,
    /// The external attempt already recorded, so a repeat is idempotent.
    begun: Option<String>,
}

/// A committed finish whose journal entries are not yet appended. The
/// entries are also in `durable_owed_journal`, written by the finish
/// transaction, so a crash before the append loses nothing.
struct Owed {
    op: durable::OpKey,
    record: DurableRecord,
    outcome: Finish,
    entries: Vec<RuntimeJournalEntry>,
}

pub(crate) struct DurableBinding {
    durable: Arc<durable::Durable>,
    journal: Arc<dyn JournalWriter>,
    runtime: tokio::runtime::Handle,
    open: Mutex<HashMap<OperationKey, Open>>,
    owed: Mutex<HashMap<OperationKey, Owed>>,
    /// Interned journal conversations, by tenant key and conversation ID.
    journals: Mutex<HashMap<(i64, String), durable::JournalKey>>,
    spent: Mutex<durable::Cost>,
    /// Test fault: the next external begin's transaction aborts inside the
    /// durable worker (connect-durable fault injection), as an I/O error.
    #[cfg(feature = "replace-test-reads")]
    fail_next_begin: std::sync::atomic::AtomicBool,
    /// Test evidence: external begins submitted to the durable worker, and
    /// those whose transaction the armed fault aborted (and that returned
    /// the worker's error).
    #[cfg(feature = "replace-test-reads")]
    begin_counts: Mutex<(u64, u64)>,
}

impl DurableBinding {
    pub(crate) fn new(
        durable: Arc<durable::Durable>,
        journal: Arc<dyn JournalWriter>,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self {
            durable,
            journal,
            runtime,
            open: Mutex::new(HashMap::new()),
            owed: Mutex::new(HashMap::new()),
            journals: Mutex::new(HashMap::new()),
            spent: Mutex::new(durable::Cost::default()),
            #[cfg(feature = "replace-test-reads")]
            fail_next_begin: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "replace-test-reads")]
            begin_counts: Mutex::new((0, 0)),
        }
    }

    pub(crate) fn durable(&self) -> &Arc<durable::Durable> {
        &self.durable
    }

    /// SQL work of every call so far (counted when the durable worker meters).
    pub(crate) fn spent(&self) -> durable::Cost {
        *self.spent.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn charge<R>(&self, done: durable::Done<R>) -> R {
        let mut spent = self.spent.lock().unwrap_or_else(|p| p.into_inner());
        spent.statements += done.cost.statements;
        spent.control_statements += done.cost.control_statements;
        spent.vm_steps += done.cost.vm_steps;
        done.value
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<OperationKey, Open>> {
        self.open.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn owed(&self) -> std::sync::MutexGuard<'_, HashMap<OperationKey, Owed>> {
        self.owed.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn write<R, F>(&self, body: F) -> Result<R, durable::Error>
    where
        F: for<'t, 'c> FnOnce(&'t mut durable::Tx<'c>) -> durable::Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.runtime
            .block_on(self.durable.write(body))
            .map(|done| self.charge(done))
    }

    fn record_id(&self, op: durable::OpKey) -> String {
        self.durable.ids().encode(op)
    }

    /// The stored record of `key` (status and replay after this process
    /// finished it, or after a restart): one read on the unique key.
    fn read_stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        let (owner, operation) = (owner_key(key), key.operation.clone());
        let found = self
            .runtime
            .block_on(
                self.durable
                    .read(move |r| r.operation(owner, operation.as_bytes())),
            )
            .map(|done| self.charge(done))
            .map_err(error)?;
        // Only replace records answer here; other commands' operations
        // belong to their own owners.
        Ok(found
            .filter(|record| record.command == durable::Command::ConnectionReplace)
            .map(|record| record_of(&record, key, &self.record_id(record.op))))
    }

    /// Append what a committed finish owes the journal; keep it owed on error.
    fn pay(&self, key: &OperationKey) -> Result<DurableRecord, DurableError> {
        let Some(owed) = self.owed().remove(key) else {
            return Err(DurableError::NotOpen);
        };
        match self.journal.append(&owed.entries) {
            Ok(()) => {
                // Clear the durable copy. If this write fails the row stays
                // and start-up replays it; the append skips present IDs.
                let op = owed.op;
                if let Err(error) = self.write(move |tx| tx.journal_paid(op)) {
                    tracing::warn!(target: "connect_service::replace", ?error, "Owed journal row left for start-up replay");
                }
                Ok(owed.record)
            }
            Err(error) => {
                self.owed().insert(key.clone(), owed);
                Err(match error {
                    DurableError::NotOpen => DurableError::Refused,
                    other => other,
                })
            }
        }
    }
}

/// The owner's durable key pair, as the credential binding carried it.
fn owner_key(key: &OperationKey) -> durable::PrincipalKey {
    durable::PrincipalKey::new(durable::TenantKey::new(key.keys.tenant), key.keys.principal)
}

/// The digest as stored: a hex SHA-256 is decoded; anything else is hashed.
pub(crate) fn digest_bytes(digest: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    match hex::decode(digest) {
        Ok(bytes) if bytes.len() == 32 => out.copy_from_slice(&bytes),
        _ => {
            use sha2::Digest;
            out.copy_from_slice(&sha2::Sha256::digest(digest.as_bytes()));
        }
    }
    out
}

fn command_of(command_type: &str) -> Option<durable::Command> {
    match command_type {
        "connection.replace" => Some(durable::Command::ConnectionReplace),
        _ => None,
    }
}

fn provider_of(provider: &str) -> Option<durable::Provider> {
    match provider {
        "device-takeover" => Some(durable::Provider::DeviceSignal),
        _ => None,
    }
}

fn error(error: durable::Error) -> DurableError {
    match error {
        // The worker reports Storage when a statement or the commit failed;
        // a failed COMMIT may still have reached the file.
        durable::Error::Storage => DurableError::Unknown,
        durable::Error::NotFound => DurableError::NotOpen,
        durable::Error::Conflict(_) => DurableError::NotOpen,
        durable::Error::Invalid(_)
        | durable::Error::Forbidden(_)
        | durable::Error::Stale { .. }
        | durable::Error::Busy
        | durable::Error::Closed => DurableError::Refused,
    }
}

fn record_of(
    record: &durable::OperationRecord,
    key: &OperationKey,
    record_id: &str,
) -> DurableRecord {
    use durable::OperationState as S;
    let (state, outcome) = match record.state {
        S::Accepted => (DurableState::Accepted, None),
        S::Committing => (DurableState::Committing, None),
        S::Succeeded => (
            DurableState::Completed,
            Some(Finish::Completed {
                result_json: record
                    .outcome
                    .as_deref()
                    .and_then(|p| std::str::from_utf8(p).ok())
                    .unwrap_or("{}")
                    .to_owned(),
            }),
        ),
        S::Cancelled => (DurableState::Cancelled, Some(Finish::Cancelled)),
        S::Failed => match super::replace_finish::problem(record) {
            Some(problem) => (DurableState::Failed, Some(Finish::Failed { problem })),
            // Interrupted: restart close-out, never a live finish. A
            // payload that disagrees with its stored code reads as refused.
            None if record.code == Some(durable::FailureCode::Interrupted) => {
                (DurableState::Failed, Some(Finish::Interrupted))
            }
            None => (
                DurableState::Failed,
                Some(Finish::Failed {
                    problem: connect_media::replace::FinishProblem::Refused,
                }),
            ),
        },
        S::Unknown => (DurableState::Unknown, Some(Finish::Unknown)),
    };
    DurableRecord {
        accepted: AcceptedRef {
            key: key.clone(),
            record_id: record_id.to_owned(),
        },
        digest: hex::encode(record.digest),
        state,
        outcome,
        attempts: Vec::new(),
    }
}

/// Finish an open attempt with `outcome`, keeping the handle, through
/// G5b's one mapping ([`super::replace_finish::StoredFinish`]). A live
/// deadline is a finish with durable `Expired`, from Accepted or
/// Committing. An unknown result after an attempt is the close-out
/// `Unknown`, conditional on the handle's revision (no read first).
fn finish_in(
    tx: &mut durable::Tx<'_>,
    handle: &durable::Accepted,
    begun: bool,
    outcome: &Finish,
) -> durable::Result<durable::OperationRecord> {
    use connect_media::replace::FinishOutcome;
    use durable::{Close, OperationState as S};
    let media = match outcome {
        Finish::Completed { result_json } => FinishOutcome::Committed {
            result_json: result_json.clone(),
        },
        // Committing + deadline: once the INVITE or cut was sent, the far
        // side may have applied it even though the deadline passed, so the
        // honest record is Unknown (reconciled later; never claims nothing
        // happened). Only when C4 proved by its teardown that nothing took
        // effect does the path finish ExpiredAfterTeardown, stored
        // Failed/expired. Before any attempt (Accepted) nothing was sent,
        // so a deadline is plainly Failed/expired.
        Finish::Failed {
            problem: connect_media::replace::FinishProblem::Expired,
        } if begun => FinishOutcome::Unknown,
        Finish::Failed { problem } => FinishOutcome::Failed {
            stage: String::new(),
            problem: *problem,
        },
        Finish::ExpiredAfterTeardown => FinishOutcome::Failed {
            stage: String::new(),
            problem: connect_media::replace::FinishProblem::Expired,
        },
        Finish::Cancelled => FinishOutcome::Cancelled,
        Finish::Unknown => FinishOutcome::Unknown,
        // The close-out start-up recovery writes: Interrupted from Accepted
        // leaves the operation ID retryable. Once an attempt was sent its
        // effect is uncertain, so it closes Unknown.
        Finish::Interrupted if begun => FinishOutcome::Unknown,
        Finish::Interrupted => {
            return tx.close_operation(
                handle.op(),
                S::Accepted,
                handle.revision(),
                Close::Interrupted,
            )
        }
    };
    match super::replace_finish::StoredFinish::of(&media) {
        Ok(stored) => tx.finish_kept(handle, stored.outcome()),
        Err(super::replace_finish::CloseOut::Unknown) if begun => tx.close_operation(
            handle.op(),
            S::Committing,
            handle.revision(),
            Close::Unknown,
        ),
        // Nothing was sent, so nothing can have applied: a definite failure
        // whose cause is uncertain.
        Err(super::replace_finish::CloseOut::Unknown) => {
            let failed = super::replace_finish::StoredFinish::of(&FinishOutcome::Failed {
                stage: String::new(),
                problem: connect_media::replace::FinishProblem::Uncertain,
            })
            .map_err(|_| durable::Error::Invalid("uncertain finish"))?;
            tx.finish_kept(handle, failed.outcome())
        }
        Err(super::replace_finish::CloseOut::Interrupted) => Err(durable::Error::Invalid(
            "interrupted is written only by close-out",
        )),
    }
}

/// The client state a finished record reports.
fn client_state(record: &DurableRecord) -> &'static str {
    match record.state {
        DurableState::Accepted => "accepted",
        DurableState::Committing => "committing",
        DurableState::Completed => "completed",
        DurableState::Failed => "failed",
        DurableState::Cancelled => "cancelled",
        DurableState::Unknown => "unknown",
    }
}

/// Owed entries as `durable_owed_journal` holds them.
pub(crate) fn encode_owed(entries: &[RuntimeJournalEntry]) -> durable::Result<Vec<u8>> {
    serde_json::to_vec(entries).map_err(|_| durable::Error::Invalid("owed journal entries"))
}

pub(crate) fn decode_owed(bytes: &[u8]) -> Option<Vec<RuntimeJournalEntry>> {
    serde_json::from_slice(bytes).ok()
}

/// The entry a restart close-out owes the operation's owner, from the row
/// alone: same shape and ID scheme as a live finish's entry.
pub(crate) fn closeout_entry(
    record: &durable::OperationRecord,
    record_id: &str,
    recipient: &str,
    conversation: &str,
) -> RuntimeJournalEntry {
    let (state, code) = match (record.state, record.code) {
        (durable::OperationState::Unknown, _) => ("unknown", None),
        (_, Some(durable::FailureCode::Expired)) => ("failed", Some("expired")),
        (_, Some(durable::FailureCode::Interrupted)) => ("failed", Some("interrupted")),
        _ => ("failed", None),
    };
    RuntimeJournalEntry {
        id: format!("rt-{record_id}-{}-0", record.revision),
        recipient: recipient.to_owned(),
        conversation_id: conversation.to_owned(),
        kind: "operation_updated".into(),
        data_json: serde_json::json!({
            "operation_id": String::from_utf8_lossy(&record.operation_id),
            "record_id": record_id,
            "command_type": "connection.replace",
            "state": state,
            "code": code,
            "outcome": serde_json::Value::Null,
        })
        .to_string(),
        resource_revision: record.revision,
        membership: None,
    }
}

/// Append every owed entry a finished operation left in connect-durable,
/// then clear each row (start-up, before admission). Idempotent: the
/// append skips entry IDs already present.
pub(crate) async fn pay_owed(
    durable: &durable::Durable,
    journal: &dyn JournalWriter,
) -> Result<usize, durable::Error> {
    let owed = durable.read(|r| r.owed_journal()).await?.value;
    let mut paid = 0;
    for (op, bytes) in owed {
        let Some(entries) = decode_owed(&bytes) else {
            tracing::warn!(target: "connect_service::replace", "Unreadable owed journal row kept");
            continue;
        };
        journal
            .append(&entries)
            .map_err(|_| durable::Error::Storage)?;
        durable.write(move |tx| tx.journal_paid(op)).await?;
        paid += 1;
    }
    Ok(paid)
}

/// The finish's journal entries, with IDs stable across retries.
fn entries_of(
    record: &durable::OperationRecord,
    view: &DurableRecord,
    conversation: &str,
    journal: &[JournalNote],
) -> Vec<RuntimeJournalEntry> {
    let code = view.outcome.as_ref().and_then(Finish::code);
    journal
        .iter()
        .enumerate()
        .map(|(n, note)| {
            let outcome: serde_json::Value =
                serde_json::from_str(&note.body_json).unwrap_or(serde_json::Value::Null);
            RuntimeJournalEntry {
                id: format!("rt-{}-{}-{n}", view.accepted.record_id, record.revision),
                recipient: note.recipient.clone(),
                conversation_id: conversation.to_owned(),
                kind: note.kind.to_owned(),
                data_json: serde_json::json!({
                    "operation_id": view.accepted.key.operation,
                    "record_id": view.accepted.record_id,
                    "command_type": "connection.replace",
                    "state": client_state(view),
                    "code": code,
                    "outcome": outcome,
                })
                .to_string(),
                resource_revision: record.revision,
                membership: note.membership.clone(),
            }
        })
        .collect()
}

impl DurableSink for DurableBinding {
    fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        self.read_stored(key)
    }

    fn accept(&self, record: &AcceptRecord) -> Result<Accept, DurableError> {
        let command = command_of(record.command_type).ok_or(DurableError::Refused)?;
        let owner = owner_key(&record.key);
        let operation = record.key.operation.clone();
        let digest = digest_bytes(&record.digest);
        let reserve = record.terminal_reserve;
        let expires_at = record.expires_at;
        let address = (record.key.keys.tenant, record.conversation.clone());
        let known = self
            .journals
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&address)
            .copied();
        let conversation = record.conversation.clone();
        let accepted = self.write(move |tx| {
            // First replace in this conversation: intern its address (one
            // statement, once); later accepts are one statement.
            let journal = match known {
                Some(key) => key,
                None => tx.journal_conversation(owner.tenant(), &conversation)?,
            };
            let accept = tx.accept(durable::AcceptIntent {
                owner,
                operation_id: operation.as_bytes(),
                command,
                digest: &digest,
                session: None,
                terminal_reserve: Some(reserve),
                expires_at,
                journal: Some(journal),
            })?;
            Ok((accept, journal))
        });
        let accepted = accepted.map(|(accept, journal)| {
            self.journals
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(address, journal);
            accept
        });
        match accepted {
            Ok(durable::Accept::New(handle)) => {
                let op = handle.op();
                let accepted = AcceptedRef {
                    key: record.key.clone(),
                    record_id: self.record_id(op),
                };
                self.lock().insert(
                    record.key.clone(),
                    Open {
                        handle: Arc::new(Mutex::new(handle)),
                        op,
                        conversation: record.conversation.clone(),
                        begun: None,
                    },
                );
                Ok(Accept::New(accepted))
            }
            Ok(durable::Accept::Replay(existing)) => Ok(Accept::Replay(record_of(
                &existing,
                &record.key,
                &self.record_id(existing.op),
            ))),
            Err(durable::Error::Conflict(_)) => Ok(Accept::Conflict),
            Err(other) => Err(error(other)),
        }
    }

    fn begin_external(
        &self,
        accepted: &AcceptedRef,
        attempt: &ExternalAttempt,
    ) -> Result<(), DurableError> {
        let provider = provider_of(attempt.provider).ok_or(DurableError::Refused)?;
        let handle = match self.lock().get(&accepted.key) {
            Some(open) if self.record_id(open.op) == accepted.record_id => {
                if open.begun.as_deref() == Some(attempt.id.as_str()) {
                    // The same attempt was recorded before: idempotent.
                    return Ok(());
                }
                open.handle.clone()
            }
            _ => return Err(DurableError::NotOpen),
        };
        #[cfg(feature = "replace-test-reads")]
        let fault = self
            .fail_next_begin
            .swap(false, std::sync::atomic::Ordering::AcqRel);
        #[cfg(feature = "replace-test-reads")]
        {
            self.begin_counts
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .0 += 1;
        }
        let written = self.write(move |tx| {
            let mut handle = handle.lock().unwrap_or_else(|p| p.into_inner());
            tx.begin_effect(
                &mut handle,
                durable::EffectIntent {
                    provider,
                    provider_ref: None,
                },
            )?;
            #[cfg(feature = "replace-test-reads")]
            if fault {
                tx.fault_abort_transaction();
            }
            Ok(())
        });
        #[cfg(feature = "replace-test-reads")]
        if fault && written.is_err() {
            self.begin_counts
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .1 += 1;
        }
        written.map_err(error)?;
        if let Some(open) = self.lock().get_mut(&accepted.key) {
            open.begun = Some(attempt.id.clone());
        }
        Ok(())
    }

    fn finish(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<DurableRecord, DurableError> {
        // A committed finish with entries still owed: append them.
        let owed = self
            .owed()
            .get(&accepted.key)
            .map(|o| (o.record.accepted.record_id.clone(), o.outcome.clone()));
        if let Some((record_id, done)) = owed {
            if record_id != accepted.record_id || done != *outcome {
                return Err(DurableError::NotOpen);
            }
            return self.pay(&accepted.key);
        }
        let open = self.lock().get(&accepted.key).map(|o| {
            (
                o.handle.clone(),
                o.op,
                o.conversation.clone(),
                o.begun.is_some(),
            )
        });
        let Some((handle, op, conversation, begun)) = open else {
            // Already finished by this process: idempotent for the same
            // outcome, refused otherwise.
            let stored = self
                .read_stored(&accepted.key)?
                .ok_or(DurableError::NotOpen)?;
            return match (&stored.outcome, stored.state.is_final()) {
                (Some(done), true)
                    if (done == outcome
                        || (done.code().is_some() && done.code() == outcome.code()))
                        && stored.accepted == *accepted =>
                {
                    Ok(stored)
                }
                _ => Err(DurableError::NotOpen),
            };
        };
        if self.record_id(op) != accepted.record_id {
            return Err(DurableError::NotOpen);
        }
        let written = outcome.clone();
        let (key, record_id, notes) = (
            accepted.key.clone(),
            accepted.record_id.clone(),
            journal.to_vec(),
        );
        let (finished, view, entries) = match self.write(move |tx| {
            let handle = handle.lock().unwrap_or_else(|p| p.into_inner());
            let finished = finish_in(tx, &handle, begun, &written)?;
            let view = record_of(&finished, &key, &record_id);
            let entries = entries_of(&finished, &view, &conversation, &notes);
            // M3: the owed entries commit with the finish.
            if !entries.is_empty() {
                tx.owe_journal(finished.op, &encode_owed(&entries)?)?;
            }
            Ok((finished, view, entries))
        }) {
            Ok(done) => done,
            // The handle stays open: the caller retries this finish.
            Err(other) => return Err(error(other)),
        };
        self.lock().remove(&accepted.key);
        self.owed().insert(
            accepted.key.clone(),
            Owed {
                op: finished.op,
                record: view,
                outcome: outcome.clone(),
                entries,
            },
        );
        self.pay(&accepted.key)
    }
}

#[cfg(test)]
#[path = "durable_binding_tests.rs"]
mod tests;

#[cfg(feature = "replace-test-reads")]
impl DurableBinding {
    /// Arm the test fault: the next external begin (a replace's cut or
    /// dial) aborts its connect-durable transaction after the INSERT ran.
    pub(crate) fn fail_next_begin_for_test(&self) {
        self.fail_next_begin
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// (external begins submitted, begins the armed fault aborted).
    pub(crate) fn begin_counts_for_test(&self) -> (u64, u64) {
        *self.begin_counts.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Test observation of one replace's connect-durable record: its state
    /// and every external attempt it began, in order, as
    /// (provider, state, owner epoch). None when no replace record exists.
    pub(crate) async fn record_and_effects_for_test(
        &self,
        key: &OperationKey,
    ) -> Result<Option<(DurableRecord, Vec<(String, String, u64)>)>, DurableError> {
        let (owner, operation) = (owner_key(key), key.operation.clone());
        let found = self
            .durable
            .read(move |r| {
                let Some(record) = r.operation(owner, operation.as_bytes())? else {
                    return Ok(None);
                };
                let effects = r.effects_of_for_test(record.op)?;
                Ok(Some((record, effects)))
            })
            .await
            .map(|done| done.value)
            .map_err(error)?;
        Ok(found
            .filter(|(record, _)| record.command == durable::Command::ConnectionReplace)
            .map(|(record, effects)| {
                (
                    record_of(&record, key, &self.record_id(record.op)),
                    effects
                        .into_iter()
                        .map(|e| {
                            (
                                format!("{:?}", e.provider),
                                format!("{:?}", e.state),
                                e.owner_epoch,
                            )
                        })
                        .collect(),
                )
            }))
    }
}
