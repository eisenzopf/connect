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

/// connect-store's single journal writer, as the binding uses it: it
/// appends inside a durable job's transaction (the Store's file is the
/// durable file, boundary entry 6).
pub(crate) trait JournalWriter: Send + Sync + 'static {
    /// Append `entries` in `tx`. An error fails the job, so the finish or
    /// close-out it belongs to rolls back with it.
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[RuntimeJournalEntry],
    ) -> durable::Result<()>;
    /// Held from before the job is queued until its commit or rollback is
    /// reported, so the Store's in-process facts see the append.
    fn unit(&self, rows: usize) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError>;
    /// The conversation ID a stored key names, read in `tx` (start-up
    /// close-outs only).
    fn conversation_in(
        &self,
        tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>>;
}

impl JournalWriter for connect_store::Store {
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[RuntimeJournalEntry],
    ) -> durable::Result<()> {
        tx.append_transition_journal(entries)
    }
    fn unit(&self, rows: usize) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
        self.runtime_journal_unit(rows)
            .map(Some)
            .map_err(|_| DurableError::Refused)
    }
    fn conversation_in(
        &self,
        tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>> {
        tx.transition_conversation(key)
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

struct Attempt {
    handle: Arc<durable::Accepted>,
    effects: Vec<(ExternalAttempt, Option<durable::EffectKey>)>,
}

pub(crate) struct DurableBinding {
    durable: Arc<durable::Durable>,
    journal: Arc<dyn JournalWriter>,
    runtime: tokio::runtime::Handle,
    open: Mutex<HashMap<OperationKey, Open>>,
    spent: Mutex<durable::Cost>,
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
        "device-takeover" | "telephone-cut" => Some(durable::Provider::DeviceSignal),
        "sip-invite" => Some(durable::Provider::SipReplace),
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
            created_at: record.accepted_at / 1000,
            accepted_revision: record.accepted_revision,
        },
        conversation_id: record.source.as_ref().map(|s| s.conversation_id.clone()),
        session_id: record.source.as_ref().map(|s| s.session_id.clone()),
        connection_id: record.source.as_ref().and_then(|s| s.connection_id.clone()),
        expected_revision: record.source.as_ref().and_then(|s| s.expected_revision),
        created_at: record.accepted_at / 1000,
        updated_at: record.updated_at / 1000,
        expires_at: record.expires_at.map(|ms| ms / 1000),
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
            "session_id": record.source.as_ref().map(|s| &s.session_id),
            "connection_id": record.source.as_ref().and_then(|s| s.connection_id.as_deref()),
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
                    "session_id": view.session_id,
                    "connection_id": view.connection_id,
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
        // The conversation's integer key comes from the Session owner with
        // the record: the accept INSERT stores it, no lookup and no
        // interning.
        let conversation = record.conversation_k;
        let source = durable::OperationSource {
            conversation_id: record.conversation.clone(),
            session_id: record.session.clone(),
            connection_id: record.connection.clone(),
            expected_revision: record.expected_revision,
        };
        let accepted = self.write(move |tx| {
            tx.accept_with_source(
                durable::AcceptIntent {
                    owner,
                    operation_id: operation.as_bytes(),
                    command,
                    digest: &digest,
                    session: None,
                    terminal_reserve: Some(reserve),
                    expires_at,
                    journal: Some(conversation),
                },
                Some(&source),
            )
        });
        match accepted {
            Ok(durable::Accept::New(handle)) => {
                let op = handle.op();
                let accepted = AcceptedRef {
                    key: record.key.clone(),
                    record_id: self.record_id(op),
                    created_at: handle.accepted_at() / 1000,
                    accepted_revision: handle.revision(),
                };
                self.lock().insert(
                    record.key.clone(),
                    Open {
                        attempt: Arc::new(Mutex::new(Attempt {
                            handle: Arc::new(handle),
                            effects: Vec::new(),
                        })),
                        op,
                        accepted_revision: accepted.accepted_revision,
                        conversation: record.conversation.clone(),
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
        if let Some((old, key)) = open.effects.iter().find(|(a, _)| a.id == attempt.id) {
            return if old == attempt && key.is_some() {
                Ok(())
            } else {
                Err(DurableError::Refused)
            };
        }
        // Only a correlated Unpublished reopens the device cut. Settle
        // that attempt in the next begin, before the retry can be sent.
        // Dial and telephone cut are separate phases, never replacements.
        let retired = open
            .effects
            .iter()
            .enumerate()
            .find_map(|(index, (old, key))| {
                (old.provider == "device-takeover" && attempt.provider == old.provider)
                    .then_some(*key)
                    .flatten()
                    .map(|k| (index, k))
            });
        let handle = open.handle.clone();
        let call_id =
            (provider == durable::Provider::SipReplace).then(|| attempt.idempotency_key.clone());
        let (next, effect) = self
            .write(move |tx| {
                if let Some((_, prior)) = retired {
                    tx.settle_effect(prior, durable::Settlement::Failed, None)?;
                }
                tx.begin_effect_kept(
                    &handle,
                    durable::EffectIntent {
                        provider,
                        provider_ref: call_id.as_deref(),
                    },
                )
            })
            .map_err(error)?;
        if let Some((index, _)) = retired {
            open.effects[index].1 = None;
        }
        open.handle = Arc::new(next);
        open.effects.push((attempt.clone(), Some(effect)));
        Ok(())
    }

    fn finish(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<DurableRecord, DurableError> {
        if journal
            .iter()
            .any(|note| note.recipient != accepted.key.owner)
        {
            return Err(DurableError::Refused);
        }
        let open = self
            .lock()
            .get(&accepted.key)
            .filter(|o| o.accepted_revision == accepted.accepted_revision)
            .map(|o| (o.attempt.clone(), o.op, o.conversation.clone()));
        let Some((current, op, conversation)) = open else {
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
        let writer = self.journal.clone();
        // Held across the job: the Store sees the append once it settled.
        let open = current.lock().unwrap_or_else(|p| p.into_inner());
        let handle = open.handle.clone();
        let effects: Vec<_> = open.effects.iter().filter_map(|(_, key)| *key).collect();
        let unit = self.journal.unit(journal.len())?;
        let written = self.write(move |tx| {
            let finished = finish_in(tx, &handle, !effects.is_empty(), &written)?;
            for effect in effects {
                match finished.state {
                    durable::OperationState::Succeeded => {
                        tx.settle_effect(effect, durable::Settlement::Confirmed, None)?;
                    }
                    durable::OperationState::Failed | durable::OperationState::Cancelled => {
                        tx.settle_effect(effect, durable::Settlement::Failed, None)?;
                    }
                    durable::OperationState::Unknown => {
                        tx.lose_effect_outcome(effect)?;
                    }
                    _ => return Err(durable::Error::Invalid("expected a terminal outcome")),
                }
            }
            let view = record_of(&finished, &key, &record_id);
            let entries = entries_of(&finished, &view, &conversation, &notes);
            // The entries commit with the finish, or neither does.
            writer.append_in(tx, &entries)?;
            Ok(view)
        });
        drop(unit);
        match written {
            Ok(view) => {
                let mut handles = self.lock();
                if handles
                    .get(&accepted.key)
                    .is_some_and(|o| Arc::ptr_eq(&o.attempt, &current))
                {
                    handles.remove(&accepted.key);
                }
                Ok(view)
            }
            // The handle stays open: the caller retries this finish.
            Err(other) => Err(error(other)),
        }
    }
}

#[cfg(test)]
#[path = "durable_binding_tests.rs"]
mod tests;
