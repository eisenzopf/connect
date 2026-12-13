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
//! Durable states (schema v1): a deadline is Failed with code `expired`
//! (Unknown if an attempt was already sent); a cancel is Failed with code
//! [`CANCELLED`], because v1 has no Cancelled state. Schema v2 adds a
//! `cancelled` state: only [`finish_in`] and [`record_of`] change.
use super::durable_sink::{
    Accept, AcceptRecord, AcceptedRef, DurableError, DurableRecord, DurableSink, DurableState,
    ExternalAttempt, Finish, JournalNote, OperationKey,
};
use connect_durable as durable;
use connect_store::RuntimeJournalEntry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Failure code of a cancelled command (schema v1 has no Cancelled state: a
/// cancel is a failed outcome with this code; v2 writes `cancelled`).
pub(crate) const CANCELLED: &str = "cancelled";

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
    handle: Arc<durable::Accepted>,
    conversation: String,
}

/// A committed finish whose journal entries are not yet appended.
struct Owed {
    record: durable::OperationRecord,
    outcome: Finish,
    entries: Vec<RuntimeJournalEntry>,
}

pub(crate) struct DurableBinding {
    durable: Arc<durable::Durable>,
    journal: Arc<dyn JournalWriter>,
    runtime: tokio::runtime::Handle,
    open: Mutex<HashMap<OperationKey, Open>>,
    owed: Mutex<HashMap<OperationKey, Owed>>,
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
            owed: Mutex::new(HashMap::new()),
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

    /// Append what a committed finish owes the journal; keep it owed on error.
    fn pay(&self, key: &OperationKey) -> Result<DurableRecord, DurableError> {
        let Some(owed) = self.owed().remove(key) else {
            return Err(DurableError::NotOpen);
        };
        match self.journal.append(&owed.entries) {
            Ok(()) => Ok(record_of(&owed.record)),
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

fn key_of(key: &OperationKey) -> durable::OperationKey {
    durable::OperationKey::new(&key.tenant, &key.owner, &key.operation)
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
        | durable::Error::Busy
        | durable::Error::Closed => DurableError::Refused,
    }
}

fn record_of(record: &durable::OperationRecord) -> DurableRecord {
    use durable::OperationState as S;
    let (state, outcome) = match record.state {
        S::Accepted => (DurableState::Accepted, None),
        S::Committing => (DurableState::Committing, None),
        S::Succeeded => (
            DurableState::Completed,
            Some(Finish::Completed {
                result_json: record.outcome_json.clone().unwrap_or_else(|| "{}".into()),
            }),
        ),
        S::Failed if record.code.as_deref() == Some(CANCELLED) => {
            (DurableState::Cancelled, Some(Finish::Cancelled))
        }
        S::Failed => (
            DurableState::Failed,
            Some(Finish::Failed {
                code: record.code.clone().unwrap_or_default(),
            }),
        ),
        S::Unknown => (DurableState::Unknown, Some(Finish::Unknown)),
    };
    DurableRecord {
        accepted: AcceptedRef {
            key: OperationKey {
                tenant: record.key.tenant_id.clone(),
                owner: record.key.owner_id.clone(),
                operation: record.key.operation_id.clone(),
            },
            record_id: record.record_id.to_string(),
        },
        digest: record.digest.clone(),
        state,
        outcome,
        attempts: Vec::new(),
    }
}

/// Finish an open attempt with `outcome`, keeping the handle. `expired` and
/// an unknown result after an attempt are restart-style close-outs in schema
/// v1, so they are applied conditionally on the revision read in the same
/// transaction.
fn finish_in(
    tx: &mut durable::Tx<'_>,
    handle: &durable::Accepted,
    outcome: &Finish,
) -> durable::Result<durable::OperationRecord> {
    use durable::{Close, OperationState as S, Outcome};
    let close = |tx: &mut durable::Tx<'_>, close: Close| {
        let current = tx
            .reads()
            .operation(handle.key())?
            .ok_or(durable::Error::NotFound)?;
        if current.attempt != handle.attempt() {
            return Err(durable::Error::Conflict(
                "operation attempt is no longer open",
            ));
        }
        let from = current.state;
        let close = match (from, close) {
            // An expired command that already sent an attempt is unknown.
            (S::Committing, Close::Expired) => Close::Unknown,
            (_, close) => close,
        };
        tx.close_operation(current.record_id, from, current.revision, close)
    };
    match outcome {
        Finish::Completed { result_json } => {
            tx.finish_kept(handle, Outcome::Succeeded(Some(result_json)))
        }
        Finish::Failed { code } if code == durable::EXPIRED => close(tx, Close::Expired),
        Finish::Failed { code } => tx.finish_kept(
            handle,
            Outcome::Failed {
                code,
                outcome_json: None,
            },
        ),
        Finish::Cancelled => tx.finish_kept(
            handle,
            Outcome::Failed {
                code: CANCELLED,
                outcome_json: None,
            },
        ),
        Finish::Unknown => close(tx, Close::Unknown),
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

/// The finish's journal entries, with IDs stable across retries.
fn entries_of(
    record: &durable::OperationRecord,
    conversation: &str,
    journal: &[JournalNote],
) -> Vec<RuntimeJournalEntry> {
    let view = record_of(record);
    journal
        .iter()
        .enumerate()
        .map(|(n, note)| {
            let outcome: serde_json::Value =
                serde_json::from_str(&note.body_json).unwrap_or(serde_json::Value::Null);
            RuntimeJournalEntry {
                id: format!(
                    "rt-{}-{}-{}-{n}",
                    record.record_id, record.attempt, record.revision
                ),
                recipient: note.recipient.clone(),
                conversation_id: conversation.to_owned(),
                kind: note.kind.to_owned(),
                data_json: serde_json::json!({
                    "operation_id": record.key.operation_id,
                    "record_id": record.record_id.to_string(),
                    "command_type": record.command_type,
                    "state": client_state(&view),
                    "code": record.code,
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
    fn accept(&self, record: &AcceptRecord) -> Result<Accept, DurableError> {
        let key = key_of(&record.key);
        let command_type = record.command_type;
        let digest = record.digest.clone();
        let conversation = record.conversation.clone();
        let session = record.session.clone();
        let intent = record.intent_json.clone();
        let expires_at = record.expires_at;
        let accepted = self.write(move |tx| {
            tx.accept(durable::AcceptIntent {
                key: &key,
                command_type,
                digest: &digest,
                conversation_id: Some(&conversation),
                session_id: Some(&session),
                intent_json: Some(&intent),
                expires_at,
            })
        });
        match accepted {
            Ok(durable::Accept::New(handle)) => {
                let accepted = AcceptedRef {
                    key: record.key.clone(),
                    record_id: handle.record_id().to_string(),
                };
                self.lock().insert(
                    record.key.clone(),
                    Open {
                        handle: Arc::new(handle),
                        conversation: record.conversation.clone(),
                    },
                );
                Ok(Accept::New(accepted))
            }
            Ok(durable::Accept::Replay(existing)) => Ok(Accept::Replay(record_of(&existing))),
            Err(durable::Error::Conflict(_)) => Ok(Accept::Conflict),
            Err(other) => Err(error(other)),
        }
    }

    fn begin_external(
        &self,
        accepted: &AcceptedRef,
        attempt: &ExternalAttempt,
    ) -> Result<(), DurableError> {
        let handle = match self.lock().get(&accepted.key) {
            Some(open) if open.handle.record_id().to_string() == accepted.record_id => {
                open.handle.clone()
            }
            _ => return Err(DurableError::NotOpen),
        };
        let attempt = attempt.clone();
        self.write(move |tx| {
            let result = tx.begin_effect(
                &handle,
                durable::EffectIntent {
                    id: &attempt.id,
                    provider: attempt.provider,
                    idempotency_key: &attempt.idempotency_key,
                    provider_ref: None,
                },
            );
            match result {
                // The same attempt was recorded before: idempotent.
                Ok(()) | Err(durable::Error::Conflict(_)) => Ok(()),
                Err(other) => Err(other),
            }
        })
        .map_err(error)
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
            .map(|o| (o.record.record_id.to_string(), o.outcome.clone()));
        if let Some((record_id, done)) = owed {
            if record_id != accepted.record_id || done != *outcome {
                return Err(DurableError::NotOpen);
            }
            return self.pay(&accepted.key);
        }
        let open = self
            .lock()
            .get(&accepted.key)
            .map(|o| (o.handle.clone(), o.conversation.clone()));
        let Some((handle, conversation)) = open else {
            // Already finished by this process: idempotent for the same
            // outcome, refused otherwise.
            let key = key_of(&accepted.key);
            let stored = self
                .runtime
                .block_on(self.durable.read(move |r| r.operation(&key)))
                .map(|done| self.charge(done))
                .map_err(error)?
                .ok_or(DurableError::NotOpen)?;
            let stored = record_of(&stored);
            return match (&stored.outcome, stored.state.is_final()) {
                (Some(done), true) if done == outcome && stored.accepted == *accepted => Ok(stored),
                _ => Err(DurableError::NotOpen),
            };
        };
        if handle.record_id().to_string() != accepted.record_id {
            return Err(DurableError::NotOpen);
        }
        let written = outcome.clone();
        let kept = handle.clone();
        let finished = match self.write(move |tx| finish_in(tx, &kept, &written)) {
            Ok(finished) => finished,
            // The handle stays open: the caller retries this finish.
            Err(other) => return Err(error(other)),
        };
        self.lock().remove(&accepted.key);
        let entries = entries_of(&finished, &conversation, journal);
        self.owed().insert(
            accepted.key.clone(),
            Owed {
                record: finished,
                outcome: outcome.clone(),
                entries,
            },
        );
        self.pay(&accepted.key)
    }

    fn unfinished(&self) -> Result<Vec<DurableRecord>, DurableError> {
        let rows = self
            .runtime
            .block_on(self.durable.read(|r| r.unfinished_operations()))
            .map(|done| self.charge(done))
            .map_err(error)?;
        Ok(rows.iter().map(record_of).collect())
    }
}

#[cfg(test)]
#[path = "durable_binding_tests.rs"]
mod tests;
