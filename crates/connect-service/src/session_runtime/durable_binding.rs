//! [`DurableSink`] bound to `connect-durable` (D6).
//!
//! Each call is one transaction on the durable crate's ordered worker:
//!
//! - `accept`: one operation row (`Tx::accept`);
//! - `begin_external`: the attempt as Submitting plus the operation's move to
//!   Committing (`Tx::begin_effect`), committed before the attempt is sent;
//! - `finish`: the outcome and the client journal entries together
//!   (`Tx::finish` then `Tx::append`, one commit).
//!
//! The binding keeps the durable crate's `Accepted` handle of every open
//! command so that only the accepting process can finish it, and only once.
//! Methods block on the worker; they run on the service's durable lane
//! (`spawn_blocking`), never in an owner turn or on a media path.
use super::durable_sink::{
    Accept, AcceptRecord, AcceptedRef, DurableError, DurableRecord, DurableSink, DurableState,
    ExternalAttempt, Finish, JournalNote, OperationKey,
};
use connect_durable as durable;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Failure code of a cancelled command (the durable crate has no Cancelled
/// state: a cancel is a failed outcome with this code).
pub(crate) const CANCELLED: &str = "cancelled";

struct Open {
    handle: durable::Accepted,
    conversation: String,
}

pub(crate) struct DurableBinding {
    durable: Arc<durable::Durable>,
    runtime: tokio::runtime::Handle,
    open: Mutex<HashMap<OperationKey, Open>>,
    spent: Mutex<durable::Cost>,
}

impl DurableBinding {
    pub(crate) fn new(durable: Arc<durable::Durable>, runtime: tokio::runtime::Handle) -> Self {
        Self {
            durable,
            runtime,
            open: Mutex::new(HashMap::new()),
            spent: Mutex::new(durable::Cost::default()),
        }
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

/// Finish an open attempt with `outcome`. `expired` and an unknown result
/// after an attempt are restart-style close-outs in the durable crate, so they
/// are applied conditionally on the revision read in the same transaction.
fn finish_in(
    tx: &mut durable::Tx<'_>,
    handle: durable::Accepted,
    outcome: &Finish,
) -> durable::Result<durable::OperationRecord> {
    use durable::{Close, OperationState as S, Outcome};
    let close = |tx: &mut durable::Tx<'_>, handle: durable::Accepted, close: Close| {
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
            tx.finish(handle, Outcome::Succeeded(Some(result_json)))
        }
        Finish::Failed { code } if code == durable::EXPIRED => close(tx, handle, Close::Expired),
        Finish::Failed { code } => tx.finish(
            handle,
            Outcome::Failed {
                code,
                outcome_json: None,
            },
        ),
        Finish::Cancelled => tx.finish(
            handle,
            Outcome::Failed {
                code: CANCELLED,
                outcome_json: None,
            },
        ),
        Finish::Unknown => close(tx, handle, Close::Unknown),
    }
}

impl DurableSink for DurableBinding {
    fn accept(&self, record: &AcceptRecord) -> Result<Accept, DurableError> {
        let key = key_of(&record.key);
        let command_type = record.command_type;
        let digest = record.digest.clone();
        let conversation = record.conversation.clone();
        let session = record.session.clone();
        let intent = record.intent_json.clone();
        let accepted = self.write(move |tx| {
            tx.accept(durable::AcceptIntent {
                key: &key,
                command_type,
                digest: &digest,
                conversation_id: Some(&conversation),
                session_id: Some(&session),
                intent_json: Some(&intent),
                expires_at: None,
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
                        handle,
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
        // The durable crate's handle is not shareable, so the attempt is
        // written by a transaction that borrows it back for its duration.
        let open = self
            .lock()
            .remove(&accepted.key)
            .ok_or(DurableError::NotOpen)?;
        if open.handle.record_id().to_string() != accepted.record_id {
            self.lock().insert(accepted.key.clone(), open);
            return Err(DurableError::NotOpen);
        }
        let attempt = attempt.clone();
        let Open {
            handle,
            conversation,
        } = open;
        let (handle, result) = self
            .runtime
            .block_on(self.durable.write(move |tx| {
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
                    Ok(()) => Ok((handle, Ok(()))),
                    // The same attempt was recorded before: idempotent.
                    Err(durable::Error::Conflict(_)) => Ok((handle, Err(()))),
                    Err(other) => Err(other),
                }
            }))
            .map(|done| self.charge(done))
            .map_err(error)?;
        self.lock().insert(
            accepted.key.clone(),
            Open {
                handle,
                conversation,
            },
        );
        // Err(()) is the same attempt recorded earlier: nothing new to send
        // past what was already reserved, which is the caller's concern.
        let _ = result;
        Ok(())
    }

    fn finish(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<DurableRecord, DurableError> {
        let open = self.lock().remove(&accepted.key);
        let Some(Open {
            handle,
            conversation,
        }) = open
        else {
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
                (Some(done), true) if done == outcome => Ok(stored),
                _ => Err(DurableError::NotOpen),
            };
        };
        if handle.record_id().to_string() != accepted.record_id {
            return Err(DurableError::NotOpen);
        }
        let outcome = outcome.clone();
        let journal = journal.to_vec();
        let finished = self.write(move |tx| {
            let finished = finish_in(tx, handle, &outcome)?;
            if journal.is_empty() {
                return Ok(finished);
            }
            let link = finished.link();
            let ids: Vec<String> = journal
                .iter()
                .map(|_| uuid::Uuid::new_v4().to_string())
                .collect();
            let entries: Vec<durable::JournalEntry<'_>> = journal
                .iter()
                .zip(&ids)
                .map(|(note, id)| {
                    let membership =
                        note.membership
                            .as_ref()
                            .map(|(participant, epoch)| durable::Membership {
                                participant_id: participant,
                                epoch: *epoch,
                            });
                    durable::JournalEntry {
                        id,
                        recipient: &note.recipient,
                        conversation_id: &conversation,
                        kind: note.kind,
                        resource: durable::Resource {
                            kind: "operation",
                            id: link.operation_id(),
                        },
                        resource_revision: finished.revision,
                        recipient_participant_id: membership.map(|m| m.participant_id),
                        recipient_epoch: membership.map(|m| m.epoch),
                        operation: Some(&link),
                        source: None,
                        body_json: Some(&note.body_json),
                        observed_at: None,
                        basis: durable::Basis {
                            membership,
                            resource_revision: finished.revision,
                        },
                    }
                })
                .collect();
            tx.append(&entries)?;
            Ok(finished)
        });
        finished.map(|r| record_of(&r)).map_err(error)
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
