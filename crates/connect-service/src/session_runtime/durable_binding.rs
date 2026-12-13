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
//! Keys: the tenant and owner are provisioned (`durable_tenants`,
//! `durable_principals`) inside the accept transaction the first time they
//! are seen, and read by ID there afterwards, until the credential binding
//! carries the integer keys (the SIP switch does the same). The client record
//! ID is the keyed-permutation encoding of `op_k`.
use super::durable_sink::{
    Accept, AcceptRecord, AcceptedRef, DurableError, DurableRecord, DurableSink, DurableState,
    ExternalAttempt, Finish, JournalNote, OperationKey,
};
use connect_durable as durable;
use connect_store::RuntimeJournalEntry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Coarse code stored beside the client code (which rides in the payload).
fn failure_code(code: &str) -> durable::FailureCode {
    use durable::FailureCode as F;
    match code {
        "forbidden" | "revoked" | "unauthorized" => F::Forbidden,
        "conflict" | "already_exists" => F::Conflict,
        "invalid_request" | "invalid" => F::Invalid,
        "timeout" | "deadline_exceeded" => F::Timeout,
        "unavailable" | "target_lost" | "capacity" => F::Unavailable,
        _ => F::Refused,
    }
}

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

/// A committed finish whose journal entries are not yet appended.
struct Owed {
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

    fn record_id(&self, op: durable::OpKey) -> String {
        self.durable.ids().encode(op)
    }

    /// The stored record of `key` (status and replay after this process
    /// finished it, or after a restart): one read on the unique key.
    pub(crate) fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        let (tenant, owner, operation) =
            (key.tenant.clone(), key.owner.clone(), key.operation.clone());
        let found = self
            .runtime
            .block_on(self.durable.read(move |r| {
                let Some(tenant) = r.tenant_by_id(&tenant)? else {
                    return Ok(None);
                };
                let Some(owner) = r.principal_by_id(tenant, &owner)? else {
                    return Ok(None);
                };
                r.operation(owner, operation.as_bytes())
            }))
            .map(|done| self.charge(done))
            .map_err(error)?;
        Ok(found.map(|record| record_of(&record, key, &self.record_id(record.op))))
    }

    /// Append what a committed finish owes the journal; keep it owed on error.
    fn pay(&self, key: &OperationKey) -> Result<DurableRecord, DurableError> {
        let Some(owed) = self.owed().remove(key) else {
            return Err(DurableError::NotOpen);
        };
        match self.journal.append(&owed.entries) {
            Ok(()) => Ok(owed.record),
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

/// The client code of a failed record: the payload's `code`, else the stored
/// coarse code's name.
fn client_code(record: &durable::OperationRecord) -> String {
    use durable::FailureCode as F;
    if let Some(code) = record
        .outcome
        .as_deref()
        .and_then(|p| serde_json::from_slice::<serde_json::Value>(p).ok())
        .and_then(|v| v["code"].as_str().map(str::to_owned))
    {
        return code;
    }
    match record.code {
        Some(F::Interrupted) => "interrupted",
        Some(F::Expired) => "expired",
        Some(F::Forbidden) => "forbidden",
        Some(F::Conflict) => "conflict",
        Some(F::Invalid) => "invalid_request",
        Some(F::Unavailable) => "unavailable",
        Some(F::ProviderFailed) => "provider_failed",
        Some(F::Timeout) => "timeout",
        Some(F::Refused) | None => "refused",
    }
    .to_owned()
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
        S::Failed => (
            DurableState::Failed,
            Some(Finish::Failed {
                code: client_code(record),
            }),
        ),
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

/// Finish an open attempt with `outcome`, keeping the handle. A deadline and
/// an unknown result after an attempt are close-outs, applied conditionally
/// on the handle's revision in the same transaction.
fn finish_in(
    tx: &mut durable::Tx<'_>,
    handle: &durable::Accepted,
    outcome: &Finish,
) -> durable::Result<durable::OperationRecord> {
    use durable::{Close, OperationState as S, Outcome};
    let close = |tx: &mut durable::Tx<'_>, close: Close| {
        let current = tx
            .reads()
            .operation_by_key(handle.op())?
            .ok_or(durable::Error::NotFound)?;
        if current.revision != handle.revision() {
            return Err(durable::Error::Conflict(
                "operation attempt is no longer open",
            ));
        }
        let close = match (current.state, close) {
            // An expired command that already sent an attempt is unknown.
            (S::Committing, Close::Expired) => Close::Unknown,
            (_, close) => close,
        };
        tx.close_operation(current.op, current.state, current.revision, close)
    };
    match outcome {
        Finish::Completed { result_json } => {
            tx.finish_kept(handle, Outcome::Succeeded(Some(result_json.as_bytes())))
        }
        Finish::Failed { code } if code == "expired" => close(tx, Close::Expired),
        Finish::Failed { code } => {
            let payload = serde_json::json!({ "code": code }).to_string();
            tx.finish_kept(
                handle,
                Outcome::Failed {
                    code: failure_code(code),
                    payload: Some(payload.as_bytes()),
                },
            )
        }
        Finish::Cancelled => tx.finish_kept(handle, Outcome::Cancelled(None)),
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
    view: &DurableRecord,
    conversation: &str,
    journal: &[JournalNote],
) -> Vec<RuntimeJournalEntry> {
    let code = match &view.outcome {
        Some(Finish::Failed { code }) => Some(code.clone()),
        _ => None,
    };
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
    fn accept(&self, record: &AcceptRecord) -> Result<Accept, DurableError> {
        let command = command_of(record.command_type).ok_or(DurableError::Refused)?;
        let (tenant_id, owner_id) = (record.key.tenant.clone(), record.key.owner.clone());
        let operation = record.key.operation.clone();
        let digest = digest_bytes(&record.digest);
        let reserve = record.terminal_reserve;
        let expires_at = record.expires_at;
        let accepted = self.write(move |tx| {
            let tenant = match tx.reads().tenant_by_id(&tenant_id)? {
                Some(tenant) => tenant,
                None => tx.provision_tenant(&tenant_id)?,
            };
            let owner = match tx.reads().principal_by_id(tenant, &owner_id)? {
                Some(owner) => owner,
                None => tx.provision_principal(tenant, &owner_id)?,
            };
            let accept = tx.accept(durable::AcceptIntent {
                owner,
                operation_id: operation.as_bytes(),
                command,
                digest: &digest,
                session: None,
                terminal_reserve: Some(reserve),
                expires_at,
            })?;
            Ok(accept)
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
        self.write(move |tx| {
            let mut handle = handle.lock().unwrap_or_else(|p| p.into_inner());
            tx.begin_effect(
                &mut handle,
                durable::EffectIntent {
                    provider,
                    provider_ref: None,
                },
            )
            .map(|_| ())
        })
        .map_err(error)?;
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
        let open = self
            .lock()
            .get(&accepted.key)
            .map(|o| (o.handle.clone(), o.op, o.conversation.clone()));
        let Some((handle, op, conversation)) = open else {
            // Already finished by this process: idempotent for the same
            // outcome, refused otherwise.
            let stored = self.stored(&accepted.key)?.ok_or(DurableError::NotOpen)?;
            return match (&stored.outcome, stored.state.is_final()) {
                (Some(done), true) if done == outcome && stored.accepted == *accepted => Ok(stored),
                _ => Err(DurableError::NotOpen),
            };
        };
        if self.record_id(op) != accepted.record_id {
            return Err(DurableError::NotOpen);
        }
        let written = outcome.clone();
        let finished = match self.write(move |tx| {
            let handle = handle.lock().unwrap_or_else(|p| p.into_inner());
            finish_in(tx, &handle, &written)
        }) {
            Ok(finished) => finished,
            // The handle stays open: the caller retries this finish.
            Err(other) => return Err(error(other)),
        };
        self.lock().remove(&accepted.key);
        let view = record_of(&finished, &accepted.key, &accepted.record_id);
        let entries = entries_of(&finished, &view, &conversation, journal);
        self.owed().insert(
            accepted.key.clone(),
            Owed {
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
