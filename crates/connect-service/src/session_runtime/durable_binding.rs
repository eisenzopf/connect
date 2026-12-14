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

    /// A replay, including a lost acknowledgment after a successful
    /// commit, must answer from the exact completed admission. A different
    /// outcome or a stale pre-interruption handle cannot finish it again.
    fn finished_answer(
        &self,
        accepted: &AcceptedRef,
        outcome: &Finish,
    ) -> Result<DurableRecord, DurableError> {
        let row = self
            .read_operation(&accepted.key)?
            .ok_or(DurableError::NotOpen)?;
        // The first send advances the row exactly once. Further attempts
        // leave it Committing. An additional reconciliation revision is
        // outside the original finish and cannot answer as its retry.
        let begun = match row.revision.checked_sub(row.accepted_revision) {
            Some(1) => false,
            Some(2) => true,
            _ => return Err(DurableError::NotOpen),
        };
        let stored = record_of(&row, &accepted.key, &self.record_id(row.op)).map_err(error)?;
        let normalized = mapping::terminal_override(outcome, begun);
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
        Ok(found.filter(|record| record.command == durable::Command::ConnectionReplace))
    }
}

#[path = "durable_journal.rs"]
mod journal;
#[path = "durable_mapping.rs"]
mod mapping;
pub(crate) use journal::closeout_entry;
use journal::entries_of;
use mapping::{command_of, error, finish_in, owner_key, provider_of, record_of};
pub(crate) use mapping::{digest_bytes, replacement_source};

impl DurableSink for DurableBinding {
    fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        self.read_operation(key)?
            .map(|record| record_of(&record, key, &self.record_id(record.op)))
            .transpose()
            .map_err(error)
    }

    fn accept(&self, record: &AcceptRecord) -> Result<Accept, DurableError> {
        let command = command_of(record.command_type).ok_or(DurableError::Refused)?;
        // No later membership lookup can reconstruct an earlier epoch.
        if record.authority.is_none() {
            return Err(DurableError::Refused);
        }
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
            authority: record.authority.clone(),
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
            Ok(durable::Accept::Replay(existing)) => {
                record_of(&existing, &record.key, &self.record_id(existing.op))
                    .map(Accept::Replay)
                    .map_err(error)
            }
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
            return self.finished_answer(accepted, outcome);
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
        let mut unit = self.journal.unit(0)?;
        let written = self.write(move |tx| {
            let finished = finish_in(tx, &handle, !effects.is_empty(), written)?;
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
            let view = record_of(&finished, &key, &record_id)?;
            let entries = entries_of(&finished, &view, &conversation, &notes)?;
            // The entries commit with the finish, or neither does.
            writer.append_in(tx, &entries)?;
            Ok(view)
        });
        // A refused job rolled back. A failed COMMIT can be uncertain,
        // so retain the conservative upper bound for that case.
        if matches!(&written, Ok(_) | Err(durable::Error::Storage)) {
            if let Some(unit) = unit.as_mut() {
                unit.appended(journal.len());
            }
        }
        drop(unit);
        let view = match written {
            Ok(view) => view,
            Err(durable::Error::Conflict(_)) => self.finished_answer(accepted, outcome)?,
            // Keep the handle for a retry after a failed write.
            Err(other) => return Err(error(other)),
        };
        let mut handles = self.lock();
        if handles
            .get(&accepted.key)
            .is_some_and(|o| Arc::ptr_eq(&o.attempt, &current))
        {
            handles.remove(&accepted.key);
        }
        Ok(view)
    }
}

#[cfg(test)]
#[path = "durable_binding_tests.rs"]
mod tests;
