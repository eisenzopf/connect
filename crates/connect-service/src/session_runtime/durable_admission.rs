//! The original worker alone can recover a lost acceptance reply. An
//! ordinary replay cannot manufacture a new attempt from an Accepted row.
use super::*;
use std::sync::{OnceLock, Weak};

#[derive(Clone)]
pub(crate) struct Reservation {
    issued: Arc<OnceLock<Issued>>,
    current: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl Reservation {
    pub(crate) fn guarded(current: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self {
            issued: Arc::default(),
            current: Arc::new(current),
        }
    }
}

#[cfg(test)]
impl Default for Reservation {
    fn default() -> Self {
        Self::guarded(|| true)
    }
}

struct Issued {
    writer: Weak<durable::Durable>,
    handle: Arc<durable::Accepted>,
}

fn source_of(record: &AcceptRecord) -> durable::OperationSource {
    durable::OperationSource {
        conversation_id: record.conversation.clone(),
        session_id: record.session.clone(),
        connection_id: record.connection.clone(),
        expected_revision: record.expected_revision,
        authority: record
            .authority
            .clone()
            .map(durable::OperationAuthority::Replacement),
    }
}

impl DurableBinding {
    /// The normal path still issues one INSERT and no read. Capture the
    /// handle inside the transaction but never expose it before commit.
    pub(super) fn issue_reservation(
        &self,
        record: &AcceptRecord,
        reservation: &Reservation,
    ) -> durable::Result<Option<durable::OperationRecord>> {
        let command = command_of(record.command_type)
            .ok_or(durable::Error::Invalid("invalid replacement command"))?;
        if record.authority.is_none() || reservation.issued.get().is_some() {
            return Err(durable::Error::Invalid("invalid replacement reservation"));
        }
        let owner = owner_key(&record.key);
        let operation = record.key.operation.clone();
        let digest = digest_bytes(&record.digest);
        let reserve = record.terminal_reserve;
        let expires_at = record.expires_at;
        let conversation = record.conversation_k;
        let source = source_of(record);
        let directory = self.journal.clone();
        let issued = reservation.issued.clone();
        let current = reservation.current.clone();
        let writer = Arc::downgrade(&self.durable);
        self.write(move |tx| {
            match tx.accept_with_source(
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
            )? {
                durable::Accept::New(handle) => {
                    // Check only fresh bindings, after the original-ID fence.
                    // An inconsistent address would otherwise become a valid
                    // immutable movement that no Session could replay.
                    if directory.conversation_in(tx, conversation)?.as_deref()
                        != Some(source.conversation_id.as_str())
                    {
                        return Err(durable::Error::Forbidden(
                            "unbound replacement conversation",
                        ));
                    }
                    tx.guard_accept_commit(&handle, move || current())?;
                    issued
                        .set(Issued {
                            writer,
                            handle: Arc::new(handle),
                        })
                        .map_err(|_| durable::Error::Invalid("reused reservation"))?;
                    Ok(None)
                }
                durable::Accept::Replay(existing) => Ok(Some(existing)),
            }
        })
    }

    pub(super) fn reserve_original(
        &self,
        record: &AcceptRecord,
        reservation: &Reservation,
    ) -> Result<Accept, DurableError> {
        let handle = if let Some(issued) = reservation.issued.get() {
            // The previous transaction might have committed. A refused
            // read says nothing about the write and must preserve custody.
            if !issued.writer.ptr_eq(&Arc::downgrade(&self.durable)) {
                return Err(DurableError::NotOpen);
            }
            let row = self
                .read_operation(&record.key)
                .map_err(|_| DurableError::Unknown)?
                .ok_or(DurableError::Refused)?;
            let handle = &issued.handle;
            if row.owner != owner_key(&record.key)
                || row.operation_id != record.key.operation.as_bytes()
                || Some(row.command) != command_of(record.command_type)
                || row.digest != digest_bytes(&record.digest)
                || row.source.as_deref() != Some(&source_of(record))
                || row.journal != Some(record.conversation_k)
            {
                return Ok(Accept::Conflict);
            }
            if row.op != handle.op()
                || row.owner_epoch != self.durable.owner_epoch()
                || row.revision != handle.revision()
                || row.accepted_revision != handle.revision()
                || row.accepted_at != handle.accepted_at()
                || row.state != durable::OperationState::Accepted
                || row.code.is_some()
                || row.outcome.is_some()
                || row.terminal_reserve != Some(record.terminal_reserve)
                || row.expires_at != record.expires_at
                || self.lock().contains_key(&record.key)
            {
                return self.replay_reservation(record, &row);
            }
            handle.clone()
        } else {
            match self.issue_reservation(record, reservation) {
                Ok(None) => reservation
                    .issued
                    .get()
                    .ok_or(DurableError::Unknown)?
                    .handle
                    .clone(),
                Ok(Some(row)) => return self.replay_reservation(record, &row),
                // The worker reports denial or a sibling rollback only
                // after proving that no job in the group committed.
                Err(durable::Error::Forbidden(_) | durable::Error::Busy) => {
                    return Err(DurableError::Refused)
                }
                Err(_) if reservation.issued.get().is_some() => return Err(DurableError::Unknown),
                Err(durable::Error::Conflict(_)) => return Ok(Accept::Conflict),
                Err(durable::Error::Capacity) => return Ok(Accept::Capacity),
                Err(other) => return Err(error(other)),
            }
        };
        let op = handle.op();
        let accepted = AcceptedRef {
            key: record.key.clone(),
            record_id: self.record_id(op),
            created_at: handle.accepted_at() / 1000,
            accepted_revision: handle.revision(),
        };
        let mut open = self.lock();
        if open.contains_key(&record.key) {
            // An earlier caller already owns this exact attempt.
            return Err(DurableError::Unknown);
        }
        open.insert(
            record.key.clone(),
            Open {
                attempt: Arc::new(Mutex::new(Attempt::new(handle))),
                op,
                accepted_revision: accepted.accepted_revision,
                conversation: record.conversation.clone(),
            },
        );
        Ok(Accept::New(accepted))
    }

    fn replay_reservation(
        &self,
        record: &AcceptRecord,
        row: &durable::OperationRecord,
    ) -> Result<Accept, DurableError> {
        record_of(
            row,
            &record.key,
            &self.record_id(row.op),
            self.durable.ids(),
        )
        .map(Accept::Replay)
        .map_err(error)
    }
}
