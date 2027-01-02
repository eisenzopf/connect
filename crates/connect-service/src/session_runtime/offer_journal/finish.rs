//! Settle the attempt, receipt and owner event in one transaction. The
//! exact requested outcome stays with the attempt across a failed commit.
use super::{durable, terminal, Arc, JournalWriter, Open};
use connect_session_runtime::connection::OfferOutcome;

#[derive(Clone, PartialEq, Eq)]
pub(super) enum Answer {
    Ready(Arc<[u8]>),
    Control(super::control::Witness),
    CodecRefused(super::control::CodecRefusal),
    GatesRefused(super::control::GateRefusal),
    Cancelled,
    Failed(durable::FailureCode),
    Unknown,
}

impl Answer {
    pub(super) fn ended(outcome: OfferOutcome) -> connect_protocol::Result<Self> {
        use durable::FailureCode as C;
        Ok(match outcome {
            OfferOutcome::Cancelled | OfferOutcome::Ended => Self::Cancelled,
            OfferOutcome::Refused => Self::Failed(C::Refused),
            OfferOutcome::Failed => Self::Failed(C::ProviderFailed),
            OfferOutcome::Expired => Self::Failed(C::Expired),
            OfferOutcome::Unknown => Self::Unknown,
            OfferOutcome::Completed => return Err(connect_protocol::Error::forbidden()),
        })
    }

    fn write(
        &self,
        tx: &mut durable::Tx<'_>,
        open: &Open,
    ) -> durable::Result<durable::OperationRecord> {
        use durable::{Outcome, Settlement};
        let (handle, effect) = open.settlement(tx)?;
        let row = match self {
            Self::Ready(bytes)
                if effect.is_some()
                    && open.attempt.acknowledged()
                    && open.request.ready.is_some() =>
            {
                tx.finish_kept(handle, Outcome::Succeeded(Some(bytes)))?
            }
            Self::Control(witness) if effect.is_some() => {
                tx.finish_kept(handle, Outcome::Succeeded(Some(witness.bytes())))?
            }
            Self::Cancelled => tx.finish_kept(handle, Outcome::Cancelled(None))?,
            Self::CodecRefused(_) if effect.is_some() => tx.finish_kept(
                handle,
                Outcome::Failed {
                    code: durable::FailureCode::Refused,
                    payload: None,
                },
            )?,
            Self::GatesRefused(refusal) if effect.is_some() => tx.finish_kept(
                handle,
                Outcome::Failed {
                    code: refusal.code(),
                    payload: None,
                },
            )?,
            Self::Failed(code) => tx.finish_kept(
                handle,
                Outcome::Failed {
                    code: *code,
                    payload: None,
                },
            )?,
            Self::Unknown if effect.is_some() => tx.close_operation(
                handle.op(),
                durable::OperationState::Committing,
                handle.revision(),
                durable::Close::Unknown,
            )?,
            _ => return Err(durable::Error::Conflict("missing issued offer attempt")),
        };
        if let Some(effect) = effect {
            match self {
                Self::Ready(_) | Self::Control(_) => {
                    tx.settle_effect(effect, Settlement::Confirmed, None)?;
                    if matches!(self, Self::Control(_))
                        && row.command != durable::Command::ConnectionEnd
                    {
                        let proof = tx.control_publication(handle, &row)?;
                        *open
                            .attempt
                            .control
                            .lock()
                            .map_err(|_| durable::Error::Storage)? = Some(proof);
                    }
                }
                Self::Failed(_)
                | Self::CodecRefused(_)
                | Self::GatesRefused(_)
                | Self::Cancelled => {
                    tx.settle_effect(effect, Settlement::Failed, None)?;
                }
                Self::Unknown => {
                    tx.lose_effect_outcome(effect)?;
                }
            }
        }
        Ok(row)
    }

    fn matches(&self, row: &durable::OperationRecord) -> bool {
        use durable::OperationState as S;
        let (state, code, payload) = match self {
            Self::Ready(bytes) => (S::Succeeded, None, Some(bytes.as_ref())),
            Self::Control(witness) => (S::Succeeded, None, Some(witness.bytes())),
            Self::Cancelled => (S::Cancelled, None, None),
            Self::CodecRefused(_) => (S::Failed, Some(durable::FailureCode::Refused), None),
            Self::GatesRefused(refusal) => (S::Failed, Some(refusal.code()), None),
            Self::Failed(code) => (S::Failed, Some(*code), None),
            Self::Unknown => (S::Unknown, None, None),
        };
        row.state == state && row.code == code && row.outcome.as_deref() == payload
    }
}

impl Open {
    pub(crate) fn op(&self) -> durable::OpKey {
        self.handle.op()
    }

    /// Read only on uncertain acknowledgment. The atomic transaction makes
    /// the exact terminal row sufficient evidence for its effect and event.
    async fn confirm(
        &self,
        writer: &durable::Durable,
        answer: &Answer,
        error: durable::Error,
    ) -> durable::Result<durable::Done<durable::OperationRecord>> {
        let op = self.op();
        let observed = writer.read(move |read| read.operation_by_key(op)).await?;
        let Some(row) = observed.value else {
            return Err(error);
        };
        if !self.owns(&row)
            || row.owner_epoch != writer.owner_epoch()
            || !answer.matches(&row)
            || row.revision
                != self
                    .attempt
                    .written_revision
                    .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(error);
        }
        Ok(durable::Done {
            value: row,
            group: observed.group,
            cost: observed.cost,
        })
    }

    pub(super) async fn finish(
        &self,
        writer: &Arc<durable::Durable>,
        journal: Arc<dyn JournalWriter>,
        answer: Answer,
    ) -> durable::Result<durable::Done<durable::OperationRecord>> {
        if !self.writer.ptr_eq(&Arc::downgrade(writer)) {
            return Err(durable::Error::Conflict("foreign offer writer"));
        }
        if self.committed.get().is_some() {
            return Err(durable::Error::Conflict("offer terminal already selected"));
        }
        // Validate before selecting the immutable retry answer or asking the
        // writer for a unit. A rejected observation cannot become a receipt.
        self.select_answer(&answer)?;
        let guard = journal.unit().map_err(|_| durable::Error::Storage)?;
        let id = writer.ids().encode(self.op());
        let ids = writer.ids().clone();
        let open = self.clone();
        let selected = answer.clone();
        let result = writer
            .write_retained(move |tx| {
                let record = selected.write(tx, &open)?;
                let event = terminal(&record, &id, &open.request.identity)?;
                let mut entries = Vec::with_capacity(1 + open.request.subjects.len());
                entries.push(event);
                if *open.attempt.registered.get_or_init(|| false) {
                    let audience = open
                        .request
                        .audience
                        .as_ref()
                        .ok_or(durable::Error::Invalid("no registered offer audience"))?;
                    // Unknown has no public event. Persist the registration
                    // on the outcome so only an actual lifetime can retire.
                    let scope = open
                        .request
                        .ready
                        .as_ref()
                        .ok_or(durable::Error::Invalid("missing registered origin"))?;
                    tx.record_device_registration(&record, scope.generation())?;
                    entries.extend(
                        audience
                            .connection_events(&ids, &record, None)
                            .map_err(|_| durable::Error::Invalid("offer delivery"))?,
                    );
                } else if open.request.audience.is_some() && matches!(selected, Answer::Ready(_)) {
                    return Err(durable::Error::Forbidden("offer has no public reservation"));
                }
                journal.append_in(tx, &entries)?;
                open.attempt
                    .written_revision
                    .store(record.revision, std::sync::atomic::Ordering::Release);
                Ok((record, guard))
            })
            .await;
        #[cfg(feature = "test-support")]
        {
            let hold = result
                .as_ref()
                .ok()
                .and_then(|done| self.catalog_ack_for_test(&done.value.0, writer));
            if let Some(probe) = hold {
                probe.wait().await;
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        let result = if result.is_ok()
            && self
                .attempt
                .lose_finish
                .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            Err(durable::Error::Storage)
        } else {
            result
        };
        let done = match result {
            Ok(done) => durable::Done {
                value: done.value.0,
                cost: done.cost,
                group: done.group,
            },
            Err(
                error @ (durable::Error::Storage
                | durable::Error::Contended
                | durable::Error::Conflict(_)),
            ) => self.confirm(writer, &answer, error).await?,
            Err(error) => return Err(error),
        };
        self.committed
            .set(done.value.clone())
            .map_err(|_| durable::Error::Conflict("offer already committed"))?;
        // A registration refusal has no live owner. Here and only here the
        // committed refusal itself is already the authoritative status.
        if !self.attempt.has_status_owner() {
            use connect_protocol::transitions::OperationState;
            let state = match answer {
                Answer::Failed(_) | Answer::CodecRefused(_) | Answer::GatesRefused(_) => {
                    Some(OperationState::Failed)
                }
                Answer::Cancelled => Some(OperationState::Cancelled),
                _ => None,
            };
            if let Some(state) = state {
                self.journal.announce(
                    &self.request.identity,
                    &self.request.operation,
                    &writer.ids().encode(done.value.op),
                    state,
                    done.value.revision,
                );
            }
        }
        Ok(done)
    }
}
