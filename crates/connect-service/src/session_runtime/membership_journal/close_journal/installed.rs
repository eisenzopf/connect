//! Mounted command and observation bridge. A durable history can restore
//! the original receipt, never the caller's permission to read it.
use super::*;
use crate::{Service, StoreInvocationAuthority};
use connect_protocol::{Error, Operation, Outcome as PublicOutcome, Result as ApiResult};
use connect_session_runtime::membership::close::{Action as Next, Observation};
use connect_store::RuntimeConversationClose as Status;

pub(in crate::session_runtime::membership_journal) struct Record {
    pub scope: Scope,
    pub expected_revision: Option<u64>,
    pub status: Status,
    // Recovery can finish a proven join under a fresh authorization.
    // A missing end can never be retried on the strength of an admission.
    pub finalize: Option<Resume>,
}

#[cfg(test)]
impl Record {
    /// The child this parked close still has to join, and whether its end
    /// was already issued.
    pub(in crate::session_runtime::membership_journal) fn parked_child_for_test(
        &self,
    ) -> Option<(Ticket, Child, Request, bool)> {
        match &self.finalize {
            Some(Resume::Child(work)) => Some((work.next_for_test(), true)),
            Some(Resume::Unissued(work)) => Some((work.next_for_test(), false)),
            _ => None,
        }
        .map(|((ticket, child, request), issued)| (ticket, child, request, issued))
    }

    /// Claim that the next unissued child was already issued in its live
    /// slot. No live path can produce this continuation.
    pub(in crate::session_runtime::membership_journal) fn claim_issued_for_test(&mut self) {
        let Some(Resume::Unissued(mut work)) = self.finalize.take() else {
            panic!("the close is parked on an unissued child");
        };
        work.claim_issued_for_test();
        self.finalize = Some(Resume::Child(work));
    }
}

pub(in crate::session_runtime::membership_journal) enum Resume {
    Joined(Ticket, Fact, Arc<Mutex<Conversation>>),
    Child(Box<driver::Children>),
    // Live continuation only. An admission alone cannot recreate this.
    Unissued(Box<driver::Children>),
    Reconcile(Box<driver::Recovered>),
}

pub(super) fn closed(
    options: &CloseOptions,
    cid: &str,
    revision: u64,
    sequence: i64,
    at: i64,
) -> Status {
    Status::Closed {
        revision,
        sequence,
        event: connect_protocol::events::ConversationClosed {
            conversation_id: cid.into(),
            reason_code: options.reason_code.unwrap_or(0),
            reason: options
                .reason
                .clone()
                .unwrap_or_else(|| "explicit closure".into()),
            closed_at: at / 1000,
        },
    }
}

impl host::Host {
    pub(crate) fn closure(&self, cid: &str) -> ApiResult<Option<Status>> {
        Ok(self
            .closes
            .read()
            .map_err(|_| Error::storage())?
            .get(cid)
            .map(|v| v.status.clone()))
    }

    pub(super) fn publish_close(
        &self,
        scope: &Scope,
        revision: u64,
        sequence: i64,
        options: &CloseOptions,
        at: i64,
    ) -> Result<(), Refusal> {
        let cid = scope.conversation.as_str();
        let mut records = self.closes.write().map_err(|_| Refusal::Unavailable)?;
        let record = records
            .get_mut(cid)
            .filter(|v| &v.scope == scope)
            .ok_or(Refusal::WrongScope)?;
        record.status = closed(options, cid, revision, sequence, at);
        record.finalize = None;
        drop(records);
        drop(self.publication());
        Ok(())
    }

    pub(super) fn replay_close(&self, scope: &Scope) -> Result<Option<Next>, Refusal> {
        let records = self.closes.read().map_err(|_| Refusal::Unavailable)?;
        let Some(record) = records.get(scope.conversation.as_str()) else {
            return Ok(None);
        };
        if &record.scope != scope {
            return Err(Refusal::Conflict);
        }
        Ok(Some(match record.status {
            Status::Closing => Next::Pending,
            Status::Closed {
                sequence, revision, ..
            } => Next::Closed { sequence, revision },
        }))
    }
}

impl Writer {
    /// Retain the exact final evidence after a definite non-commit. Unknown
    /// commits stay fenced until the ordered fold resolves them.
    pub(super) async fn append_joined_close(
        &self,
        ticket: &Ticket,
        owner: &Arc<Mutex<Conversation>>,
        fact: Fact,
        guard: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<i64, Refusal> {
        let original = ticket.plan().scope.original.id.as_str();
        match self.append_close(fact.clone(), original, guard).await {
            Ok(seq) => Ok(seq),
            Err(e @ (Storage::Busy | Storage::Forbidden(_))) => {
                let scope = &ticket.plan().scope;
                let mut records = self.host.closes.write().map_err(|_| Refusal::Unavailable)?;
                let record = records
                    .get_mut(scope.conversation.as_str())
                    .filter(|r| {
                        &r.scope == scope
                            && matches!(r.status, Status::Closing)
                            && r.finalize.is_none()
                    })
                    .ok_or(Refusal::WrongScope)?;
                record.finalize = Some(Resume::Joined(ticket.clone(), fact, owner.clone()));
                Err(if matches!(e, Storage::Forbidden(_)) {
                    Refusal::Forbidden
                } else {
                    Refusal::Unavailable
                })
            }
            Err(_) => Err(Refusal::Unavailable),
        }
    }

    pub(super) async fn finish_recovered(
        &self,
        command: &Command,
        guard: Arc<dyn Fn() -> bool + Send + Sync>,
        freshly_admitted: bool,
    ) -> Result<Next, Refusal> {
        let Some(resume) = self
            .host
            .closes
            .write()
            .map_err(|_| Refusal::Unavailable)?
            .get_mut(command.directory.conversation.as_str())
            .and_then(|r| {
                if matches!(&r.finalize, Some(Resume::Reconcile(_))) && !freshly_admitted {
                    return None;
                }
                if let Some(Resume::Unissued(work)) = &r.finalize {
                    // Only a new Store-authorized call for the original scope
                    // may advance an unissued child. A stale retry cannot
                    // consume the continuation.
                    if !freshly_admitted || !work.same_cut(&command.directory) {
                        return None;
                    }
                }
                r.finalize.take()
            })
        else {
            return Ok(Next::Pending);
        };
        let (ticket, fact, owner) = match resume {
            Resume::Joined(ticket, fact, owner) => (ticket, fact, owner),
            Resume::Child(work) | Resume::Unissued(work) => {
                return self.finish_children(command, guard, *work).await
            }
            Resume::Reconcile(cut) => match match self.close_cut(command, None).await {
                Ok((receipts, _)) => cut.bind(self, command, &guard, receipts),
                Err(error) => Err(error),
            } {
                Ok(work) => return self.finish_children(command, guard, work).await,
                Err(error) => {
                    let mut records = self.host.closes.write().map_err(|_| Refusal::Unavailable)?;
                    let record = records
                        .get_mut(command.directory.conversation.as_str())
                        .filter(|r| {
                            r.scope == cut.plan.scope
                                && matches!(r.status, Status::Closing)
                                && r.finalize.is_none()
                        })
                        .ok_or(Refusal::WrongScope)?;
                    record.finalize = Some(Resume::Reconcile(cut));
                    return Err(error);
                }
            },
        };
        let at = fact.occurred_ms;
        let seq = self
            .append_joined_close(&ticket, &owner, fact, guard)
            .await?;
        let result = owner
            .lock()
            .map_err(|_| Refusal::Unavailable)?
            .observe_close(&ticket, Observation::Committed(seq))?;
        let Next::Closed { revision, sequence } = result else {
            return Err(Refusal::WrongState);
        };
        self.host.publish_close(
            &ticket.plan().scope,
            revision,
            sequence,
            &command.options,
            at,
        )?;
        Ok(result)
    }
}

impl Service {
    pub(crate) async fn runtime_close_conversation(
        &self,
        credential: String,
        operation: Operation,
        authority: Option<StoreInvocationAuthority>,
        expires: Option<i64>,
    ) -> ApiResult<PublicOutcome> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        runtime.activate_memberships().await?;
        let writer = runtime.membership_writer()?;
        let store = self.store.clone();
        let capacity =
            usize::try_from(store.limits().operation_receipts).map_err(|_| Error::storage())?;
        let deadline = tick(writer.clock).saturating_add(store.limits().request_timeout_ms);
        let (proof, mut view, cut, operation, retention) = tokio::task::spawn_blocking(move || {
            let held = authority
                .as_ref()
                .map(|a| a.peer_guard().ok_or_else(Error::forbidden))
                .transpose()?;
            let (proof, view, cut) =
                store.admit_conversation_close(&credential, &operation, held)?;
            Ok::<_, Error>((
                proof,
                view,
                cut,
                operation,
                store.runtime_record_retention()?,
            ))
        })
        .await
        .map_err(|_| Error::storage())??;
        let Operation::Close {
            conversation_id,
            request_id,
            options,
        } = operation
        else {
            return Err(Error::forbidden());
        };
        let directory = writer.activate(runtime, proof.directory()).await?;
        let actor = host::actor(&proof)?;
        let epoch = proof.member.membership_epoch;
        let stop = runtime.stop.clone();
        let current: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(move || {
            !stop.is_cancelled()
                && expires.is_none_or(|at| chrono::Utc::now().timestamp() < at)
                && proof.current()
        });
        let command = Command {
            directory,
            actor,
            epoch,
            operation: request_id.clone(),
            options,
            deadline,
            capacity,
            retention,
            current: current.clone(),
        };
        let result = writer
            .close_mounted(command, Some(cut))
            .await
            .map_err(host::refused)?;
        if !current() {
            return Err(Error::forbidden());
        }
        let Next::Closed { sequence, revision } = result else {
            return Err(Error::new(
                "unavailable",
                "Conversation close awaits release evidence",
            ));
        };
        let Some(Status::Closed {
            sequence: published,
            revision: at,
            event,
        }) = writer.host.closure(&conversation_id)?
        else {
            return Err(Error::storage());
        };
        if sequence != published || revision != at {
            return Err(Error::storage());
        }
        view.closed = true;
        view.closed_at = Some(event.closed_at);
        view.reason = Some(event.reason);
        view.reason_code = Some(event.reason_code);
        view.revision = revision;
        view.receipt = Some(connect_protocol::transitions::MutationReceipt::committed(
            request_id,
            conversation_id,
        ));
        self.notify_changed();
        Ok(PublicOutcome::Conversation(view))
    }
}
