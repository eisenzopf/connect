//! End hands the current grant to the existing offer custodian. Only that
//! custodian may end Core, confirm adapter absence and retire the R1 ticket.
use super::{
    control::{Armed, Start},
    *,
};
use crate::{canonical_media::PhysicalRetirement, canonical_native::Reply};
use connect_session_runtime::connection::{ConnectionFact, OfferOutcome};
use std::sync::{Mutex, MutexGuard};
use tokio::sync::oneshot;

enum Observation {
    NotDispatched,
    Uncertain,
    Released(ConnectionFact, Option<oneshot::Receiver<()>>),
}

type Return = (Armed, Observation);
struct Pending {
    deadline: Instant,
    armed: Armed,
    authority: Arc<AuthorizedEnvelope>,
    sender: oneshot::Sender<Return>,
}

/// Media entries hold a wakeable handoff, not the native task's concrete
/// future and admission graph. Keep that graph out of the Send/Sync proof
/// for every installed physical connection.
pub(crate) trait Claim: Send {
    fn reference(
        &self,
        expected: &Arc<connect_store::NativeMediaOrigin>,
    ) -> Result<connect_store::ControlOrigin>;
    fn begin(&mut self, runtime: &Runtime, physical: &Physical) -> Result<()>;
    fn released(self: Box<Self>, fact: ConnectionFact);
    /// The signed command, while it still waits for this end's record.
    fn waiting(&self) -> Waiting;
}

/// A signed end that waits until the release of its connection is saved.
pub(crate) struct Waiting {
    /// The signed command's own deadline.
    pub(crate) deadline: Instant,
    /// Tells the caller that the release happened and its save is owed.
    pub(crate) unsaved: Box<dyn FnOnce() + Send>,
}

struct Handoff {
    pending: Option<Pending>,
    sent: bool,
    appearance: Option<crate::session_runtime::membership_journal::delivery::EndClaim>,
}

impl Drop for Handoff {
    fn drop(&mut self) {
        if let Some(request) = self.pending.take() {
            let observed = if self.sent {
                Observation::Uncertain
            } else {
                Observation::NotDispatched
            };
            let _ = request.sender.send((request.armed, observed));
        }
    }
}

impl Claim for Handoff {
    fn reference(
        &self,
        expected: &Arc<connect_store::NativeMediaOrigin>,
    ) -> Result<connect_store::ControlOrigin> {
        let prepared = &self
            .pending
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .armed
            .prepared;
        if !Arc::ptr_eq(prepared.origin(), expected) {
            return Err(Error::forbidden());
        }
        prepared.reference()
    }

    fn begin(&mut self, runtime: &Runtime, physical: &Physical) -> Result<()> {
        if self.sent {
            return Err(Error::forbidden());
        }
        let pending = self.pending.as_mut().ok_or_else(Error::forbidden)?;
        pending.armed.check(runtime, &pending.authority, physical)?;
        pending.armed.committing(
            runtime,
            connect_session_runtime::connection::ControlEffect::FenceAndJoin,
        )?;
        self.appearance = runtime
            .session_owner
            .get()
            .and_then(|s| s.membership.get())
            .and_then(|w| w.delivery.begin_end(pending.armed.prepared.origin()));
        self.sent = true;
        Ok(())
    }
    fn waiting(&self) -> Waiting {
        match &self.pending {
            Some(pending) => Waiting {
                deadline: pending.deadline,
                unsaved: pending.armed.owed_answer(),
            },
            None => Waiting {
                deadline: Instant::now(),
                unsaved: Box::new(|| {}),
            },
        }
    }
    fn released(mut self: Box<Self>, fact: ConnectionFact) {
        if self.sent {
            if let Some(pending) = self.pending.take() {
                let appearance = self.appearance.take().and_then(|claim| {
                    pending
                        .armed
                        .open
                        .verify_end(&pending.armed.prepared, &fact)
                        .ok()?;
                    claim.confirmed()
                });
                let _ = pending
                    .sender
                    .send((pending.armed, Observation::Released(fact, appearance)));
            }
        }
    }
}

#[derive(Default)]
struct Inbox {
    closed: bool,
    request: Option<Box<dyn Claim>>,
}

/// The resident footprint is just a flag, a lock and an empty slot.
/// There is no watcher task, idle deadline or queue per Connection.
#[derive(Default)]
pub(crate) struct Mailbox(Mutex<Inbox>);
impl Mailbox {
    fn lock(&self) -> MutexGuard<'_, Inbox> {
        self.0.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub(crate) fn pending(&self) -> bool {
        self.lock().request.is_some()
    }

    pub(crate) fn take(&self) -> Option<Box<dyn Claim>> {
        self.lock().request.take()
    }

    fn submit(&self, request: Pending) -> bool {
        let claim = Box::new(Handoff {
            pending: Some(request),
            sent: false,
            appearance: None,
        });
        let mut inbox = self.lock();
        if inbox.closed || inbox.request.is_some() {
            return false;
        }
        inbox.request = Some(claim);
        true
    }

    pub(crate) fn close(&self) {
        let mut inbox = self.lock();
        inbox.closed = true;
        let unwritten = inbox.request.take();
        drop(inbox);
        drop(unwritten);
    }
}

pub(crate) struct Custody(pub(crate) Arc<PhysicalRetirement>);
impl Drop for Custody {
    fn drop(&mut self) {
        self.0.end.close();
    }
}

impl Runtime {
    pub(super) async fn session_end(
        &self,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: &str,
        reply: &Answer,
    ) -> Result<Reply> {
        // An end names only its own connection, which the admission has
        // already established.
        let armed = match self
            .start_control(&a, &physical, credential, reply, |_| Ok(()))
            .await?
        {
            Start::Reply(result) => return Ok(result),
            Start::Settle(settling) => {
                drop(a);
                return settling.finish(self).await;
            }
            Start::Refused(armed, _) => {
                let refusal = armed.refused();
                drop(a);
                return armed.fail(self, refusal).await;
            }
            Start::Dispatch(armed) => armed,
        };
        let origin = armed.prepared.origin();
        let id = ConnectionId::from_string(origin.runtime_connection_id());
        let notice = match self.media.entry(&id) {
            Ok(entry) if Arc::ptr_eq(origin, &entry.origin) => entry.physical_retirement.clone(),
            _ => {
                drop(a);
                return armed.fail(self, OfferOutcome::Refused).await;
            }
        };
        let deadline = armed.deadline();
        let (sender, receive) = oneshot::channel();
        if notice.end.submit(Pending {
            deadline,
            armed,
            authority: a,
            sender,
        }) {
            notice.changed.notify_waiters();
        }
        let (armed, answer) = reply
            .no_later_than(deadline, receive)
            .await
            .map_err(|_| Error::storage())?;
        match answer {
            Observation::Released(fact, appearance) => {
                // The custodian must be free to detach. Only the command
                // waits here. A successful final End must not outlive an
                // unrecorded departure in the event of a process restart.
                if let Some(done) = appearance {
                    let recorded = tokio::select! {
                        biased;
                        result = done => result.is_ok(),
                        _ = self.stop.cancelled() => false,
                        _ = tokio::time::sleep_until(armed.deadline()) => false,
                    };
                    if !recorded {
                        return armed.fail(self, OfferOutcome::Unknown).await;
                    }
                }
                let receipt = armed
                    .open
                    .ended(self.media.store.clone(), &armed.prepared, &fact);
                match receipt {
                    Ok(receipt) => armed.finish(self, receipt).await,
                    Err(_) => armed.fail(self, OfferOutcome::Unknown).await,
                }
            }
            Observation::Uncertain => armed.fail(self, OfferOutcome::Unknown).await,
            Observation::NotDispatched => {
                let reason = armed.refused();
                armed.fail(self, reason).await
            }
        }
    }
}
