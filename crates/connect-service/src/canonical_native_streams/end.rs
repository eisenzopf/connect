//! End hands the current grant to the existing offer custodian. Only that
//! custodian may end Core, confirm adapter absence and retire the R1 ticket.
use super::{
    control::{Armed, Start},
    *,
};
use crate::{canonical_media::PhysicalRetirement, canonical_native::Reply};
use connect_session_runtime::connection::{ConnectionFact, OfferOutcome};
use std::{
    future::Future,
    sync::{Mutex, MutexGuard},
};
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
    /// The signed command's own deadline.
    fn deadline(&self) -> Instant;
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
    fn deadline(&self) -> Instant {
        self.pending
            .as_ref()
            .map_or_else(Instant::now, |pending| pending.deadline)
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

/// The waiting caller. It never outwaits its command: at the deadline it gets
/// an uncertain answer, and the custodian keeps the original and settles it.
pub(super) struct Answer(Option<oneshot::Sender<Result<Reply>>>);
impl Answer {
    pub(super) fn new(sender: oneshot::Sender<Result<Reply>>) -> Self {
        Self(Some(sender))
    }
    pub(super) fn send(&mut self, reply: Result<Reply>) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(reply);
        }
    }
    async fn no_later_than<T>(&mut self, deadline: Instant, work: impl Future<Output = T>) -> T {
        tokio::pin!(work);
        tokio::select! {
            biased;
            done = &mut work => return done,
            _ = tokio::time::sleep_until(deadline) => {}
        }
        self.send(Err(Error::new(
            "reconciliation-required",
            "The end was requested but is not yet recorded; read the original operation",
        )));
        work.await
    }
}

impl Runtime {
    pub(super) async fn session_end(
        &self,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: &str,
        reply: &mut Answer,
    ) -> Result<Reply> {
        let armed = match self.start_control(&a, &physical, credential).await? {
            Start::Reply(result) => return Ok(result),
            Start::Dispatch(armed) => armed,
        };
        let origin = armed.prepared.origin();
        let id = ConnectionId::from_string(origin.runtime_connection_id());
        let notice = match self.media.entry(&id) {
            Ok(entry) if Arc::ptr_eq(origin, &entry.origin) => entry.physical_retirement.clone(),
            _ => return armed.fail(self, OfferOutcome::Refused).await,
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_unrecorded_end_answers_at_its_deadline_and_keeps_waiting_for_the_original() {
        let (tx, mut rx) = oneshot::channel();
        let (settle, settled) = oneshot::channel();
        let mut answer = Answer::new(tx);
        let start = Instant::now();
        let work = answer.no_later_than(start + Duration::from_secs(30), settled);
        tokio::pin!(work);
        tokio::select! {
            biased;
            _ = &mut work => panic!("the original settled by itself"),
            reply = &mut rx => {
                let error = reply.unwrap().err().unwrap();
                assert_eq!(error.code, "reconciliation-required");
                assert_eq!(start.elapsed(), Duration::from_secs(30));
            }
        }
        settle.send(7).unwrap();
        assert_eq!(work.await.unwrap(), 7, "the original was abandoned");
    }

    #[tokio::test(start_paused = true)]
    async fn a_settled_end_answers_with_its_own_result_even_at_the_deadline() {
        let (tx, mut rx) = oneshot::channel();
        let mut answer = Answer::new(tx);
        let done = answer
            .no_later_than(Instant::now(), std::future::ready(7))
            .await;
        assert_eq!(done, 7);
        assert!(rx.try_recv().is_err(), "answered before the real result");
        answer.send(Err(Error::forbidden()));
        assert_eq!(rx.await.unwrap().err().unwrap().code, "forbidden");
    }
}
