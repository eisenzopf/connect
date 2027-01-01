//! The one reply of a signed command. The worker of the command outlives it:
//! a result that cannot be saved at once is reported as still committing, and
//! the same worker saves it later. Only the first reply is sent.
use crate::canonical_native::Reply;
use connect_protocol::{Error, Result};
use std::{
    future::Future,
    sync::{Arc, Mutex, PoisonError},
};
use tokio::{sync::oneshot, time::Instant};

#[derive(Clone)]
pub(crate) struct Answer(Arc<Mutex<Option<oneshot::Sender<Result<Reply>>>>>);

impl Answer {
    pub(super) fn new(sender: oneshot::Sender<Result<Reply>>) -> Self {
        Self(Arc::new(Mutex::new(Some(sender))))
    }

    pub(crate) fn send(&self, reply: Result<Reply>) {
        let sender = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(sender) = sender {
            let _ = sender.send(reply);
        }
    }

    /// The caller never outwaits its command. At the deadline it gets an
    /// uncertain answer, and the custodian keeps the original and settles it.
    pub(super) async fn no_later_than<T>(
        &self,
        deadline: Instant,
        work: impl Future<Output = T>,
    ) -> T {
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn an_unrecorded_end_answers_at_its_deadline_and_keeps_waiting_for_the_original() {
        let (tx, mut rx) = oneshot::channel();
        let (settle, settled) = oneshot::channel();
        let answer = Answer::new(tx);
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
        let answer = Answer::new(tx);
        let done = answer
            .no_later_than(Instant::now(), std::future::ready(7))
            .await;
        assert_eq!(done, 7);
        assert!(rx.try_recv().is_err(), "answered before the real result");
        answer.send(Err(Error::forbidden()));
        assert_eq!(rx.await.unwrap().err().unwrap().code, "forbidden");
    }
}
