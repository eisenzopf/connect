//! A single owner keeps this job until its commit reply, including while
//! the original request disconnects or a cancellation wins select!.
//! Dropping a borrow of wait cannot drop the reply receiver.
use super::{durable, Admission, Arc, JournalWriter, Open, Reservation};
use std::{future::Future, pin::Pin};

type Work<T> = Pin<Box<dyn Future<Output = durable::Result<durable::Done<T>>> + Send>>;

#[must_use]
pub(crate) struct Pending<T>(pub(super) Option<Work<T>>);

impl<T> Pending<T> {
    pub(crate) async fn wait(&mut self) -> durable::Result<durable::Done<T>> {
        let job = self
            .0
            .as_mut()
            .ok_or(durable::Error::Conflict("offer receipt already consumed"))?;
        let result = job.await;
        self.0 = None;
        result
    }
}

impl Admission {
    pub(crate) fn acceptance(
        self,
        writer: &Arc<durable::Durable>,
        journal: Arc<dyn JournalWriter>,
    ) -> Pending<Reservation> {
        let db = writer.clone();
        Pending(Some(Box::pin(
            async move { self.reserve(&db, journal).await },
        )))
    }
}

impl Open {
    /// The original's own deadline, in Unix milliseconds.
    pub(crate) fn expires_at_ms(&self) -> i64 {
        self.request.until
    }

    /// Only a successful receipt permits one external negotiation.
    pub(crate) fn begin(&self) -> Pending<()> {
        let open = self.clone();
        Pending(Some(Box::pin(async move { open.issue().await })))
    }

    pub(crate) fn ready(
        &self,
        journal: Arc<dyn JournalWriter>,
        ready: &connect_store::NativeReadyObservation,
        bindings: &[connect_protocol::native_streams::CodecBinding],
    ) -> connect_protocol::Result<Pending<durable::OperationRecord>> {
        let details = self.observed(ready, bindings)?;
        Ok(self.completion(journal, super::finish::Answer::Ready(details.into())))
    }

    pub(crate) fn settle(
        &self,
        journal: Arc<dyn JournalWriter>,
        outcome: connect_session_runtime::connection::OfferOutcome,
    ) -> connect_protocol::Result<Pending<durable::OperationRecord>> {
        let answer = super::finish::Answer::ended(outcome)?;
        if answer == super::finish::Answer::Unknown && !self.attempt.acknowledged() {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(self.completion(journal, answer))
    }

    /// A failed append never permits a caller to replace a selected Ready
    /// with a later cancellation, or to issue the external attempt again.
    pub(crate) fn retry_selected(
        &self,
        journal: Arc<dyn JournalWriter>,
    ) -> connect_protocol::Result<Pending<durable::OperationRecord>> {
        if self.committed.get().is_some() {
            return Err(connect_protocol::Error::forbidden());
        }
        let answer = self
            .attempt
            .answer
            .get()
            .ok_or_else(connect_protocol::Error::forbidden)?;
        Ok(self.completion(journal, answer.clone()))
    }

    /// The handle selects its worker. No caller can substitute a different
    /// installation with the same numeric key, revision and epoch.
    pub(super) fn completion(
        &self,
        journal: Arc<dyn JournalWriter>,
        answer: super::finish::Answer,
    ) -> Pending<durable::OperationRecord> {
        let open = self.clone();
        Pending(Some(Box::pin(async move {
            let writer = open.writer.upgrade().ok_or(durable::Error::Closed)?;
            open.finish(&writer, journal, answer).await
        })))
    }
}
