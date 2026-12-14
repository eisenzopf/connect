//! A single owner keeps this job until its commit reply, including while
//! the original request disconnects or a cancellation wins select!.
//! Dropping a borrow of wait cannot drop the reply receiver.
use super::{durable, Admission, Arc, JournalWriter, Open, Reservation};
use std::{future::Future, pin::Pin};

type Work<T> = Pin<Box<dyn Future<Output = durable::Result<durable::Done<T>>> + Send>>;

#[must_use]
pub(crate) struct Pending<T>(Option<Work<T>>);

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
    /// The handle selects its worker. No caller can substitute a different
    /// installation with the same numeric key, revision and epoch.
    pub(crate) fn completion(
        &self,
        journal: Arc<dyn JournalWriter>,
        outcome: durable::Outcome<'static>,
    ) -> Pending<durable::OperationRecord> {
        let open = self.clone();
        Pending(Some(Box::pin(async move {
            let writer = open.writer.upgrade().ok_or(durable::Error::Closed)?;
            open.finish(&writer, journal, outcome).await
        })))
    }
}
