//! The job's private receipt carries the result. A wakeup only tells the
//! original worker to look. The writer publishes after the group commit,
//! never when a statement returns or a savepoint is released.
use super::{oneshot, write_to, Arc, Done, Durable, Error, Job, Result, Tx};
use std::sync::Mutex;

/// One queue position for an unsubmitted write. Keep the writer alive until
/// after the permit drops, including when the waiting task is cancelled.
pub struct WriteSlot {
    permit: tokio::sync::mpsc::OwnedPermit<Job>,
    writer: Arc<Durable>,
}

impl WriteSlot {
    pub fn belongs_to(&self, writer: &Arc<Durable>) -> bool {
        Arc::ptr_eq(&self.writer, writer)
    }
}

impl Durable {
    /// Wait for bounded queue capacity, even when only reads are draining.
    /// Keep the actual slot until submission so another producer cannot take
    /// the position between the wake and the owner's blocking handoff.
    pub async fn wait_for_queue_space(self: &Arc<Self>) -> Result<WriteSlot> {
        let permit = self
            .sender()?
            .clone()
            .reserve_owned()
            .await
            .map_err(|_| Error::Closed)?;
        Ok(WriteSlot {
            permit,
            writer: self.clone(),
        })
    }

    /// A released queue position belongs only to this writer, and is not
    /// evidence of either a prior commit or permission to repeat external IO.
    pub fn write_observed_in_slot<R, F>(
        self: &Arc<Self>,
        slot: Option<WriteSlot>,
        body: F,
        completed: impl FnOnce(Result<Done<R>>) + Send + 'static,
    ) -> Result<()>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let Some(slot) = slot else {
            return self.try_write_observed(body, completed);
        };
        if !slot.belongs_to(self) {
            return Err(Error::Closed);
        }
        slot.permit.send(Job::Write {
            run: write_to(body, completed),
            solo: false,
        });
        Ok(())
    }

    /// Queue an owner transaction without waiting for capacity. The completion
    /// belongs to the writer, even when the requesting future has been dropped.
    /// Success follows the outer commit. A rejection can follow a proven
    /// savepoint rollback before the group commits. An ambiguous commit or
    /// failed cleanup requires a verified reopen. Never wait on IO here.
    /// If admission fails the caller still owns the unsubmitted proposal.
    pub fn try_write_observed<R, F>(
        &self,
        body: F,
        completed: impl FnOnce(Result<Done<R>>) + Send + 'static,
    ) -> Result<()>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let sender = self.sender()?;
        let permit = sender.try_reserve().map_err(|e| match e {
            tokio::sync::mpsc::error::TrySendError::Full(_) => Error::Busy,
            tokio::sync::mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })?;
        permit.send(Job::Write {
            run: write_to(body, completed),
            solo: false,
        });
        Ok(())
    }

    /// For an owner retaining its in-flight future across a request's
    /// cancellation. Losing the wakeup cannot discard an accepted handle or
    /// cause another write. A rollback still returns its actual error.
    pub async fn write_retained<R, F>(&self, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.write_receipt(body, |wake| {
            let _ = wake.send(());
        })
        .await
    }

    async fn write_receipt<R, F>(
        &self,
        body: F,
        notify: impl FnOnce(oneshot::Sender<()>) + Send + 'static,
    ) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let receipt = Arc::new(Mutex::new(None));
        let issued = receipt.clone();
        let (wake, ready) = oneshot::channel();
        let run = write_to(body, move |answer| {
            *issued.lock().unwrap_or_else(|e| e.into_inner()) = Some(answer);
            notify(wake);
        });
        self.sender()?
            .send(Job::Write { run, solo: false })
            .await
            .map_err(|_| Error::Closed)?;
        // Also wakes on sender loss. With no post-commit receipt there is
        // no authority to issue an effect, even if the closure executed.
        let _ = ready.await;
        let result = receipt.lock().unwrap_or_else(|e| e.into_inner()).take();
        result.unwrap_or(Err(Error::Closed))
    }

    /// Lose only the post-commit notification. The normal group worker
    /// still executes and records the write or rollback.
    #[cfg(feature = "fault-injection")]
    pub async fn fault_lose_wakeup<R, F>(&self, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.write_receipt(body, drop).await
    }
}
