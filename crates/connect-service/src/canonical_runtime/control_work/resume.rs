//! Fresh work is refused at capacity. A woken original already owns its
//! future. It waits for an actual blocking slot, without resending anything.
use super::*;

impl Polls {
    pub(super) fn busy() -> Error {
        Error::new("busy", "Native control poll custody is unavailable")
    }

    pub(super) async fn resume(
        self: &Arc<Self>,
        limit: usize,
        poll: impl FnOnce() -> Poll<()> + Send + 'static,
    ) -> Result<OwnedPoll> {
        let mut pending = Some(poll);
        loop {
            let released = self.available.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if let Some(active) = self.try_submit(limit, &mut pending)? {
                return Ok(active);
            }
            released.await;
        }
    }

    /// Each active waiter joins its own task. Only detached tasks need a
    /// replacement waker and a later join. Idle admissions visit none.
    pub(super) fn reap(&self, jobs: &mut Jobs) {
        if jobs.abandoned.is_empty() {
            return;
        }
        let waker = Waker::from(Arc::new(super::completions::Abandoned {
            available: self.available.clone(),
            completed: self.completed.clone(),
        }));
        let mut context = Context::from_waker(&waker);
        let active = &mut jobs.active;
        jobs.abandoned.retain(|id| {
            let Some(job) = active.get_mut(id) else {
                self.failed.store(true, Ordering::Release);
                return false;
            };
            let Poll::Ready(result) = Pin::new(&mut job.handle).poll(&mut context) else {
                return true;
            };
            if result.is_err() {
                self.failed.store(true, Ordering::Release);
            }
            active.remove(id);
            self.available.notify_one();
            false
        });
    }
}
