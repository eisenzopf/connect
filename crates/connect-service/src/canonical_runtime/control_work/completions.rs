//! A task can finish after its final owner goes away. Wake the custodian
//! on actual completion, even when no other admission ever follows.
use super::*;
use tokio::task::JoinSet;

#[derive(Default)]
pub(crate) struct Work {
    tasks: JoinSet<()>,
    polls: Arc<Polls>,
}

impl Polls {
    pub(in crate::canonical_runtime) fn work(self: &Arc<Self>) -> Work {
        Work {
            tasks: JoinSet::new(),
            polls: self.clone(),
        }
    }
}

impl std::ops::Deref for Work {
    type Target = JoinSet<()>;
    fn deref(&self) -> &Self::Target {
        &self.tasks
    }
}

impl std::ops::DerefMut for Work {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.tasks
    }
}

impl Work {
    pub(crate) fn spawn(
        &mut self,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> tokio::task::AbortHandle {
        let empty = self.tasks.is_empty();
        let handle = self.tasks.spawn(task);
        if empty {
            // A JoinSet with no entries cannot register a completion
            // waker. Arm it after the first admission, before unlocking.
            if !reap_and_arm(&mut self.tasks, self.polls.completed.clone()) {
                self.polls.failed.store(true, Ordering::Release);
                self.polls.completed.notify_one();
            }
        }
        handle
    }
}

/// Tokio publishes the join result before waking our waiter, including on
/// cancellation or panic. A finished task can race the first registration.
fn reap_and_arm(work: &mut JoinSet<()>, completed: Arc<Notify>) -> bool {
    let wake = Waker::from(Arc::new(WakeControl(completed)));
    let mut cx = Context::from_waker(&wake);
    let mut joined = true;
    while let Poll::Ready(Some(result)) = work.poll_join_next(&mut cx) {
        joined &= result.is_ok();
    }
    joined
}

// Resumption and cleanup have distinct waiters. Neither may consume a
// notification meant for the other when the last blocking slot finishes.
pub(super) struct Abandoned {
    pub(super) available: Arc<Notify>,
    pub(super) completed: Arc<Notify>,
}
impl Wake for Abandoned {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.available.notify_one();
        self.completed.notify_one();
    }
}

impl Runtime {
    pub(crate) fn control_completions(&self) -> Arc<Notify> {
        self.control_polls.completed.clone()
    }

    pub(crate) fn reap_control_work(&self, work: &mut JoinSet<()>) {
        // Admissions must synchronously collect any finished failures even
        // when the async caller has exhausted its cooperative poll budget.
        while let Some(result) = work.try_join_next() {
            if result.is_err() {
                self.retirement_failed.store(true, Ordering::Release);
            }
        }
        if !reap_and_arm(work, self.control_completions()) {
            self.retirement_failed.store(true, Ordering::Release);
        }
    }

    pub(crate) fn reap_control_polls(&self) -> bool {
        let mut joined = true;
        if let Ok(mut jobs) = self.control_polls.jobs.try_lock() {
            self.control_polls.reap(&mut jobs);
        } else {
            joined = false;
        }
        if let Ok(mut work) = self.work.try_lock() {
            self.reap_control_work(&mut work);
        } else {
            joined = false;
        }
        if self.control_polls.failed.load(Ordering::Acquire) {
            self.retirement_failed.store(true, Ordering::Release);
        }
        joined
    }

    /// A missed try-lock cannot lose the last completion. Wait solely for
    /// those short registry guards on a blocking worker, never under another.
    pub(crate) fn finish_control_reap(&self) {
        if let Ok(mut jobs) = self.control_polls.jobs.lock() {
            self.control_polls.reap(&mut jobs);
        } else {
            self.retirement_failed.store(true, Ordering::Release);
        }
        if let Ok(mut work) = self.work.lock() {
            self.reap_control_work(&mut work);
        } else {
            self.retirement_failed.store(true, Ordering::Release);
        }
        if self.control_polls.failed.load(Ordering::Acquire) {
            self.retirement_failed.store(true, Ordering::Release);
        }
    }
}
