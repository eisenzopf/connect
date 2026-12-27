//! Wait for the Store to commit something, instead of asking it on a timer.
use connect_store::{Store, StoreChange, StoreChangeSignal};
use std::sync::{Arc, OnceLock};
use tokio::sync::watch;

struct Signal(watch::Sender<u64>);
impl StoreChangeSignal for Signal {
    fn changed(&self, _: &StoreChange) {}
    fn committed(&self) {
        self.0.send_modify(|count| *count = count.wrapping_add(1));
    }
}

/// One registration with the Store, shared by everything that waits.
#[derive(Default)]
pub(crate) struct StoreCommits(OnceLock<Arc<Signal>>);
impl StoreCommits {
    /// A recovery hint only. The caller must also have an authoritative
    /// work source and its own shutdown and deadline subscriptions.
    pub(crate) fn waiter(&self, store: &Store) -> CommitWaiter {
        if self.0.get().is_none() {
            let signal = Arc::new(Signal(watch::Sender::new(0)));
            let registered: Arc<dyn StoreChangeSignal> = signal.clone();
            if store.register_store_changes(&registered).is_ok() {
                // A second registration made at the same time is dropped here.
                let _ = self.0.set(signal);
            }
        }
        CommitWaiter {
            commits: self.0.get().map(|signal| signal.0.subscribe()),
        }
    }
}

/// Resolve once Core's media selection moved past `seen`. Read the generation
/// before the attempt: this registers first and then compares, so a change
/// made since is not lost.
pub(crate) async fn selection_changed(
    clock: &rvoip_core::staged_streams::subscription_plan::SelectionChangeSignal,
    seen: u64,
) {
    let notify = clock.notifier();
    let changed = notify.notified();
    tokio::pin!(changed);
    changed.as_mut().enable();
    if clock.generation() == seen {
        changed.await;
    }
}

/// It remembers a commit made while nobody waited.
#[derive(Default)]
pub(crate) struct CommitWaiter {
    commits: Option<watch::Receiver<u64>>,
}
impl CommitWaiter {
    pub(crate) fn registered(&self) -> bool {
        self.commits
            .as_ref()
            .is_some_and(|commits| commits.has_changed().is_ok())
    }

    /// Arm before the attempted read. A commit during that read remains
    /// observable if the worker must recover from a failure.
    pub(crate) fn arm(&mut self) {
        if let Some(commits) = self.commits.as_mut() {
            commits.mark_unchanged();
        }
    }

    pub(crate) async fn committed(&mut self) {
        if let Some(commits) = self.commits.as_mut() {
            if commits.changed().await.is_ok() {
                return;
            }
        }
        // Registration is optional. Another source owns authoritative
        // work notifications and the actual deadline.
        std::future::pending().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{Duration, Instant};

    fn waiter(signal: &Signal) -> CommitWaiter {
        CommitWaiter {
            commits: Some(signal.0.subscribe()),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_commit_ends_every_wait_and_is_not_lost_meanwhile() {
        let signal = Signal(watch::Sender::new(0));
        let (mut one, mut two) = (waiter(&signal), waiter(&signal));
        signal.committed();
        one.arm();
        two.arm();
        // Registration precedes the scan. Even a commit that completes
        // inside the scan wakes both observers on their first poll.
        signal.committed();
        let start = Instant::now();
        tokio::select! { biased;
            _ = one.committed() => {},
            _ = tokio::task::yield_now() => panic!("first observer lost the commit"),
        }
        tokio::select! { biased;
            _ = two.committed() => {},
            _ = tokio::task::yield_now() => panic!("second observer lost the commit"),
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_recovery_never_invents_a_commit_on_clock_or_registration_loss() {
        let signal = Signal(watch::Sender::new(0));
        let mut armed = waiter(&signal);
        signal.committed();
        armed.arm();
        let mut missing = CommitWaiter { commits: None };
        let mut closed = waiter(&Signal(watch::Sender::new(0)));
        assert!(armed.registered());
        assert!(!missing.registered() && !closed.registered());
        tokio::select! { biased;
            _ = armed.committed() => panic!("replayed a commit preceding the scan"),
            _ = missing.committed() => panic!("absent registration became a commit"),
            _ = closed.committed() => panic!("lost registration became a commit"),
            _ = tokio::time::sleep(Duration::from_secs(3600)) => {},
        }
        let pending = armed.committed();
        tokio::pin!(pending);
        tokio::select! { biased;
            _ = &mut pending => panic!("clock woke recovery"),
            _ = tokio::task::yield_now() => {},
        }
        signal.committed();
        tokio::select! { biased;
            _ = &mut pending => {},
            _ = tokio::task::yield_now() => panic!("late publication lost"),
        }
    }
}
