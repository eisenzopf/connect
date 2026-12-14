//! Wait for the Store to commit something, instead of asking it on a timer.
use connect_store::{Store, StoreChange, StoreChangeSignal};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::sync::watch;

/// The least time between two reads of work that commits keep changing.
const SPACING: Duration = Duration::from_millis(100);
/// Deadlines and leases pass without a commit, and count in seconds.
const CLOCK: Duration = Duration::from_secs(1);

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
    /// Waits for commits from now on. Without the Store's hints it keeps time.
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
            read: None,
        }
    }
}

/// It remembers a commit made while nobody waited.
pub(crate) struct CommitWaiter {
    commits: Option<watch::Receiver<u64>>,
    read: Option<tokio::time::Instant>,
}
impl CommitWaiter {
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

    /// Returns when rows or the second may have changed since the last call,
    /// never sooner than `SPACING`. `again` asks for the next turn regardless.
    pub(crate) async fn next(&mut self, again: bool) {
        tokio::time::sleep(SPACING).await;
        if let (false, Some(commits)) = (again, &mut self.commits) {
            let _ = tokio::time::timeout(CLOCK - SPACING, commits.changed()).await;
        }
    }
    /// For a loop with a tick of its own: whether rows or the second may have
    /// changed since this last said so. Ask before reading, never after.
    pub(crate) fn due(&mut self) -> bool {
        let committed = self.commits.as_mut().is_none_or(|commits| {
            let changed = commits.has_changed().unwrap_or(true);
            commits.mark_unchanged();
            changed
        });
        let due = committed || self.read.is_none_or(|read| read.elapsed() >= CLOCK);
        if due {
            self.read = Some(tokio::time::Instant::now());
        }
        due
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_commit_ends_every_wait_and_is_not_lost_meanwhile() {
        let signal = Signal(watch::Sender::new(0));
        async fn waited(commits: &mut CommitWaiter, again: bool) -> Duration {
            let start = tokio::time::Instant::now();
            commits.next(again).await;
            start.elapsed()
        }
        let waiter = || CommitWaiter {
            commits: Some(signal.0.subscribe()),
            read: None,
        };
        let (mut one, mut two, mut three) = (waiter(), waiter(), waiter());
        assert!(three.due(), "the first read");
        assert!(!three.due());
        assert!(waited(&mut one, false).await >= CLOCK - Duration::from_millis(5));
        // Committed before the wait began, as during the caller's own read.
        signal.committed();
        assert!(waited(&mut one, false).await < CLOCK / 2);
        assert!(waited(&mut two, false).await < CLOCK / 2);
        assert!(waited(&mut one, true).await < CLOCK / 2);
        assert!(three.due() && !three.due());
        let mut unheard = CommitWaiter {
            commits: None,
            read: None,
        };
        assert!(waited(&mut unheard, false).await < CLOCK / 2);
        assert!(unheard.due() && unheard.due());
    }
}
