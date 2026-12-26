//! A commit notification is latched even if it races the last page read.
//! Continue a full page immediately. A failed page is read again, from the
//! same cursor, at the release that refused it or at the next commit.
use connect_store::{ReleaseScope, StoreReleaseWait};
use tokio::sync::Notify;

pub(super) enum Next {
    Commit,
    Page,
    Retry(Option<StoreReleaseWait>),
}

impl Next {
    pub(super) fn after(rows: usize) -> Self {
        if rows == connect_store::Store::LIFECYCLE_PAGE_SIZE {
            Self::Page
        } else {
            Self::Commit
        }
    }

    /// Call after the failed read returned and dropped its guards. Only a lock
    /// that refused this read names a release; other failures wait for a commit.
    pub(super) fn failed(read: &ReleaseScope) -> Self {
        Self::Retry(read.refused().then(|| read.busy()))
    }

    pub(super) async fn wait(self, committed: &Notify) {
        match self {
            Self::Commit => committed.notified().await,
            Self::Page => tokio::task::yield_now().await,
            Self::Retry(None) => committed.notified().await,
            Self::Retry(Some(released)) => tokio::select! {
                _ = released => (),
                _ = committed.notified() => (),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::{timeout, Instant};

    #[tokio::test(start_paused = true)]
    async fn short_pages_park_and_a_racing_commit_survives_the_drain() {
        let signal = Notify::new();
        for count in [0, 1, connect_store::Store::LIFECYCLE_PAGE_SIZE - 1] {
            assert!(
                timeout(Duration::from_secs(300), Next::after(count).wait(&signal))
                    .await
                    .is_err()
            );
        }
        let now = Instant::now();
        signal.notify_one();
        Next::after(connect_store::Store::LIFECYCLE_PAGE_SIZE)
            .wait(&signal)
            .await;
        timeout(Duration::from_secs(1), Next::after(1).wait(&signal))
            .await
            .unwrap();
        assert_eq!(Instant::now(), now);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_read_without_a_release_waits_for_a_commit_not_a_timer() {
        let signal = Notify::new();
        assert!(
            timeout(Duration::from_secs(300), Next::Retry(None).wait(&signal))
                .await
                .is_err()
        );
        // A commit during the failed read is still there when the retry waits.
        let now = Instant::now();
        signal.notify_one();
        Next::Retry(None).wait(&signal).await;
        assert_eq!(Instant::now(), now);
    }

    fn refused(store: &connect_store::Store, during: impl FnOnce()) -> Next {
        let scope = || {
            connect_store::AuthorityScope::identity(
                "lifecycle-scan",
                connect_store::AuthorityMode::Write,
            )
            .unwrap()
        };
        let read = store.release_scope();
        let error = read
            .enter(|| store.try_acquire_authority(&[scope()]).map(drop))
            .unwrap_err();
        assert_eq!(error.code, "authority-busy");
        during();
        Next::failed(&read)
    }

    #[tokio::test]
    async fn a_contended_read_waits_for_its_release_and_keeps_an_early_one() {
        let directory = tempfile::tempdir().unwrap();
        let store = connect_store::Store::initialize(
            &directory.path().join("state.sqlite3"),
            Default::default(),
        )
        .unwrap();
        let hold = || {
            store
                .try_acquire_authority(&[connect_store::AuthorityScope::identity(
                    "lifecycle-scan",
                    connect_store::AuthorityMode::Read,
                )
                .unwrap()])
                .unwrap()
        };
        let signal = Notify::new();
        // Released after the refusal and before the wait.
        let held = hold();
        let next = refused(&store, || drop(held));
        timeout(Duration::from_secs(5), next.wait(&signal))
            .await
            .expect("an early release is kept");
        // Released while waiting.
        let held = hold();
        let next = refused(&store, || ());
        let wait = next.wait(&signal);
        tokio::pin!(wait);
        assert!(timeout(Duration::from_millis(300), &mut wait)
            .await
            .is_err());
        drop(held);
        timeout(Duration::from_secs(5), wait)
            .await
            .expect("the release wakes the scan");
    }
}
