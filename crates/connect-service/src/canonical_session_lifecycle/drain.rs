//! A commit notification is latched even if it races the last page read.
//! Continue a full page immediately and only arm a timer after an error.
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Next {
    Commit,
    Page,
    Retry,
}

impl Next {
    pub(super) fn after(rows: usize) -> Self {
        if rows == connect_store::Store::LIFECYCLE_PAGE_SIZE {
            Self::Page
        } else {
            Self::Commit
        }
    }

    pub(super) async fn wait(self, committed: &Notify) {
        match self {
            Self::Commit => committed.notified().await,
            Self::Page => tokio::task::yield_now().await,
            Self::Retry => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
    async fn an_error_retries_without_a_second_commit_and_keeps_a_racing_commit() {
        let signal = Notify::new();
        for during in [false, true] {
            let now = Instant::now();
            if during {
                signal.notify_one();
            }
            Next::Retry.wait(&signal).await;
            assert_eq!(now.elapsed(), Duration::from_millis(100));
            assert_eq!(
                timeout(Duration::ZERO, Next::Commit.wait(&signal))
                    .await
                    .is_ok(),
                during
            );
        }
    }
}
