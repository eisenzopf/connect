//! A custodian observing another teardown sleeps until exact route removal.
//! Backoff is reserved for a refused attempt or an unavailable observer.
use super::{wait_for, CancellationToken, Duration, Instant};
use std::future::Future;

#[derive(Default)]
pub(in crate::canonical_native) struct Cleanup {
    failures: u32,
}

impl Cleanup {
    fn retry_at(&mut self) -> Instant {
        let delay = Duration::from_millis(200) * (1 << self.failures.min(3));
        self.failures = self.failures.saturating_add(1);
        Instant::now() + delay
    }

    pub(in crate::canonical_native) async fn wait(
        &mut self,
        removed: Option<impl Future<Output = ()>>,
        refused: bool,
        stop: &CancellationToken,
        cutoff: Option<Instant>,
    ) {
        let retry = (refused || removed.is_none()).then(|| self.retry_at());
        let next = cutoff.into_iter().chain(retry).min();
        tokio::select! {
            biased;
            _ = wait_for(removed) => {},
            _ = stop.cancelled(), if cutoff.is_none() => {},
            _ = wait_for(next.map(tokio::time::sleep_until)) => {},
        }
    }

    pub(in crate::canonical_native) async fn failed_write(
        &mut self,
        stop: &CancellationToken,
        cutoff: Option<Instant>,
    ) {
        self.wait(None::<std::future::Pending<()>>, true, stop, cutoff)
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::advance;

    #[tokio::test(start_paused = true)]
    async fn an_observed_removal_has_no_periodic_retry_and_preserves_the_shutdown_deadline() {
        let mut cleanup = Cleanup::default();
        let stop = CancellationToken::new();
        let original = CancellationToken::new();
        {
            let waiting = cleanup.wait(Some(original.cancelled()), false, &stop, None);
            tokio::pin!(waiting);
            tokio::select! {
                biased;
                _ = &mut waiting => panic!("unconfirmed removal"),
                _ = advance(Duration::from_secs(300)) => {}
            }
            tokio::select! {
                biased;
                _ = &mut waiting => panic!("periodic check"),
                _ = std::future::ready(()) => {}
            }
            original.cancel();
            waiting.await;
        }
        assert_eq!(cleanup.failures, 0);
        let end = Instant::now() + Duration::from_secs(3);
        stop.cancel();
        cleanup
            .wait(Some(std::future::pending()), false, &stop, Some(end))
            .await;
        assert_eq!(Instant::now(), end);
    }

    #[tokio::test(start_paused = true)]
    async fn only_refusals_back_off_and_an_actual_removal_wakes_before_retry() {
        let mut cleanup = Cleanup::default();
        let stop = CancellationToken::new();
        for ms in [200, 400, 800, 1600, 1600] {
            let start = Instant::now();
            cleanup.failed_write(&stop, None).await;
            assert_eq!(start.elapsed(), Duration::from_millis(ms));
        }
        let start = Instant::now();
        let removal = tokio::time::sleep(Duration::from_millis(5));
        cleanup.wait(Some(removal), true, &stop, None).await;
        assert_eq!(start.elapsed(), Duration::from_millis(5));
    }
}
