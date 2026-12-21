//! One completion per RTC binding. The control socket may outlive the
//! physical driver. Neither a live socket nor a missing adapter route can
//! answer whether this exact worker joined the driver and original binding.
use std::sync::OnceLock;
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Retirement {
    pub(super) closing: CancellationToken,
    joined: OnceLock<bool>,
    changed: Notify,
}

impl Retirement {
    pub(super) fn finish(&self, joined: bool) {
        self.closing.cancel();
        if self.joined.set(joined).is_ok() {
            self.changed.notify_waiters();
        }
    }

    pub(super) async fn join(&self, stop: &CancellationToken, deadline: Instant) -> bool {
        self.closing.cancel();
        let changed = self.changed.notified();
        if let Some(&joined) = self.joined.get() {
            return joined;
        }
        tokio::select! {
            biased;
            _ = changed => self.joined.get() == Some(&true),
            _ = stop.cancelled() => false,
            _ = tokio::time::sleep_until(deadline) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stopped_rtc_target_needs_its_original_physical_join_before_projection() {
        let stop = CancellationToken::new();
        let end = Instant::now() + std::time::Duration::from_secs(5);
        for joined in [false, true] {
            let target = Retirement::default();
            let other = Retirement::default();
            let wait = target.join(&stop, end);
            tokio::pin!(wait);
            tokio::select! {
                biased;
                _ = &mut wait => panic!("a close request is not an absence observation"),
                _ = target.closing.cancelled() => {}
            }
            assert!(!other.closing.is_cancelled());
            other.finish(true);
            tokio::select! {
                biased;
                _ = &mut wait => panic!("another incarnation cannot settle this cut"),
                _ = tokio::task::yield_now() => {}
            }
            target.finish(joined);
            // A late completion or the worker's Drop cannot alter the answer.
            target.finish(!joined);
            assert_eq!(wait.await, joined);
            assert_eq!(target.join(&stop, end).await, joined);
        }
        let unknown = Retirement::default();
        assert!(!unknown.join(&stop, end).await);
        assert!(unknown.joined.get().is_none());
    }
}
