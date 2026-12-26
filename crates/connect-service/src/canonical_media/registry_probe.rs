//! A test rendezvous value whose every write wakes its waiters. A waiter
//! arms before it reads, so a write between its read and its park is kept.
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;

#[derive(Default)]
pub struct RegistryProbe {
    value: AtomicUsize,
    changed: Notify,
}

impl RegistryProbe {
    pub fn new(value: usize) -> Self {
        Self {
            value: AtomicUsize::new(value),
            changed: Notify::new(),
        }
    }
    pub fn load(&self, order: Ordering) -> usize {
        self.value.load(order)
    }
    pub fn store(&self, value: usize, order: Ordering) {
        self.value.store(value, order);
        self.changed.notify_waiters();
    }
    pub fn swap(&self, value: usize, order: Ordering) -> usize {
        let previous = self.value.swap(value, order);
        self.changed.notify_waiters();
        previous
    }
    pub fn fetch_add(&self, value: usize, order: Ordering) -> usize {
        let previous = self.value.fetch_add(value, order);
        self.changed.notify_waiters();
        previous
    }
    pub fn compare_exchange(
        &self,
        current: usize,
        new: usize,
        success: Ordering,
        failure: Ordering,
    ) -> Result<usize, usize> {
        let result = self.value.compare_exchange(current, new, success, failure);
        if result.is_ok() {
            self.changed.notify_waiters();
        }
        result
    }
    /// Return once the value differs from `from`. Only a write ends the wait.
    pub async fn changed_from(&self, from: usize) -> usize {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let value = self.value.load(Ordering::Acquire);
            if value != from {
                return value;
            }
            notified.await;
        }
    }
    /// Return once the value equals `to`. Only a write ends the wait.
    pub async fn reached(&self, to: usize) {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.value.load(Ordering::Acquire) == to {
                return;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::{future::Future, pin::Pin, task::Poll};
    use tokio::time::{Duration, Instant};

    async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
        std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_wakes_a_parked_waiter_promptly() {
        let probe = Arc::new(RegistryProbe::new(1));
        let waiter = tokio::spawn({
            let probe = probe.clone();
            async move { probe.changed_from(1).await }
        });
        tokio::task::yield_now().await;
        let started = Instant::now();
        probe.store(2, Ordering::Release);
        let woken = tokio::time::timeout(Duration::from_secs(60), waiter)
            .await
            .expect("the write must wake the parked waiter")
            .unwrap();
        assert_eq!(woken, 2);
        assert_eq!(Instant::now(), started, "woken by the write, not a timer");
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_between_arming_and_parking_is_not_lost() {
        let probe = RegistryProbe::new(1);
        let wait = probe.changed_from(1);
        tokio::pin!(wait);
        // First poll arms and parks; the write lands before the next poll.
        assert!(poll_once(wait.as_mut()).await.is_pending());
        probe.store(2, Ordering::Release);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(60), wait)
                .await
                .expect("armed write must end the wait"),
            2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_waiter_is_never_woken_and_cancellation_drops_it() {
        let probe = RegistryProbe::new(1);
        let cancel = tokio_util::sync::CancellationToken::new();
        let started = Instant::now();
        let ended = tokio::select! {
            _ = probe.changed_from(1) => "write",
            _ = async { tokio::time::sleep(Duration::from_secs(3600)).await; cancel.cancel(); cancel.cancelled().await } => "cancel",
        };
        assert_eq!(ended, "cancel");
        assert_eq!(Instant::now() - started, Duration::from_secs(3600));
        // A failed exchange is not a write and wakes nobody.
        assert_eq!(
            probe.compare_exchange(5, 6, Ordering::AcqRel, Ordering::Acquire),
            Err(1)
        );
        let wait = probe.reached(3);
        tokio::pin!(wait);
        assert!(poll_once(wait.as_mut()).await.is_pending());
        probe.store(3, Ordering::Release);
        tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .unwrap();
    }
}
