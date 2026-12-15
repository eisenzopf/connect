//! Irreversible in-memory revocation shared by one generation of a Session
//! or verified endpoint. Only active listeners allocate a queue.
use event_listener::Event;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock,
};

#[derive(Default)]
struct State {
    withdrawn: AtomicBool,
    wake: Event,
    handoff_nonce: OnceLock<uuid::Uuid>,
}

#[derive(Clone, Default)]
pub(crate) struct Generation(Arc<State>);

impl Generation {
    /// Private to this live generation. Only an ordinary handoff reservation
    /// needs a nonce. It is never persisted or reconstructed after restart.
    pub(crate) fn handoff_nonce(&self) -> &uuid::Uuid {
        self.0.handoff_nonce.get_or_init(uuid::Uuid::new_v4)
    }

    pub(crate) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    pub(crate) fn current(&self) -> bool {
        !self.0.withdrawn.load(Ordering::Acquire)
    }

    pub(crate) async fn invalidated(&self) {
        // Subscribe first. A writer may have retired us before the first
        // poll, or in between registering and reading the latch.
        let event = self.0.wake.listen();
        if self.current() {
            event.await;
        }
    }
}

/// Latch under the directory writer, and release the writer before
/// invoking arbitrary wakers. This also runs on a partial capacity failure.
#[derive(Default)]
pub(crate) struct Withdrawals(Vec<Generation>);
impl Withdrawals {
    pub(crate) fn invalidate(&mut self, value: &Generation) {
        if !value.0.withdrawn.swap(true, Ordering::AcqRel) {
            self.0.push(value.clone());
        }
    }
}
impl Drop for Withdrawals {
    fn drop(&mut self) {
        for generation in &self.0 {
            generation.0.wake.notify(usize::MAX);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        pin::pin,
        sync::atomic::AtomicUsize,
        task::{Context, Wake, Waker},
    };
    #[derive(Default)]
    struct Calls(AtomicUsize);
    impl Wake for Calls {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    #[test]
    fn all_listeners_wake_after_writer_release_and_late_listeners_see_the_latch() {
        let original = Generation::default();
        let replacement = Generation::default();
        let mut a = pin!(original.invalidated());
        let mut b = pin!(original.invalidated());
        let mut other = pin!(replacement.invalidated());
        let calls = Arc::new(Calls::default());
        let waker = Waker::from(calls.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(a.as_mut().poll(&mut cx).is_pending());
        assert!(b.as_mut().poll(&mut cx).is_pending());
        assert!(other.as_mut().poll(&mut cx).is_pending());
        let mut withdrawn = Withdrawals::default();
        withdrawn.invalidate(&original);
        withdrawn.invalidate(&original);
        assert!(!original.current());
        assert_eq!(calls.0.load(Ordering::Relaxed), 0);
        assert!(pin!(original.invalidated()).poll(&mut cx).is_ready());
        drop(withdrawn);
        assert_eq!(calls.0.load(Ordering::Relaxed), 2);
        assert!(a.poll(&mut cx).is_ready());
        assert!(b.poll(&mut cx).is_ready());
        assert!(other.poll(&mut cx).is_pending() && replacement.current());
    }
}
