//! Durable native attempts still need reconciliation while a Session is
//! migrating. Keep a single installation-wide cursor, independent of the
//! bounded general notification registry. A cursor conveys no authority.
use super::{Arc, Ordering, Result, Store};
use event_listener::Event;
use std::sync::atomic::AtomicU64;

#[derive(Default)]
pub(super) struct Source {
    generation: AtomicU64,
    wake: Event,
}

impl Source {
    pub(super) fn committed(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        self.wake.notify(usize::MAX);
    }

    fn listen(self: &Arc<Self>) -> NativeWorkCursor {
        NativeWorkCursor {
            source: self.clone(),
            observed: self.generation.load(Ordering::Acquire),
        }
    }
}

/// A private position for one coordinator. Start with a journal scan, even
/// when this cursor is new and there are no further commits.
pub struct NativeWorkCursor {
    source: Arc<Source>,
    observed: u64,
}

impl NativeWorkCursor {
    /// A scan must sample its lower bound before taking any writer or
    /// snapshot. Later work remains due even if the scan returns empty.
    pub fn begin_scan(&mut self) {
        self.observed = self.source.generation.load(Ordering::Acquire);
    }

    pub fn pending(&self) -> bool {
        self.observed != self.source.generation.load(Ordering::Acquire)
    }

    /// No await consumes the cursor. A cancelled waiter cannot eat the
    /// change, even across the release of the previous SQL unit.
    pub async fn changed(&self) {
        let ready = self.source.wake.listen();
        if !self.pending() {
            ready.await;
        }
    }
}

impl Store {
    pub fn native_work_cursor(&self) -> Result<NativeWorkCursor> {
        Ok(self.require_runtime_owner()?.native_work.listen())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;

    #[tokio::test]
    async fn a_late_or_cancelled_waiter_cannot_consume_another_scans_work() {
        let owner = Arc::new(Source::default());
        let mut first = owner.listen();
        let mut other = owner.listen();
        let foreign = Arc::new(Source::default()).listen();
        first.begin_scan();
        {
            let mut waiting = std::pin::pin!(first.changed());
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(waiting.as_mut(), cx).is_pending());
                Poll::Ready(())
            })
            .await;
            owner.committed();
            // Drop this waiter while signalled. Neither cursor was advanced.
        }
        assert!(first.pending() && other.pending());
        assert!(!foreign.pending());
        let until = std::time::Duration::from_secs(1);
        tokio::time::timeout(until, first.changed()).await.unwrap();
        first.begin_scan();
        assert!(other.pending() && !first.pending());
        // Simulate a missed edge. The lease clock can check the generation
        // even when no listener observed an event.
        owner.generation.fetch_add(1, Ordering::Release);
        assert!(first.pending());
        other.begin_scan();
        assert!(!other.pending());
        assert!(first.pending());
    }
}
