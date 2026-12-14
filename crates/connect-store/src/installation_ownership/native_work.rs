//! Durable native attempts still need reconciliation while a Session is
//! migrating. Keep a single installation-wide cursor, independent of the
//! bounded general notification registry. A cursor conveys no authority.
use super::{Arc, Ordering, Result, Store};
use event_listener::{Event, EventListener};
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
            startup: false,
            waiting: None,
            observed: self.generation.load(Ordering::Acquire),
        }
    }
}

/// A private position for one coordinator. Its bounded initial journal
/// check requests a full recovery scan whenever work cannot be excluded.
pub struct NativeWorkCursor {
    source: Arc<Source>,
    observed: u64,
    startup: bool,
    waiting: Option<EventListener>,
}

impl NativeWorkCursor {
    /// A scan must sample its lower bound before taking any writer or
    /// snapshot. Later work remains due even if the scan returns empty.
    pub fn begin_scan(&mut self) {
        self.observed = self.source.generation.load(Ordering::Acquire);
        self.startup = false;
        self.waiting = None;
    }

    pub fn pending(&self) -> bool {
        self.startup || self.observed != self.source.generation.load(Ordering::Acquire)
    }

    /// No await consumes the cursor. A cancelled waiter cannot eat the
    /// change, even across the release of the previous SQL unit.
    pub async fn changed(&mut self) {
        // Housekeeping can interrupt this wait every tick. Keep the same
        // listener parked until a scan, without touching its list on idle.
        self.waiting
            .get_or_insert_with(|| self.source.wake.listen());
        if !self.pending() {
            if let Some(ready) = self.waiting.as_mut() {
                ready.await;
            }
        }
        self.waiting = None;
    }
}

impl Store {
    pub fn native_work_cursor(&self) -> Result<NativeWorkCursor> {
        let owner = self.require_runtime_owner()?;
        // Listen before the initial read. This is installed once with the
        // worker. A busy startup reader still owes the full recovery scan.
        let mut cursor = owner.native_work.listen();
        cursor.startup = self.initial_native_media_work().unwrap_or(true);
        if !owner.current() {
            return Err(connect_protocol::Error::forbidden());
        }
        Ok(cursor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;

    #[tokio::test]
    async fn housekeeping_keeps_one_registration_parked_until_the_scan() {
        let owner = Arc::new(Source::default());
        let mut cursor = owner.listen();
        for _ in 0..1000 {
            {
                let mut waiting = std::pin::pin!(cursor.changed());
                std::future::poll_fn(|cx| {
                    assert!(std::future::Future::poll(waiting.as_mut(), cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }
            assert_eq!(owner.wake.total_listeners(), 1);
        }
        owner.committed();
        assert!(cursor.pending());
        cursor.begin_scan();
        assert_eq!(owner.wake.total_listeners(), 0);
        assert!(!cursor.pending());
    }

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
