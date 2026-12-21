//! Only the exact old physical endpoint may wait for a projection.
//! Core can close a publisher's OLD transport while finishing its
//! irreversible publication. The resulting adapter cleanup must not
//! detach that Session entry until the owning cut has answered.
use std::sync::Mutex;
use tokio_util::sync::{CancellationToken, DropGuard};

#[derive(Default)]
pub(super) struct Projection(Mutex<State>);

#[derive(Default)]
struct State {
    closed: bool,
    current: Option<CancellationToken>,
    #[cfg(feature = "test-support")]
    waiting: Option<CancellationToken>,
}

impl Projection {
    /// Register before issuing the external attempt. Cancellation is on
    /// drop, including refusal, lost results and worker cancellation.
    pub(super) fn reserve(&self) -> Option<DropGuard> {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if state.closed || state.current.as_ref().is_some_and(|c| !c.is_cancelled()) {
            return None;
        }
        let signal = CancellationToken::new();
        state.current = Some(signal.clone());
        #[cfg(feature = "test-support")]
        {
            state.waiting = None;
        }
        Some(signal.drop_guard())
    }

    /// Latch an actual retirement waiting behind this reservation. A
    /// subsequent invocation cannot satisfy an earlier observation.
    #[cfg(feature = "test-support")]
    pub(super) fn detach_wait_for_test(&self) -> CancellationToken {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        assert!(!state.closed && state.current.as_ref().is_some_and(|c| !c.is_cancelled()));
        state
            .waiting
            .get_or_insert_with(CancellationToken::new)
            .clone()
    }

    /// A confirmed close wins over any later invocation. Do not hold
    /// the mutex over the wait or block actual physical retirement.
    pub(super) async fn retire(&self, stop: &CancellationToken) {
        let signal = {
            let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
            state.closed = true;
            #[cfg(feature = "test-support")]
            if state.current.as_ref().is_some_and(|c| !c.is_cancelled()) {
                if let Some(waiting) = state.waiting.take() {
                    waiting.cancel();
                }
            }
            state.current.clone()
        };
        if let Some(done) = signal {
            tokio::select! {
                _=done.cancelled()=>{},
                _=stop.cancelled()=>{},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn a_closed_source_cannot_detach_before_its_own_projection_or_shutdown() {
        for shutdown in [false, true] {
            let stop = CancellationToken::new();
            let source = Projection::default();
            let independent = Projection::default();
            let active = source.reserve().unwrap();
            assert!(source.reserve().is_none());
            let retirement = source.retire(&stop);
            tokio::pin!(retirement);
            tokio::select! {biased;
                ()=&mut retirement=>panic!("detached while cut in progress"),
                ()=tokio::task::yield_now()=>{},
            }
            independent.retire(&stop).await;
            assert!(source.reserve().is_none());
            if shutdown {
                stop.cancel();
            } else {
                drop(active);
            }
            tokio::time::timeout(std::time::Duration::from_millis(100), retirement)
                .await
                .unwrap();
            assert!(source.reserve().is_none());
        }
    }

    #[cfg(feature = "test-support")]
    #[tokio::test]
    async fn only_the_reserved_incarnation_can_report_a_pending_detach() {
        let source = Projection::default();
        let stop = CancellationToken::new();
        let first = source.reserve().unwrap();
        let stale = source.detach_wait_for_test();
        drop(first);
        let next = source.reserve().unwrap();
        let current = source.detach_wait_for_test();
        let retirement = source.retire(&stop);
        tokio::pin!(retirement);
        tokio::select! {
            biased;
            () = &mut retirement => panic!("detach overtook publication"),
            () = current.cancelled() => {}
            () = tokio::time::sleep(std::time::Duration::from_secs(1)) => panic!("no detach observed"),
        }
        assert!(!stale.is_cancelled());
        drop(next);
        retirement.await;
        assert!(source.reserve().is_none());
    }

    #[test]
    fn an_unpublished_attempt_only_releases_its_own_cut() {
        let source = Projection::default();
        drop(source.reserve().unwrap());
        let retry = source.reserve().unwrap();
        assert!(source.reserve().is_none());
        drop(retry);
        assert!(source.reserve().is_some());
    }
}
