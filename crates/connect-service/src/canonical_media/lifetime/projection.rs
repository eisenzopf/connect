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
        Some(signal.drop_guard())
    }

    /// A confirmed close wins over any later invocation. Do not hold
    /// the mutex over the wait or block actual physical retirement.
    pub(super) async fn retire(&self, stop: &CancellationToken) {
        let signal = {
            let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
            state.closed = true;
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
