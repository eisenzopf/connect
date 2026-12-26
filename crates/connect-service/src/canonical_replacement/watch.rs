//! Wakes carry no authorization or evidence of a successful join. A watcher
//! owns one preparation and must check that same original after every wake.
use super::*;
use crate::store_commits::CommitWaiter;
use std::future::Future;
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Signals {
    changed: Notify,
    rtc_released: CancellationToken,
    published: CancellationToken,
}

impl Signals {
    pub(super) fn changed(&self) {
        // There is one watcher per original. Preserve one permit even if
        // the worker has not yet reached its first wait.
        self.changed.notify_one();
    }

    pub(super) fn rtc_released(&self) {
        self.rtc_released.cancel();
        self.changed();
    }
}

impl PreparedReplacement {
    pub(crate) fn observation_changed(&self) {
        if self.handle.is_committed() {
            self.wake.published.cancel()
        }
        self.wake.changed();
    }
    pub(super) fn publication(&self) -> CancellationToken {
        if self.handle.is_committed() {
            self.wake.published.cancel()
        }
        self.wake.published.clone()
    }
}

pub(super) fn deadline(expires: i64) -> Instant {
    let remaining = expires
        .saturating_mul(1000)
        .saturating_sub(chrono::Utc::now().timestamp_millis());
    Instant::now() + Duration::from_millis(remaining.max(0) as u64)
}

pub(super) async fn optional(signal: Option<impl Future<Output = ()>>) {
    match signal {
        Some(signal) => signal.await,
        None => std::future::pending().await,
    }
}

/// Retain only wake handles. Both the signed lifetime and physical registry
/// entry can change while a Store read is in progress without another commit.
pub(super) fn observe(
    runtime: &Runtime,
    id: &ConnectionId,
) -> impl Future<Output = ()> + Send + 'static {
    let current = runtime.media.entry(id).ok();
    let lifetime = current.as_ref().and_then(|entry| entry.lifetime_changes());
    let retired = current
        .as_ref()
        .and_then(|entry| entry.physical_retirement.notice());
    async move {
        tokio::select! {
            _ = optional(lifetime) => {},
            _ = optional(retired.map(CancellationToken::cancelled_owned)) => {},
        }
    }
}

/// A physical departure is a hint to inspect every adapter again. In
/// particular a cancellation, shutdown or timeout alone cannot prove absence.
async fn release(
    stop: &CancellationToken,
    until: Instant,
    removed: impl Future<Output = ()>,
    live: impl Fn() -> bool,
) -> bool {
    if !live() {
        return true;
    }
    tokio::select! { biased;
        _ = stop.cancelled() => {},
        _ = removed => {},
        _ = tokio::time::sleep_until(until) => {},
    }
    !live()
}

impl Runtime {
    pub(crate) fn native_release(
        &self,
        id: &ConnectionId,
    ) -> Option<impl Future<Output = ()> + Send + 'static> {
        self.native_adapter(rvoip_core::Transport::Quic)
            .ok()?
            .route_removal(id)
            .or_else(|| {
                self.native_adapter(rvoip_core::Transport::WebTransport)
                    .ok()?
                    .route_removal(id)
            })
    }

    pub(super) async fn released_candidate(&self, saved: &PreparedReplacement) -> bool {
        let id = &saved.handle.intent().replacement;
        let native = self.native_release(id);
        let released = async {
            tokio::select! {
                _ = optional(native) => {},
                _ = saved.wake.rtc_released.cancelled() => {},
            }
        };
        release(
            &self.stop,
            Instant::now() + Duration::from_secs(5),
            released,
            || self.native_connection_live(id),
        )
        .await
    }
}

#[derive(Default)]
pub(super) struct Cleanup(Option<Instant>);
impl Cleanup {
    /// Keep the original cleanup owner through contention. One fixed cutoff
    /// permits a final check even if an external release produced no commit.
    pub(super) async fn retry(
        &mut self,
        stop: &CancellationToken,
        wake: &Signals,
        commits: &mut CommitWaiter,
    ) -> bool {
        let until = *self
            .0
            .get_or_insert_with(|| Instant::now() + Duration::from_secs(5));
        if Instant::now() >= until {
            return false;
        }
        tokio::select! { biased;
            _ = stop.cancelled() => false,
            _ = wake.changed.notified() => true,
            _ = commits.committed() => true,
            _ = tokio::time::sleep_until(until) => true,
        }
    }
}

impl Signals {
    pub(super) async fn wait(
        &self,
        stop: &CancellationToken,
        cancelled: &CancellationToken,
        deadline: Instant,
        commits: &mut CommitWaiter,
        changed: impl Future<Output = ()>,
    ) {
        tokio::select! { biased;
            _ = stop.cancelled() => {},
            _ = cancelled.cancelled() => {},
            _ = tokio::time::sleep_until(deadline) => {},
            _ = self.changed.notified() => {},
            _ = changed => {},
            _ = commits.committed() => {},
        }
    }
}

#[cfg(test)]
mod tests;
