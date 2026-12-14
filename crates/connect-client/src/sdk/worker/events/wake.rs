//! Wait only for a live lease edge, local detachment or returned control capacity.
use super::*;
use std::future::{poll_fn, Future};
use std::task::Poll;
use tokio::sync::Notify;

// Once published, a request returns its permit on the worker, which already
// rechecks lease work on the next turn. Only abandonment before publication
// needs a separate wake. Declare this guard before the semaphore acquire so a
// cancelled acquire also releases a grant in transit before signaling.
pub(in crate::sdk::worker) struct PendingSlot<'a>(Option<&'a Notify>);

impl<'a> PendingSlot<'a> {
    pub(in crate::sdk::worker) fn new(wake: &'a Notify) -> Self {
        Self(Some(wake))
    }
    pub(in crate::sdk::worker) fn published(mut self) {
        self.0.take();
    }
}

impl Drop for PendingSlot<'_> {
    fn drop(&mut self) {
        if let Some(wake) = self.0 {
            wake.notify_one();
        }
    }
}

pub(super) fn renewal_slot(slots: &Arc<Semaphore>) -> Option<OwnedSemaphorePermit> {
    // Check and reserve atomically. Never queue for two permits, which would
    // hold back the last foreground slot while renewal waits.
    let mut permits = slots.clone().try_acquire_many_owned(2).ok()?;
    permits.split(1)
}

impl Driver {
    pub(super) fn at_capacity(&self) -> bool {
        self.retired.len() + self.sources.len() >= RETIRED_LIMIT
    }

    pub(in crate::sdk::worker) async fn wait(&mut self, slots: &Semaphore, abandoned: &Notify) {
        let Some(deadline) = self.sources.iter().map(|s| s.deadline).min() else {
            return std::future::pending().await;
        };
        let renew = self.sources.iter().filter_map(Source::renew_at).min();
        let capacity = if self.at_capacity() {
            self.retired.front().map(|(_, expiry)| *expiry)
        } else {
            None
        };
        let (alarm, blocked) = next_alarm(deadline, renew, capacity, slots);
        // Keep one waiter per source across unrelated signed frames. Local
        // detach is latched, including when it races the initial poll.
        let detached = poll_fn(|cx| {
            for source in &mut self.sources {
                if source.detached.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(());
                }
            }
            Poll::Pending
        });
        tokio::select! {
            _ = detached => (),
            _ = tokio::time::sleep_until(alarm) => (),
            _ = abandoned.notified(), if blocked => (),
        }
    }
}

fn next_alarm(
    deadline: Instant,
    renew: Option<Instant>,
    capacity: Option<Instant>,
    slots: &Semaphore,
) -> (Instant, bool) {
    let Some(renew) = renew else {
        return (deadline, false);
    };
    let ready = renew.max(capacity.unwrap_or(renew));
    if ready <= Instant::now() && slots.available_permits() <= 1 {
        // A due renewal cannot consume the last foreground permit. Worker
        // progress or an abandoned grant will recheck before the lease expires.
        return (deadline, true);
    }
    (deadline.min(ready), false)
}

#[cfg(test)]
mod tests;
