//! One sleeper per shard. An empty queue has no timer. The runtime keeps
//! the authoritative deadlines under the same lock as the owning Sessions.
use super::{route, SessionRuntime};
use std::sync::{Arc, Weak};
use tokio::{sync::Notify, task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;

pub(super) struct Deadlines(Box<[Arc<Notify>]>);

impl Deadlines {
    pub(super) fn new(shards: usize) -> Self {
        Self((0..shards).map(|_| Arc::new(Notify::new())).collect())
    }

    pub(super) fn spawn(&self, owner: &Arc<SessionRuntime>, handles: &mut Vec<JoinHandle<()>>) {
        for (shard, wake) in self.0.iter().enumerate() {
            handles.push(tokio::spawn(run(
                Arc::downgrade(owner),
                owner.stop.clone(),
                shard,
                wake.clone(),
            )));
        }
    }

    pub(super) fn wake(&self, shard: usize) {
        // A stored permit closes the race between reading the heap and waiting.
        self.0[shard].notify_one();
    }
}

async fn run(
    owner: crate::back_reference::BackRef<SessionRuntime>,
    stop: CancellationToken,
    shard: usize,
    wake: Arc<Notify>,
) {
    let mut next: Option<Instant> = None;
    let mut fired = Vec::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return,
            _ = wake.notified() => (),
            _ = async { if let Some(at) = next { tokio::time::sleep_until(at).await } }, if next.is_some() => (),
        }
        let Some(owner) = owner.upgrade() else { return };
        let deadline = match owner.runtime.fire_shard_due(shard, owner.now(), &mut fired) {
            Ok(deadline) => deadline,
            Err(error) => {
                tracing::error!(?error, shard, "Session deadline queue unavailable");
                owner.stop.cancel();
                return;
            }
        };
        for (slot, effects) in fired.drain(..) {
            route(&owner.lanes, slot, effects);
        }
        next = deadline.and_then(|ms| {
            owner
                .clock
                .checked_add(std::time::Duration::from_millis(ms))
        });
    }
}
