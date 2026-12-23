//! Status notifications share a bounded number of lanes. A recipient whose
//! connection is still handling its own request keeps its notification waiting,
//! but gives its lane back, so it neither delays others nor loses its connection.
use std::{future::Future, time::Duration};
use tokio::task::JoinSet;

const LANES: usize = 16;
/// How long the recipients of one change may hold a shared lane.
const SHARE: Duration = Duration::from_millis(500);

/// One change's sends, each bounded by its own route and deadline.
pub(super) type Sends = JoinSet<()>;

#[derive(Default)]
pub(super) struct Lanes {
    active: JoinSet<Sends>,
    waiting: JoinSet<()>,
}

impl Lanes {
    pub(super) fn space(&self) -> bool {
        self.active.len() < LANES
    }

    pub(super) fn spawn(&mut self, push: impl Future<Output = Sends> + Send + 'static) {
        self.active.spawn(async move {
            let mut sends = push.await;
            let until = tokio::time::Instant::now() + SHARE;
            while let Ok(Some(_)) = tokio::time::timeout_at(until, sends.join_next()).await {}
            sends
        });
    }

    /// Wait until a lane or a waiting recipient has finished. Pending while idle.
    pub(super) async fn finished(&mut self) {
        tokio::select! {
            Some(done) = self.active.join_next() => {
                if let Ok(mut rest) = done {
                    if !rest.is_empty() {
                        self.waiting
                            .spawn(async move { while rest.join_next().await.is_some() {} });
                    }
                }
            }
            Some(_) = self.waiting.join_next() => {}
            else => std::future::pending().await,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test(start_paused = true)]
    async fn busy_recipients_give_their_lanes_back_and_still_get_their_notification() {
        let mut lanes = Lanes::default();
        let mut busy = Vec::new();
        for _ in 0..LANES {
            let (free, held) = oneshot::channel::<()>();
            let (sent, received) = oneshot::channel();
            busy.push((free, received));
            lanes.spawn(async move {
                let mut sends = Sends::new();
                sends.spawn(async move {
                    held.await.unwrap();
                    sent.send(()).unwrap();
                });
                sends
            });
        }
        assert!(!lanes.space());
        let start = tokio::time::Instant::now();
        lanes.finished().await;
        assert!(lanes.space());
        assert_eq!(start.elapsed().as_millis(), SHARE.as_millis());
        while !lanes.active.is_empty() {
            lanes.finished().await;
        }
        // Much later than the shared interval, each send is still waiting.
        tokio::time::sleep(SHARE * 20).await;
        for (free, received) in busy {
            free.send(()).unwrap();
            received.await.unwrap();
        }
        while !lanes.waiting.is_empty() {
            lanes.finished().await;
        }
    }
}
