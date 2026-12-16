//! Each available runtime slot owns a worker. A worker takes the next target
//! on completion, so fanout needs no additional admission or timer.
use crate::canonical_runtime::ControlWork;
use std::{
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

pub(super) fn dispatch<F, T>(work: &mut ControlWork, limit: usize, count: usize, visit: F)
where
    F: Fn(usize) -> T + Clone + Send + 'static,
    T: Future<Output = ()> + Send + 'static,
{
    // The owner has reaped completed work and holds the registry mutex.
    // A separate coordinator here would consume the last delivery slot.
    let slots = limit.saturating_sub(work.len()).min(count);
    if slots == 0 {
        if count != 0 {
            // Hints are bounded best effort. The original stays available
            // for an authorized replay even when no worker can be admitted.
            tracing::debug!(target: "connect_service::invitation", "Invitation workers at capacity");
        }
        return;
    }
    let next = Arc::new(AtomicUsize::new(slots));
    for first in 0..slots {
        let next = next.clone();
        let visit = visit.clone();
        work.spawn(async move {
            let mut index = first;
            while index < count {
                visit(index).await;
                index = next.fetch_add(1, Ordering::Relaxed);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn last_available_slot_issues_the_entire_fanout_once() {
        let mut work = ControlWork::default();
        let (release, held) = tokio::sync::oneshot::channel();
        work.spawn(async move {
            let _ = held.await;
        });
        let (send, mut recv) = tokio::sync::mpsc::unbounded_channel();
        dispatch(&mut work, 2, 49, move |i| {
            let send = send.clone();
            async move {
                send.send(i).unwrap();
            }
        });
        assert_eq!(work.len(), 2);
        for expected in 0..49 {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(2), recv.recv())
                    .await
                    .unwrap(),
                Some(expected)
            );
        }
        release.send(()).unwrap();
        while let Some(result) = work.join_next().await {
            result.unwrap();
        }
        assert_eq!(recv.recv().await, None);
    }

    #[tokio::test]
    async fn stalled_route_does_not_block_the_other_slot_or_duplicate_a_target() {
        let mut work = ControlWork::default();
        let (send, mut recv) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Notify::new());
        let gate = release.clone();
        dispatch(&mut work, 2, 5, move |i| {
            let gate = gate.clone();
            let send = send.clone();
            async move {
                if i == 0 {
                    gate.notified().await;
                }
                send.send(i).unwrap();
            }
        });
        dispatch(&mut work, 2, 1, |_| async { panic!("over capacity") });
        assert_eq!(work.len(), 2);
        for expected in 1..5 {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(2), recv.recv())
                    .await
                    .unwrap(),
                Some(expected)
            );
        }
        release.notify_one();
        while let Some(result) = work.join_next().await {
            result.unwrap();
        }
        assert_eq!(recv.recv().await, Some(0));
        assert_eq!(recv.recv().await, None);
    }
}
