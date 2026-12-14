//! Exercise the pinned upstream metadata locks directly, including release
//! before waiter registration and unrelated writers in the same process.
#![allow(clippy::unwrap_used)]
use rvoip_core_traits::metadata_release::{
    recording, recording_async, ReleaseMutex, ReleaseRwLock, SignalMap,
};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Waker};
use std::time::Duration;
use tokio::time::timeout;

fn pending(wait: Pin<&mut impl Future<Output = ()>>) {
    assert!(wait
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
}

#[tokio::test]
async fn only_the_refusing_lock_releases_a_waiter() {
    let lock = ReleaseMutex::new(7);
    let unrelated = ReleaseMutex::new(0);
    let held = lock.lock().unwrap();
    let (busy, refusal) = recording(|| lock.try_lock().is_err());
    assert!(busy);
    assert_eq!(refusal.len(), 1);
    let mut wait = std::pin::pin!(refusal.released());
    pending(wait.as_mut());
    for _ in 0..128 {
        drop(unrelated.lock().unwrap());
    }
    pending(wait.as_mut());
    drop(held);
    timeout(Duration::from_secs(1), wait).await.unwrap();
    let (value, clean) = recording(|| *lock.try_lock().unwrap());
    assert_eq!(value, 7);
    assert!(clean.is_empty());
}

#[tokio::test]
async fn release_before_poll_wakes_all_waiters_including_rw_readers() {
    let lock = ReleaseRwLock::new(1);
    let writer = lock.write().unwrap();
    let (_, r1) = recording(|| assert!(lock.try_read().is_err()));
    let (_, r2) = recording_async(async {
        tokio::task::yield_now().await;
        assert!(lock.try_read().is_err())
    })
    .await;
    assert_eq!((r1.len(), r2.len()), (1, 1));
    drop(writer);
    timeout(Duration::from_secs(1), async {
        r1.released().await;
        r2.released().await
    })
    .await
    .unwrap();
    let reader = lock.read().unwrap();
    let (_, blocked) = recording(|| assert!(lock.try_write().is_err()));
    drop(reader);
    timeout(Duration::from_secs(1), blocked.released())
        .await
        .unwrap();
}

#[tokio::test]
async fn nested_observations_and_unwind_do_not_transfer_refusals() {
    let (a, b) = (ReleaseMutex::new(()), ReleaseMutex::new(()));
    let (first, second) = (a.lock().unwrap(), b.lock().unwrap());
    let (inner, outer) = recording_async(async {
        let (_, own) = recording(|| assert!(b.try_lock().is_err()));
        assert!(std::panic::catch_unwind(|| recording(|| {
            assert!(b.try_lock().is_err());
            panic!("simulated failed preparation");
        }))
        .is_err());
        assert!(a.try_lock().is_err());
        own
    })
    .await;
    assert_eq!((inner.len(), outer.len()), (1, 1));
    let mut wait = std::pin::pin!(outer.released());
    drop(second);
    timeout(Duration::from_secs(1), inner.released())
        .await
        .unwrap();
    pending(wait.as_mut());
    drop(first);
    timeout(Duration::from_secs(1), wait).await.unwrap();
}

#[tokio::test]
async fn map_writers_wake_only_the_refusing_shard() {
    let map = SignalMap::new();
    map.insert(0u64, "held");
    let guard = map.get_mut(&0).unwrap();
    let (_, refusal) = recording(|| assert!(map.try_get(&0).is_locked()));
    let mut wait = std::pin::pin!(refusal.released());
    pending(wait.as_mut());
    // An absent value is on a different, currently unheld shard.
    let other = (1..1024).find(|key| !map.try_get(key).is_locked()).unwrap();
    map.insert(other, "independent");
    pending(wait.as_mut());
    drop(guard);
    timeout(Duration::from_secs(1), wait).await.unwrap();
    assert_eq!(*map.get(&0).unwrap(), "held");
}
