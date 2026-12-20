use super::*;
use crate::{AuthorityMode, AuthorityScope, Store};
use connect_protocol::Limits;
use std::{
    future::Future,
    sync::Barrier,
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

struct Count(std::sync::atomic::AtomicUsize);
impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}
fn ready<F: Future + Unpin>(f: &mut F, waker: &Waker) -> bool {
    matches!(
        std::pin::Pin::new(f).poll(&mut Context::from_waker(waker)),
        Poll::Ready(_)
    )
}
fn store() -> (tempfile::TempDir, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize_owned_for_test(&dir.path().join("s.sqlite3"), Limits::default()).unwrap();
    (dir, store)
}
fn block_on<F: Future>(future: F, until: Duration) -> bool {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async { tokio::time::timeout(until, future).await.is_ok() })
}

#[test]
fn the_attempts_own_release_never_wakes_its_retry() {
    let (_dir, store) = store();
    let notice = store.release_notice();
    // The busy attempt took and dropped its own SQL guard and guard set.
    drop(store.connection().unwrap());
    let scope = AuthorityScope::identity("own", AuthorityMode::Write).unwrap();
    drop(store.try_acquire_authority(&[scope]).unwrap());
    let mut wait = notice.busy();
    assert!(!wait.already_released());
    let count = Arc::new(Count(Default::default()));
    let waker = Waker::from(count.clone());
    assert!(!ready(&mut wait, &waker));
    // No idle wakeup while nobody else releases.
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(count.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(!ready(&mut wait, &waker));
}

#[test]
fn another_holders_release_before_the_arm_is_not_lost() {
    let (_dir, store) = store();
    let notice = store.release_notice();
    // Released between the busy attempt and arming the wait.
    std::thread::scope(|s| {
        s.spawn(|| drop(store.connection().unwrap()))
            .join()
            .unwrap();
    });
    let began = Instant::now();
    let wait = notice.busy();
    assert!(wait.already_released());
    assert!(block_on(wait, Duration::from_secs(5)));
    assert!(began.elapsed() < Duration::from_secs(1));
}

#[test]
fn a_held_sql_connection_wakes_its_waiter_on_release() {
    let (_dir, store) = store();
    let held = Barrier::new(2);
    let release = Barrier::new(2);
    std::thread::scope(|s| {
        s.spawn(|| {
            let guard = store.connection().unwrap();
            held.wait();
            release.wait();
            drop(guard);
        });
        held.wait();
        let notice = store.release_notice();
        assert_eq!(store.try_connection().err().unwrap().code, "authority-busy");
        let mut wait = notice.busy();
        assert!(!wait.already_released());
        let count = Arc::new(Count(Default::default()));
        let waker = Waker::from(count.clone());
        assert!(!ready(&mut wait, &waker));
        release.wait();
        let began = Instant::now();
        assert!(block_on(wait, Duration::from_secs(5)));
        assert!(began.elapsed() < Duration::from_secs(1));
    });
}

#[test]
fn a_held_authority_guard_set_wakes_its_waiter_on_release() {
    let (_dir, store) = store();
    let scope = AuthorityScope::identity("shared", AuthorityMode::Write).unwrap();
    let held = Barrier::new(2);
    let release = Barrier::new(2);
    std::thread::scope(|s| {
        s.spawn(|| {
            let guard = store.try_acquire_authority(&[scope.clone()]).unwrap();
            held.wait();
            release.wait();
            drop(guard);
        });
        held.wait();
        let notice = store.release_notice();
        assert_eq!(
            store
                .try_acquire_authority(&[scope.clone()])
                .err()
                .unwrap()
                .code,
            "authority-busy"
        );
        let wait = notice.busy();
        assert!(!wait.already_released());
        release.wait();
        assert!(block_on(wait, Duration::from_secs(5)));
    });
}

#[test]
fn a_dropped_wait_and_cancellation_leave_nothing_parked() {
    let (_dir, store) = store();
    let wait = store.release_notice().busy();
    let stop = tokio_util::sync::CancellationToken::new();
    stop.cancel();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let stopped = rt.block_on(async {
        tokio::select! { biased; _ = stop.cancelled() => true, _ = wait => false }
    });
    assert!(stopped);
}

#[test]
fn a_scope_counts_its_own_releases_on_another_thread_and_keeps_a_gap_release() {
    let (_dir, store) = store();
    let shared = AuthorityScope::identity("scoped", AuthorityMode::Write).unwrap();
    let own = AuthorityScope::identity("scoped-own", AuthorityMode::Write).unwrap();
    let held = Barrier::new(2);
    let release = Barrier::new(2);
    std::thread::scope(|s| {
        let holder = s.spawn(|| {
            let guard = store.try_acquire_authority(&[shared.clone()]).unwrap();
            held.wait();
            release.wait();
            drop(guard);
        });
        held.wait();
        // The attempt runs on a different thread inside the scope.
        let scope = store.release_scope();
        assert!(!scope.entered());
        let attempt = |scope: ReleaseScope| {
            std::thread::scope(|t| {
                t.spawn(|| {
                    scope.enter(|| {
                        drop(store.try_acquire_authority(&[own.clone()]).unwrap());
                        store.try_acquire_authority(&[shared.clone()]).err().unwrap().code
                    })
                })
                .join()
                .unwrap()
            })
        };
        assert_eq!(attempt(scope.clone()), "authority-busy");
        assert!(scope.entered());
        let mut wait = scope.busy();
        assert!(!wait.already_released(), "own release counted as foreign");
        let waker = Waker::from(Arc::new(Count(Default::default())));
        assert!(!ready(&mut wait, &waker));
        // A second attempt; the holder releases before the arm.
        let scope = store.release_scope();
        assert_eq!(attempt(scope.clone()), "authority-busy");
        release.wait();
        holder.join().unwrap();
        let wait = scope.busy();
        assert!(wait.already_released(), "gap release lost");
        assert!(block_on(wait, Duration::from_secs(1)));
    });
}
