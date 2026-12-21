use super::*;
use crate::{AuthorityMode, AuthorityScope, Store};
use connect_protocol::Limits;
use std::{
    future::Future,
    sync::mpsc,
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
/// A holder on another thread. A failed assertion in the test drops
/// `release` first, so the scoped holder always ends and the test fails
/// instead of waiting for the holder forever.
fn hold<'s, 'e, G>(
    s: &'s std::thread::Scope<'s, 'e>,
    take: impl FnOnce() -> G + Send + 's,
) -> (mpsc::Sender<()>, std::thread::ScopedJoinHandle<'s, ()>) {
    let (held, is_held) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let holder = s.spawn(move || {
        let guard = take();
        held.send(()).unwrap();
        let _ = released.recv();
        drop(guard);
    });
    is_held.recv().unwrap();
    (release, holder)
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

thread_local! {
    static BETWEEN: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}
/// Runs inside `arm`, after its first step and before its second.
pub(super) fn between_listen_and_compare() {
    if let Some(step) = BETWEEN.with(|step| step.borrow_mut().take()) {
        step();
    }
}

/// Listening comes first, so the comparison sees a release made between the
/// two steps. In the other order neither would.
#[test]
fn another_holders_release_while_arming_is_not_lost() {
    let (_dir, store) = store();
    let notice = store.release_notice();
    // What a connection guard dropped on another thread does.
    let released = store.sql_released.clone();
    BETWEEN.with(|step| {
        *step.borrow_mut() = Some(Box::new(move || {
            std::thread::spawn(move || released.notify())
                .join()
                .unwrap();
        }));
    });
    let mut wait = notice.busy();
    assert!(BETWEEN.with(|step| step.borrow().is_none()), "the step ran");
    let count = Arc::new(Count(Default::default()));
    assert!(ready(&mut wait, &Waker::from(count)));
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
    std::thread::scope(|s| {
        let (release, _holder) = hold(s, || store.connection().unwrap());
        let notice = store.release_notice();
        assert_eq!(store.try_connection().err().unwrap().code, "authority-busy");
        let mut wait = notice.busy();
        assert!(!wait.already_released());
        let count = Arc::new(Count(Default::default()));
        let waker = Waker::from(count.clone());
        assert!(!ready(&mut wait, &waker));
        release.send(()).unwrap();
        let began = Instant::now();
        assert!(block_on(wait, Duration::from_secs(5)));
        assert!(began.elapsed() < Duration::from_secs(1));
    });
}

#[test]
fn a_held_authority_guard_set_wakes_its_waiter_on_release() {
    let (_dir, store) = store();
    let scope = AuthorityScope::identity("shared", AuthorityMode::Write).unwrap();
    std::thread::scope(|s| {
        let (release, _holder) = hold(s, || store.try_acquire_authority(&[scope.clone()]).unwrap());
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
        release.send(()).unwrap();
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
    std::thread::scope(|s| {
        let (release, holder) = hold(s, || {
            store.try_acquire_authority(&[shared.clone()]).unwrap()
        });
        // The attempt runs on a different thread inside the scope.
        let scope = store.release_scope();
        assert!(!scope.entered());
        let attempt = |scope: ReleaseScope| {
            std::thread::scope(|t| {
                t.spawn(|| {
                    scope.enter(|| {
                        drop(store.try_acquire_authority(&[own.clone()]).unwrap());
                        store
                            .try_acquire_authority(&[shared.clone()])
                            .err()
                            .unwrap()
                            .code
                    })
                })
                .join()
                .unwrap()
            })
        };
        assert_eq!(attempt(scope.clone()), "authority-busy");
        assert!(scope.entered());
        assert!(scope.refused(), "the guard set refused this attempt");
        let mut wait = scope.busy();
        assert!(!wait.already_released(), "own release counted as foreign");
        let waker = Waker::from(Arc::new(Count(Default::default())));
        assert!(!ready(&mut wait, &waker));
        // A second attempt; the holder releases before the arm.
        let scope = store.release_scope();
        assert_eq!(attempt(scope.clone()), "authority-busy");
        release.send(()).unwrap();
        holder.join().unwrap();
        let wait = scope.busy();
        assert!(wait.already_released(), "gap release lost");
        assert!(block_on(wait, Duration::from_secs(1)));
    });
}

#[test]
fn only_a_refusal_by_a_store_lock_marks_the_scope_refused() {
    let (_dir, store) = store();
    let scope = store.release_scope();
    scope.enter(|| drop(store.try_connection().unwrap()));
    assert!(scope.entered() && !scope.refused());
    let held = store.connection().unwrap();
    // Outside the scope a refusal is not this attempt's.
    assert!(store.try_connection().is_err());
    assert!(!scope.refused());
    scope.enter(|| assert!(store.try_connection().is_err()));
    assert!(scope.refused());
    drop(held);
}
