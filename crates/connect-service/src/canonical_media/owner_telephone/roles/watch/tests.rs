use super::*;
use std::{
    pin::pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Wake, Waker},
};
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Awoke(AtomicBool);
impl Wake for Awoke {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[tokio::test(start_paused = true)]
async fn release_after_old_retry_budget_projects_only_the_still_live_direction() {
    let scope = Arc::new(Mutex::new(()));
    let held = scope.clone().lock_owned().await;
    let veto = CancellationToken::new();
    let live = CancellationToken::new();
    let attempts = std::cell::Cell::new(0);
    let mut retained = pin!(serialized(scope.clone(), live.cancelled(), async {
        assert!(scope.try_lock().is_err());
        attempts.set(attempts.get() + 1);
    }));
    let mut revoked = pin!(serialized(scope.clone(), veto.cancelled(), async {
        panic!("a revoked waiter projected after release");
    }));
    let ready = Arc::new(Awoke::default());
    let stopped = Arc::new(Awoke::default());
    let on_release = Waker::from(ready.clone());
    let on_veto = Waker::from(stopped.clone());
    assert!(retained
        .as_mut()
        .poll(&mut Context::from_waker(&on_release))
        .is_pending());
    assert!(revoked
        .as_mut()
        .poll(&mut Context::from_waker(&on_veto))
        .is_pending());
    // Hold beyond the former 8+16+...+1024 ms retry budget. Neither waiter
    // needs another role notification in order to make progress on release.
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(attempts.get(), 0);
    assert!(!ready.0.load(Ordering::Acquire) && !stopped.0.load(Ordering::Acquire));
    veto.cancel();
    assert!(stopped.0.load(Ordering::Acquire));
    assert!(!ready.0.load(Ordering::Acquire));
    drop(held);
    assert!(ready.0.load(Ordering::Acquire));
    let (retained, revoked) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(retained, revoked)
    })
    .await
    .unwrap();
    assert!(retained.is_some() && revoked.is_none());
    assert_eq!(attempts.get(), 1);
    assert!(scope.try_lock().is_ok());
}

#[test]
fn dormant_watch_does_not_embed_a_projection_per_direction() {
    fn bytes<F: Future>(_: impl FnOnce(&'static Arc<Line>) -> F) -> usize {
        std::mem::size_of::<F>()
    }
    let dormant = bytes(follow);
    let active = bytes(|line| async move {
        let role = line.membership.telephone_role(true).unwrap();
        reissue(line, true, &role).await
    });
    eprintln!("dormant watcher {dormant} bytes, active projection {active} bytes");
    assert!(dormant < 1024 && dormant < active);
}

/// A contended projection repeats at the release that refused it, or when a
/// full role-scope registry gets room, also when that came before the wait.
#[tokio::test]
async fn a_contended_projection_repeats_at_its_release_and_keeps_an_early_one() {
    use connect_store::{AuthorityMode, AuthorityScope, Store};
    let temp = tempfile::tempdir().unwrap();
    let store = Store::initialize(&temp.path().join("state.sqlite3"), Default::default()).unwrap();
    let scope = |mode| AuthorityScope::identity("projection", mode).unwrap();
    for (full, early) in [(false, false), (false, true), (true, false), (true, true)] {
        let vacated = Notify::new();
        let lock = (!full).then(|| {
            store
                .try_acquire_authority(&[scope(AuthorityMode::Write)])
                .unwrap()
        });
        let held = std::cell::RefCell::new(lock);
        let room = std::cell::Cell::new(false);
        let release = || {
            if full {
                room.set(true);
                vacated.notify_waiters();
            } else {
                // Another thread releases: an attempt's own never count.
                let lock = held.borrow_mut().take();
                std::thread::scope(|s| {
                    s.spawn(move || drop(lock));
                });
            }
        };
        let attempts = std::cell::Cell::new(0);
        let attempt = || async {
            attempts.set(attempts.get() + 1);
            let refused = if full {
                !room.get()
            } else {
                store
                    .try_acquire_authority(&[scope(AuthorityMode::Read)])
                    .is_err()
            };
            if early && refused {
                release();
            }
            if refused {
                Next::Contended
            } else {
                Next::WaitForRole
            }
        };
        let mut settled = pin!(settle(&store, &vacated, std::future::pending(), attempt));
        if !early {
            for _ in 0..8 {
                tokio::select! { biased;
                    _ = &mut settled => panic!("projected through a refusal"),
                    _ = tokio::task::yield_now() => {}
                }
            }
            let before = attempts.get();
            assert!(before <= 2, "{before} attempts without a release");
            release();
        }
        let action = tokio::time::timeout(Duration::from_secs(2), settled)
            .await
            .unwrap_or_else(|_| panic!("full={full} early={early}: the release was lost"));
        assert!(matches!(action, Next::WaitForRole));
    }
}

#[tokio::test]
async fn a_new_role_ends_a_contended_projection() {
    let temp = tempfile::tempdir().unwrap();
    let store =
        connect_store::Store::initialize(&temp.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let revoked = CancellationToken::new();
    let vacated = Notify::new();
    let mut settled = pin!(settle(&store, &vacated, revoked.cancelled(), || async {
        Next::Contended
    }));
    for _ in 0..8 {
        tokio::select! { biased;
            _ = &mut settled => panic!("ended without a new role"),
            _ = tokio::task::yield_now() => {}
        }
    }
    revoked.cancel();
    let action = tokio::time::timeout(Duration::from_secs(1), settled)
        .await
        .expect("the new role ends it");
    assert!(matches!(action, Next::Refresh));
}
