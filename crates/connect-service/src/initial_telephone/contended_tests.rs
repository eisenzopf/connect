use super::*;
use connect_store::{AuthorityMode, AuthorityScope, Store};

fn store() -> (tempfile::TempDir, Store) {
    let temp = tempfile::tempdir().unwrap();
    let store = Store::initialize(&temp.path().join("state.sqlite3"), Default::default()).unwrap();
    (temp, store)
}
fn scope(mode: AuthorityMode) -> AuthorityScope {
    AuthorityScope::identity("contended", mode).unwrap()
}
fn later() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(5)
}

#[tokio::test]
async fn a_contended_step_repeats_at_the_release_and_keeps_an_early_one() {
    let (_temp, store) = store();
    let (stop, cancel) = (CancellationToken::new(), CancellationToken::new());
    for early in [true, false] {
        let holder = store
            .try_acquire_authority(&[scope(AuthorityMode::Write)])
            .unwrap();
        let held = std::cell::RefCell::new(Some(holder));
        // Another thread releases: an attempt's own releases never count.
        let release = || {
            let holder = held.borrow_mut().take();
            std::thread::scope(|s| {
                s.spawn(move || drop(holder));
            });
        };
        let attempts = std::cell::Cell::new(0);
        let step = contended(&store, [&stop, &cancel], later(), || {
            attempts.set(attempts.get() + 1);
            let result = store
                .try_acquire_authority(&[scope(AuthorityMode::Read)])
                .map(drop);
            if early {
                // After the refusal and before the wait.
                release();
            }
            result
        });
        tokio::pin!(step);
        if !early {
            for _ in 0..8 {
                tokio::select! { biased;
                    _ = &mut step => panic!("the step passed a held lock"),
                    _ = tokio::task::yield_now() => {}
                }
            }
            assert_eq!(attempts.get(), 1, "the step repeated without a release");
            release();
        }
        tokio::time::timeout(Duration::from_secs(2), step)
            .await
            .expect("the release wakes the step")
            .unwrap();
        assert_eq!(attempts.get(), 2);
    }
}

#[tokio::test]
async fn unavailable_storage_ends_the_step_after_one_attempt() {
    let (_temp, store) = store();
    let (stop, cancel) = (CancellationToken::new(), CancellationToken::new());
    let mut attempts = 0;
    let error = contended::<()>(&store, [&stop, &cancel], later(), || {
        attempts += 1;
        Err(Error::storage())
    })
    .await
    .unwrap_err();
    assert_eq!((error.code.as_str(), attempts), ("storage-unavailable", 1));
}

#[tokio::test]
async fn a_contended_step_ends_at_its_deadline_or_cancellation() {
    let (_temp, store) = store();
    let _held = store
        .try_acquire_authority(&[scope(AuthorityMode::Write)])
        .unwrap();
    let (stop, cancel) = (CancellationToken::new(), CancellationToken::new());
    let mut step = || {
        store
            .try_acquire_authority(&[scope(AuthorityMode::Read)])
            .map(drop)
    };
    let soon = tokio::time::Instant::now() + Duration::from_millis(50);
    let error = contended(&store, [&stop, &cancel], soon, &mut step)
        .await
        .unwrap_err();
    assert_eq!(error.code, "authority-busy");
    cancel.cancel();
    let error = contended(&store, [&stop, &cancel], later(), &mut step)
        .await
        .unwrap_err();
    assert_eq!(error.code, "forbidden");
}

#[tokio::test(start_paused = true)]
async fn an_admitted_call_gets_one_last_recording_attempt_at_its_deadline() {
    let deadline = later();
    let mut attempts = LastAttempt::new(deadline);
    assert!(attempts.next(std::future::ready(())).await);
    assert!(tokio::time::Instant::now() < deadline);
    // Nothing signals, so the deadline itself makes the last attempt.
    assert!(attempts.next(std::future::pending()).await);
    assert_eq!(tokio::time::Instant::now(), deadline);
    assert!(!attempts.next(std::future::ready(())).await);
}
