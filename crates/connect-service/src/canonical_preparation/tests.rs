use super::*;
use connect_store::{AuthorityMode, AuthorityScope, Store};

fn store() -> (tempfile::TempDir, Store) {
    let temp = tempfile::tempdir().unwrap();
    let store = Store::initialize(&temp.path().join("state.sqlite3"), Default::default()).unwrap();
    (temp, store)
}

/// Each cause that can make the endpoint ready repeats the attempt, also when
/// it came after the attempt failed and before the wait began.
#[tokio::test]
async fn each_cause_of_readiness_repeats_the_attempt_and_an_early_one_is_kept() {
    let (_temp, store) = store();
    let registry = crate::store_commits::StoreCommits::default();
    let scope = |mode| AuthorityScope::identity("preparing", mode).unwrap();
    for cause in ["commit", "selection", "publication", "release"] {
        for early in [true, false] {
            let clock = Arc::new(SelectionChangeSignal::default());
            let published = CancellationToken::new();
            let held = std::cell::RefCell::new((cause == "release").then(|| {
                store
                    .try_acquire_authority(&[scope(AuthorityMode::Write)])
                    .unwrap()
            }));
            let ready = std::cell::Cell::new(false);
            let happen = || {
                ready.set(true);
                match cause {
                    "commit" => {
                        store.create_identity(&format!("commit-{early}")).unwrap();
                    }
                    "selection" => clock.notify_waiters(),
                    "publication" => published.cancel(),
                    _ => {
                        // The holder is another thread.
                        let held = held.borrow_mut().take();
                        std::thread::scope(|s| {
                            s.spawn(move || drop(held));
                        });
                    }
                }
            };
            let attempts = std::cell::Cell::new(0);
            let result = prepared(
                &store,
                registry.waiter(&store),
                std::future::pending(),
                || {
                    attempts.set(attempts.get() + 1);
                    let waiting = Waiting {
                        selection: Some((clock.clone(), clock.generation())),
                        publication: Some(Box::pin(published.clone().cancelled_owned())),
                    };
                    if ready.get() {
                        return Ok(());
                    }
                    if cause == "release" {
                        assert!(store
                            .try_acquire_authority(&[scope(AuthorityMode::Read)])
                            .is_err());
                    }
                    if early {
                        happen();
                    }
                    Err(waiting)
                },
            );
            tokio::pin!(result);
            if !early {
                for _ in 0..8 {
                    tokio::select! { biased;
                        _ = &mut result => panic!("{cause}: prepared before it was ready"),
                        _ = tokio::task::yield_now() => {}
                    }
                }
                assert!(attempts.get() <= 2, "{cause}: {} attempts", attempts.get());
                happen();
            }
            let result = tokio::time::timeout(Duration::from_secs(2), result).await;
            assert_eq!(result, Ok(Some(())), "{cause}, early {early}: not repeated");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_endpoint_that_is_never_ready_waits_for_its_end_without_retrying() {
    let (_temp, store) = store();
    let registry = crate::store_commits::StoreCommits::default();
    let attempts = std::cell::Cell::new(0);
    let ended = tokio::time::sleep(Duration::from_secs(30));
    let result = prepared(
        &store,
        registry.waiter(&store),
        ended,
        || -> Result<(), _> {
            attempts.set(attempts.get() + 1);
            Err(Waiting::default())
        },
    );
    assert_eq!(result.await, None);
    assert!(attempts.get() <= 2, "{} attempts", attempts.get());
}
