use super::*;
use connect_store::{AuthorityMode, AuthorityScope, Store};
use tokio::time::Instant;

fn runtime() -> (tempfile::TempDir, Arc<Store>, Arc<Runtime>) {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::initialize(&temp.path().join("state.sqlite3"), Default::default()).unwrap(),
    );
    let runtime = Runtime::new(store.clone()).unwrap();
    (temp, store, runtime)
}
fn watcher<'a>(
    runtime: &'a Runtime,
    ended: impl Future<Output = ()> + Send + 'static,
) -> CallChanges<'a> {
    CallChanges::new(runtime, &SessionId::from_string("unit-call"), ended)
}
async fn wakes(changes: &mut CallChanges<'_>, open: Open, cause: &str) {
    tokio::time::timeout(Duration::from_secs(2), changes.changed(open))
        .await
        .unwrap_or_else(|_| panic!("{cause} did not wake the call's watcher"));
}
async fn sleeps(changes: &mut CallChanges<'_>, open: Open, cause: &str) {
    let changed = changes.changed(open);
    tokio::pin!(changed);
    for _ in 0..64 {
        tokio::select! { biased;
            _ = &mut changed => panic!("{cause} woke the call's watcher"),
            _ = tokio::task::yield_now() => {}
        }
    }
}
fn commit(store: &Store, name: &str) {
    store.create_identity(name).unwrap();
}

#[tokio::test]
async fn an_ended_dialog_wakes_the_watcher_even_when_it_ended_first() {
    let (_temp, _store, runtime) = runtime();
    let gone = CancellationToken::new();
    let mut changes = watcher(&runtime, gone.clone().cancelled_owned());
    changes.arm().unwrap();
    sleeps(&mut changes, Open::default(), "a live dialog").await;
    // Between the turn's read and the wait.
    gone.cancel();
    wakes(&mut changes, Open::default(), "the dialog's end").await;
}

#[tokio::test]
async fn a_commit_during_the_turn_or_the_wait_wakes_the_watcher() {
    let (_temp, store, runtime) = runtime();
    let mut changes = watcher(&runtime, std::future::pending());
    commit(&store, "before");
    changes.arm().unwrap();
    sleeps(
        &mut changes,
        Open::default(),
        "a commit the turn already saw",
    )
    .await;
    commit(&store, "during");
    wakes(&mut changes, Open::default(), "a commit during the turn").await;
    changes.arm().unwrap();
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    let late = store.clone();
    let writer = std::thread::spawn(move || {
        rx.recv().unwrap();
        commit(&late, "waiting");
    });
    tx.send(()).unwrap();
    wakes(&mut changes, Open::default(), "a commit during the wait").await;
    writer.join().unwrap();
}

#[tokio::test]
async fn a_refused_turn_wakes_at_the_release_of_the_lock_that_refused_it() {
    let (_temp, store, runtime) = runtime();
    let scope = |mode| AuthorityScope::identity("refusing", mode).unwrap();
    for early in [true, false] {
        let mut changes = watcher(&runtime, std::future::pending());
        let held = store
            .try_acquire_authority(&[scope(AuthorityMode::Write)])
            .unwrap();
        changes.arm().unwrap();
        let refused = changes
            .turn(async {
                store
                    .try_acquire_authority(&[scope(AuthorityMode::Read)])
                    .is_err()
            })
            .await;
        assert!(refused);
        let open = || Open {
            busy: true,
            ..Default::default()
        };
        let mut held = Some(held);
        // Another thread releases: an attempt's own releases never count.
        let mut release = || {
            let held = held.take();
            std::thread::scope(|s| {
                s.spawn(move || drop(held));
            });
        };
        if early {
            release();
            wakes(&mut changes, open(), "an early release").await;
        } else {
            let changed = changes.changed(open());
            tokio::pin!(changed);
            for _ in 0..8 {
                tokio::select! { biased;
                    _ = &mut changed => panic!("woke while the lock was held"),
                    _ = tokio::task::yield_now() => {}
                }
            }
            release();
            tokio::time::timeout(Duration::from_secs(2), changed)
                .await
                .expect("the release wakes the watcher");
        }
    }
}

#[tokio::test]
async fn a_selection_change_since_arming_is_not_lost() {
    let clock = Arc::new(SelectionChangeSignal::default());
    let seen = clock.generation();
    clock.notify_waiters();
    tokio::time::timeout(
        Duration::from_secs(2),
        selection(Some((clock.clone(), seen))),
    )
    .await
    .expect("an earlier change");
    let waiting = selection(Some((clock.clone(), clock.generation())));
    tokio::pin!(waiting);
    tokio::select! { biased;
        _ = &mut waiting => panic!("woke without a change"),
        _ = tokio::task::yield_now() => {}
    }
    clock.notify_waiters();
    tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("a change during the wait");
}

#[tokio::test]
async fn a_publication_wakes_the_watcher() {
    let (_temp, _store, runtime) = runtime();
    let mut changes = watcher(&runtime, std::future::pending());
    changes.arm().unwrap();
    let published = CancellationToken::new();
    let open = Open {
        publication: Some(Box::pin(published.clone().cancelled_owned())),
        ..Default::default()
    };
    published.cancel();
    wakes(&mut changes, open, "the publication").await;
}

/// The one timer is a known expiry. With none, an idle call never wakes.
#[tokio::test(start_paused = true)]
async fn only_a_known_expiry_wakes_an_idle_watcher_by_time() {
    let (_temp, _store, runtime) = runtime();
    let mut changes = watcher(&runtime, std::future::pending());
    changes.arm().unwrap();
    let idle = tokio::time::timeout(Duration::from_secs(3600), changes.changed(Open::default()));
    assert!(idle.await.is_err(), "an idle call woke by itself");
    let mut open = Open::default();
    open.until(chrono::Utc::now().timestamp() + 90);
    open.until(chrono::Utc::now().timestamp() + 30);
    let start = Instant::now();
    changes.changed(open).await;
    let waited = start.elapsed();
    assert!(
        waited > Duration::from_secs(28) && waited <= Duration::from_secs(30),
        "{waited:?}"
    );
    // One already reached is not a wake: the turn read past it.
    let mut open = Open::default();
    open.until(chrono::Utc::now().timestamp() - 1);
    let idle = tokio::time::timeout(Duration::from_secs(3600), changes.changed(open));
    assert!(idle.await.is_err(), "a past expiry spun the watcher");
}

/// A Store call on another thread, retried in the same turn under a scope of
/// its own: the wait belongs to the attempt that failed, not to an earlier one.
#[tokio::test]
async fn a_failed_recording_wakes_at_the_release_that_refused_that_attempt() {
    let (_temp, store, runtime) = runtime();
    let scope = |mode| AuthorityScope::identity("recording", mode).unwrap();
    for early in [true, false] {
        let mut changes = watcher(&runtime, std::future::pending());
        changes.arm().unwrap();
        // The first recording of this turn succeeds.
        let first = store.release_scope();
        first.enter(|| {
            store
                .try_acquire_authority(&[scope(AuthorityMode::Read)])
                .map(drop)
                .unwrap()
        });
        let held = store
            .try_acquire_authority(&[scope(AuthorityMode::Write)])
            .unwrap();
        let second = store.release_scope();
        let (attempt, other) = (second.clone(), store.clone());
        let wanted = scope(AuthorityMode::Read);
        let refused = std::thread::spawn(move || {
            attempt.enter(|| other.try_acquire_authority(&[wanted]).is_err())
        });
        assert!(refused.join().unwrap());
        let open = Open {
            recording: Some(second),
            ..Default::default()
        };
        let mut held = Some(held);
        let mut release = || {
            let held = held.take();
            std::thread::scope(|s| {
                s.spawn(move || drop(held));
            });
        };
        if early {
            release();
            wakes(&mut changes, open, "an early release").await;
            continue;
        }
        let changed = changes.changed(open);
        tokio::pin!(changed);
        for _ in 0..8 {
            tokio::select! { biased;
                _ = &mut changed => panic!("woke while the lock was held"),
                _ = tokio::task::yield_now() => {}
            }
        }
        release();
        tokio::time::timeout(Duration::from_secs(2), changed)
            .await
            .expect("the release wakes the watcher");
    }
}

/// A change of the call's media selection wakes the watcher, also one made
/// after the watcher armed and before it waited.
#[tokio::test]
async fn a_selection_change_wakes_the_watcher() {
    let (_temp, _store, runtime) = runtime();
    for early in [true, false] {
        let mut changes = watcher(&runtime, std::future::pending());
        let clock = Arc::new(SelectionChangeSignal::default());
        changes.selection = Some((clock.clone(), 0));
        changes.arm().unwrap();
        if early {
            clock.notify_waiters();
            wakes(&mut changes, Open::default(), "an early selection change").await;
            continue;
        }
        sleeps(&mut changes, Open::default(), "an unchanged selection").await;
        clock.notify_waiters();
        wakes(&mut changes, Open::default(), "a selection change").await;
    }
}

/// A recording that lost its BEGIN to a Session journal turn wakes the
/// watcher when that turn ends, and only then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recording_lost_to_a_journal_turn_wakes_at_the_end_of_that_turn() {
    let (_temp, store, runtime) = runtime();
    // The runtime has bound its own Session writer.
    let writer = runtime.durable.clone();
    let (entered, running) = tokio::sync::oneshot::channel();
    let (release, hold) = std::sync::mpsc::channel::<()>();
    let job = writer
        .try_write(move |_| {
            entered.send(()).unwrap();
            hold.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(())
        })
        .unwrap();
    running.await.unwrap();
    let mut changes = watcher(&runtime, std::future::pending());
    changes.arm().unwrap();
    let mut turn = connect_store::NativeRecoveryWait::default();
    let refused = turn.recording(|| store.begin_recording_for_test());
    assert_eq!(refused.unwrap_err().code, "authority-busy");
    assert!(turn.blocked());
    let open = Open {
        journal_turn: Some(turn),
        ..Default::default()
    };
    sleeps(&mut changes, open, "a journal turn still running").await;
    let mut turn = connect_store::NativeRecoveryWait::default();
    assert!(turn
        .recording(|| store.begin_recording_for_test())
        .is_err_and(|error| error.code == "authority-busy"));
    release.send(()).unwrap();
    assert!(job.wait().await.is_ok());
    let open = Open {
        journal_turn: Some(turn),
        ..Default::default()
    };
    wakes(&mut changes, open, "the end of the journal turn").await;
}
