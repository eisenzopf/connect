//! OPS-010: `MovementWait::changed` must not lose another holder's release
//! between a busy attempt and the park, nor wake on the attempt's own.
use super::{store_call, MovementWait, Runtime};
use connect_store::{AuthorityMode, AuthorityScope};
use std::sync::{mpsc, Arc};
use std::time::Duration;

fn fixture() -> (tempfile::TempDir, Arc<connect_store::Store>, Arc<Runtime>) {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        connect_store::Store::initialize(
            &directory.path().join("state.sqlite3"),
            Default::default(),
        )
        .unwrap(),
    );
    let runtime = Runtime::new(store.clone()).unwrap();
    (directory, store, runtime)
}
fn scope(name: &str) -> AuthorityScope {
    AuthorityScope::identity(name, AuthorityMode::Write).unwrap()
}
/// Another holder keeps `name` until told to release; joins on release.
struct Holder {
    release: mpsc::Sender<()>,
    done: std::thread::JoinHandle<()>,
}
fn hold(store: &Arc<connect_store::Store>, name: &str) -> Holder {
    let (held_tx, held_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let (store, name) = (store.clone(), name.to_owned());
    let done = std::thread::spawn(move || {
        let guard = store.try_acquire_authority(&[scope(&name)]).unwrap();
        held_tx.send(()).unwrap();
        let _ = release_rx.recv();
        drop(guard);
    });
    held_rx.recv().unwrap();
    Holder { release, done }
}
impl Holder {
    fn release(self) {
        self.release.send(()).unwrap();
        self.done.join().unwrap();
    }
}
/// One attempt that takes and drops its own guard, then refuses busy.
fn attempt(store: &connect_store::Store) -> connect_protocol::Result<()> {
    drop(store.try_acquire_authority(&[scope("own")])?);
    store.try_acquire_authority(&[scope("shared")]).map(drop)
}

#[tokio::test]
async fn a_release_between_the_busy_attempt_and_the_park_wakes_it() {
    let (_directory, store, _runtime) = fixture();
    let mut events = MovementWait::new(&store);
    let holder = hold(&store, "shared");

    // Contention parks: the attempt's own releases never wake it.
    events.arm().unwrap();
    let busy = events.turn_sync(|| attempt(&store));
    assert_eq!(busy.unwrap_err().code, "authority-busy");
    assert!(
        tokio::time::timeout(Duration::from_millis(60), events.changed(true))
            .await
            .is_err(),
        "own guard releases or a recheck timer woke the parked attempt"
    );

    // The other holder releases after this refusal but before the park.
    events.arm().unwrap();
    let busy = events.turn_sync(|| attempt(&store));
    assert_eq!(busy.unwrap_err().code, "authority-busy");
    holder.release();
    let began = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(2), events.changed(true))
        .await
        .expect("a release before the park was lost");
    assert!(began.elapsed() < Duration::from_secs(1));
    assert!(events.turn_sync(|| attempt(&store)).is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_attempts_count_their_own_releases_and_keep_a_gap_release() {
    let (_directory, store, _runtime) = fixture();
    let mut events = MovementWait::new(&store);
    let holder = hold(&store, "shared");

    events.arm().unwrap();
    let attempt_store = store.clone();
    let busy = events
        .turn(store_call(move || attempt(&attempt_store)))
        .await;
    assert_eq!(busy.unwrap_err().code, "authority-busy");
    assert!(
        tokio::time::timeout(Duration::from_millis(60), events.changed(true))
            .await
            .is_err(),
        "a blocking attempt's own releases woke its retry"
    );

    events.arm().unwrap();
    let attempt_store = store.clone();
    let busy = events
        .turn(store_call(move || attempt(&attempt_store)))
        .await;
    assert_eq!(busy.unwrap_err().code, "authority-busy");
    holder.release();
    tokio::time::timeout(Duration::from_secs(2), events.changed(true))
        .await
        .expect("a release before the park was lost");
}

/// SQLite busy from another connection notifies nobody in this process. The
/// original contract is one fresh lookup, then a park until a real event.
#[tokio::test]
async fn a_refusal_without_a_release_owner_keeps_one_fresh_lookup() {
    let (_directory, store, _runtime) = fixture();
    let mut events = MovementWait::new(&store);
    let refused = || -> connect_protocol::Result<()> {
        drop(store.try_acquire_authority(&[scope("own")])?);
        Err(connect_protocol::Error::storage())
    };
    for _ in 0..2 {
        events.arm().unwrap();
        assert!(events.turn_sync(refused).is_err());
        tokio::time::timeout(Duration::from_secs(2), events.changed(true))
            .await
            .expect("an unowned refusal lost its fresh lookup");
        events.arm().unwrap();
        assert!(events.turn_sync(refused).is_err());
        let mut parked = std::pin::pin!(events.changed(true));
        assert!(
            tokio::time::timeout(Duration::from_millis(60), parked.as_mut())
                .await
                .is_err(),
            "an unowned refusal spins"
        );
        hold(&store, "shared").release();
        tokio::time::timeout(Duration::from_secs(2), parked)
            .await
            .expect("another holder's release was lost");
    }
}

/// A turn can admit a read that the caller then drops because the facts do
/// not fit yet. That drop is the caller's own and must not spin the wait.
#[tokio::test]
async fn a_read_dropped_after_its_turn_does_not_wake_the_wait() {
    let (_directory, store, _runtime) = fixture();
    let mut events = MovementWait::new(&store);
    let mut parked = 0;
    for _ in 0..4 {
        events.arm().unwrap();
        let read = events.turn_sync(|| store.try_acquire_authority(&[scope("own")]));
        drop(read.unwrap());
        if tokio::time::timeout(Duration::from_millis(40), events.changed(true))
            .await
            .is_err()
        {
            parked += 1;
        }
    }
    assert!(parked >= 2, "the wait spun on its own dropped read");
}

fn later() -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_secs(30)
}

/// The Store gives up on a lock after two seconds. A reader that others wait
/// for does not: its holder's release answers it, however late.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_others_wait_for_outlasts_the_wait_limit_of_the_store() {
    let (_directory, store, runtime) = fixture();
    let holder = hold(&store, "shared");
    let mut read = std::pin::pin!(super::answered(&store, &runtime.stop, later(), || {
        let store = store.clone();
        store_call(move || {
            let wait = connect_store::AuthorityWait::new(Duration::from_millis(50));
            store.acquire_authority(&[scope("shared")], &wait).map(drop)
        })
    }));
    let limits = Duration::from_millis(400);
    assert!(tokio::time::timeout(limits, read.as_mut()).await.is_err());
    holder.release();
    let answer = tokio::time::timeout(Duration::from_secs(2), read).await;
    answer
        .expect("the holder's release was lost")
        .expect("the lock was free");
}

#[tokio::test]
async fn a_failed_read_repeats_once_and_then_waits_for_a_commit() {
    let (_directory, store, runtime) = fixture();
    let person = store.create_identity("commit").unwrap();
    let expiry = chrono::Utc::now().timestamp() + 60;
    let operator = connect_store::Scope::operator();
    let key = store.issue(&person.id, operator, expiry).unwrap();
    let actor = store.authenticate(&key.token).unwrap();
    let calls = std::cell::Cell::new(0);
    let mut read = std::pin::pin!(super::answered(&store, &runtime.stop, later(), || {
        calls.set(calls.get() + 1);
        std::future::ready(match calls.get() {
            1..=2 => Err(connect_protocol::Error::storage()),
            n => Ok(n),
        })
    }));
    let quiet = Duration::from_millis(60);
    assert!(tokio::time::timeout(quiet, read.as_mut()).await.is_err());
    assert_eq!(calls.get(), 2);
    // Another reader's lock says nothing about storage.
    hold(&store, "shared").release();
    assert!(tokio::time::timeout(quiet, read.as_mut()).await.is_err());
    assert_eq!(calls.get(), 2);
    store.revoke(&actor, &key.id).unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(2), read).await;
    assert_eq!(answer.expect("the commit was lost").unwrap(), 3);
}

#[tokio::test]
async fn a_refusal_or_a_stopping_server_ends_the_wait_at_once() {
    let (_directory, store, runtime) = fixture();
    let refused = super::answered(&store, &runtime.stop, later(), || {
        std::future::ready(Err::<(), _>(connect_protocol::Error::forbidden()))
    });
    assert_eq!(refused.await.unwrap_err().code, "forbidden");
    let mut read = std::pin::pin!(super::answered(&store, &runtime.stop, later(), || {
        std::future::ready(Err::<(), _>(connect_protocol::Error::storage()))
    }));
    let quiet = Duration::from_millis(60);
    assert!(tokio::time::timeout(quiet, read.as_mut()).await.is_err());
    runtime.stop.cancel();
    let answer = tokio::time::timeout(Duration::from_secs(2), read).await;
    assert!(answer.expect("the stop was lost").is_err());
}

/// On a quiet server no commit follows a short fault, and nobody may ask.
#[tokio::test(start_paused = true)]
async fn a_failed_read_that_nothing_repeats_ends_at_its_limit() {
    let (_directory, store, runtime) = fixture();
    for code in ["storage-unavailable", "authority-busy"] {
        let until = later();
        let calls = std::cell::Cell::new(0);
        let read = super::answered(&store, &runtime.stop, until, || {
            calls.set(calls.get() + 1);
            std::future::ready(Err::<(), _>(connect_protocol::Error::new(code, "fault")))
        });
        assert_eq!(read.await.unwrap_err().code, code);
        assert_eq!(tokio::time::Instant::now(), until);
        assert_eq!(calls.get(), 2);
    }
}
