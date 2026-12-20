//! OPS-010: `MovementWait::changed` must not lose another holder's release
//! between a busy attempt and the park, nor wake on the attempt's own.
use super::{store_call, MovementWait, Runtime};
use connect_store::{AuthorityMode, AuthorityScope};
use std::sync::{mpsc, Arc};
use std::time::Duration;

fn fixture() -> (tempfile::TempDir, Arc<connect_store::Store>, Arc<Runtime>) {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        connect_store::Store::initialize(&directory.path().join("state.sqlite3"), Default::default())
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
    let busy = events.turn(store_call(move || attempt(&attempt_store))).await;
    assert_eq!(busy.unwrap_err().code, "authority-busy");
    assert!(
        tokio::time::timeout(Duration::from_millis(60), events.changed(true))
            .await
            .is_err(),
        "a blocking attempt's own releases woke its retry"
    );

    events.arm().unwrap();
    let attempt_store = store.clone();
    let busy = events.turn(store_call(move || attempt(&attempt_store))).await;
    assert_eq!(busy.unwrap_err().code, "authority-busy");
    holder.release();
    tokio::time::timeout(Duration::from_secs(2), events.changed(true))
        .await
        .expect("a release before the park was lost");
}
