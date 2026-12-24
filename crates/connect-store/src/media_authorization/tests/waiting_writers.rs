//! A writer that tries and waits to be told must get its turn, although media
//! readers renew their reads all the time. It asks them to let go and keeps
//! asking until its next try has ended.
use super::*;
use crate::{NativeRecoveryWait, Store};
use std::sync::mpsc;

const SOON: Duration = Duration::from_secs(1);

fn open(dir: &tempfile::TempDir) -> Store {
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap();
    store.media_authorization.availability.enable().unwrap();
    store
}
fn person(name: &str) -> AuthorityScope {
    AuthorityScope::identity(name, AuthorityMode::Read).unwrap()
}
fn writes(names: &[&str]) -> Vec<AuthorityScope> {
    names.iter().map(|n| person(n).write_scope()).collect()
}
fn blocked(store: &Store, name: &str) -> bool {
    let control = store.media_authorization.control.lock().unwrap();
    control.blocks(&[person(name)])
}
fn busy<T>(result: Result<T>) {
    assert_eq!(
        result.err().map(|e| e.code).as_deref(),
        Some("authority-busy")
    );
}

/// An audio read of `name` that keeps its lock until its next renewal.
/// `reading` runs while the lock is held and the read is not yet in use.
fn audio(store: &Store, name: &str, reading: impl Fn() + Send + Sync + 'static) -> Handle<Facts> {
    let (locks, scope) = (store.authority.clone(), person(name));
    let owner = Arc::new(AtomicBool::new(true));
    store
        .media_authorization
        .register_with_hints(&[scope.clone()], move || {
            let guards = locks.try_acquire(std::slice::from_ref(&scope))?;
            reading();
            Prepared::new(
                Arc::new(Facts {
                    owner: owner.clone(),
                    revision: 0,
                }),
                guards,
                Instant::now() + Duration::from_secs(5),
            )
        })
        .unwrap()
}

/// The writer comes while an audio read has the lock but is not in use yet.
/// Nobody can ask that read to let go, so it must not come into use.
#[tokio::test]
async fn a_read_that_starts_beside_a_waiting_writer_does_not_keep_the_lock() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let (reading, started) = mpsc::channel();
    let (go_on, gate) = mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    let handle = audio(&store, "caller", move || {
        reading.send(()).unwrap();
        let _ = gate.lock().unwrap().recv_timeout(2 * SOON);
    });
    let mut wake = NativeRecoveryWait::default();
    std::thread::scope(|threads| {
        let refresh = threads.spawn(|| store.media_authorization.try_prepare_current(&handle));
        started.recv().unwrap();
        busy(wake.signal_writer(&store, &writes(&["caller"])));
        assert!(wake.blocked() && blocked(&store, "caller"));
        go_on.send(()).unwrap();
        busy(refresh.join().unwrap());
    });
    assert!(handle.admit().is_err(), "the read came into use");
    tokio::time::timeout(SOON, wake.released()).await.unwrap();
    // Still asked for, until the writer has had its turn.
    assert!(blocked(&store, "caller"));
    let held = wake.signal_writer(&store, &writes(&["caller"])).unwrap();
    drop(held);
    assert!(!blocked(&store, "caller"));
    // Audio reads again at once.
    drop(go_on);
    store
        .media_authorization
        .try_prepare_current(&handle)
        .unwrap();
    assert!(handle.admit().is_ok());
}

#[tokio::test]
async fn a_read_in_use_lets_go_for_a_waiting_writer() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let handle = audio(&store, "caller", || ());
    store
        .media_authorization
        .try_prepare_current(&handle)
        .unwrap();
    let packet = handle.admit().unwrap();
    let mut wake = NativeRecoveryWait::default();
    busy(wake.signal_writer(&store, &writes(&["caller"])));
    assert!(!packet.current(), "the read was not asked to let go");
    drop(packet);
    tokio::time::timeout(SOON, wake.released()).await.unwrap();
    drop(wake.signal_writer(&store, &writes(&["caller"])).unwrap());
}

/// The same for a saved result, whose attempt records what refused it.
#[tokio::test]
async fn a_recorded_writer_stays_asked_for_until_its_next_try_has_ended() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let handle = audio(&store, "caller", || ());
    store
        .media_authorization
        .try_prepare_current(&handle)
        .unwrap();
    let packet = handle.admit().unwrap();
    let write = || store.try_recording_writer(&writes(&["agent", "caller"]));
    let mut wake = NativeRecoveryWait::default();
    busy(wake.recording(write));
    assert!(!packet.current(), "the read was not asked to let go");
    assert!(wake.blocked());
    drop(packet);
    tokio::time::timeout(SOON, wake.released()).await.unwrap();
    // Audio that comes now cannot take the lock before the writer had it.
    busy(store.media_authorization.try_prepare_current(&handle));
    wake.recording(|| {
        // Nor while the next try begins: the old request still stands.
        std::thread::scope(|threads| {
            let audio = threads.spawn(|| store.media_authorization.try_prepare_current(&handle));
            busy(audio.join().unwrap());
        });
        let held = write()?;
        assert!(blocked(&store, "caller"));
        drop(held);
        Ok(())
    })
    .unwrap();
    assert!(!wake.blocked() && !blocked(&store, "caller"));
    // Giving up withdraws the request too.
    let held = store.try_acquire_authority(&[person("caller")]).unwrap();
    busy(wake.recording(write));
    assert!(blocked(&store, "caller"));
    drop(wake);
    assert!(!blocked(&store, "agent") && !blocked(&store, "caller"));
    // Without a recording attempt nobody waits, so nothing stays asked for.
    busy(write());
    assert!(!blocked(&store, "caller"));
    drop(held);
}

/// Each way out takes the requests down. One left behind would keep audio
/// from ever renewing a read.
#[tokio::test]
async fn every_way_out_withdraws_the_requests() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let refused = || {
        let mut wake = NativeRecoveryWait::default();
        busy(wake.signal_writer(&store, &writes(&["agent", "caller"])));
        assert!(blocked(&store, "agent") && blocked(&store, "caller"));
        wake
    };
    let free = |way: &str| {
        for name in ["agent", "caller"] {
            assert!(!blocked(&store, name), "{way} leaves {name} asked for");
        }
        let count = store
            .media_authorization
            .control
            .lock()
            .unwrap()
            .writers
            .len();
        assert_eq!(count, 0, "{way}");
    };
    let held = store.try_acquire_authority(&[person("caller")]).unwrap();

    drop(refused());
    free("giving up");

    let mut wake = refused();
    let late = tokio::time::timeout(Duration::from_millis(20), wake.released()).await;
    assert!(late.is_err());
    assert!(blocked(&store, "caller"));
    drop(wake);
    free("a deadline");

    let mut wake = refused();
    let waiting = tokio::spawn(async move { wake.released().await });
    tokio::task::yield_now().await;
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    free("a cancelled wait");

    let mut wake = refused();
    let too_many = vec![person("caller").write_scope(); 2000];
    let error = wake.signal_writer(&store, &too_many).err().unwrap();
    assert_eq!(error.code, "capacity-exceeded");
    assert!(!wake.blocked());
    free("another error");

    let mut wake = refused();
    drop(held);
    let done = wake
        .signal_writer(&store, &writes(&["agent", "caller"]))
        .unwrap();
    assert!(blocked(&store, "caller"), "the writer has the lock");
    drop(done);
    free("success");
}

/// Two writers want the same two people while audio reads one of them. While
/// they wait they hold no lock, so neither can stop the other.
#[tokio::test]
async fn waiting_writers_hold_nothing_and_do_not_stop_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let read = store.try_acquire_authority(&[person("caller")]).unwrap();
    let mut first = NativeRecoveryWait::default();
    let mut second = NativeRecoveryWait::default();
    busy(first.signal_writer(&store, &writes(&["agent", "caller"])));
    busy(second.signal_writer(&store, &writes(&["caller", "agent"])));
    // Everything that they do not wait for is free, for a writer as well.
    drop(store.try_acquire_authority(&writes(&["agent"])).unwrap());
    drop(store.try_acquire_authority(&[person("caller")]).unwrap());
    drop(read);
    for wake in [&mut second, &mut first] {
        tokio::time::timeout(SOON, wake.released()).await.unwrap();
        drop(
            wake.signal_writer(&store, &writes(&["agent", "caller"]))
                .unwrap(),
        );
    }
    assert!(!blocked(&store, "agent") && !blocked(&store, "caller"));
}

/// An AI voice that wants to read beside a waiting key press parks once until
/// the press has had its turn. It must not be told that something is free
/// while the press still asks, or it would try again and again.
#[tokio::test]
async fn an_assistant_read_waits_once_for_a_waiting_writer() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let held = store.try_acquire_authority(&[person("caller")]).unwrap();
    let mut press = NativeRecoveryWait::default();
    busy(press.signal_writer(&store, &writes(&["caller"])));
    let read = || {
        let guards = store.try_acquire_authority(&[person("caller")])?;
        store.media_authorization.watch_assistant(&guards)
    };
    let (refused, mut turn) = Store::assistant_attempt(read);
    busy(refused);
    assert!(turn.blocked());
    // Others come and go, and the lock itself becomes free.
    drop(store.try_acquire_authority(&writes(&["agent"])).unwrap());
    drop(held);
    let early = tokio::time::timeout(Duration::from_millis(50), turn.released()).await;
    assert!(early.is_err(), "woken while the key press still asks");

    drop(press.signal_writer(&store, &writes(&["caller"])).unwrap());
    tokio::time::timeout(SOON, turn.released()).await.unwrap();
    let (granted, turn) = Store::assistant_attempt(read);
    drop(granted.unwrap());
    assert!(!turn.blocked());
}
