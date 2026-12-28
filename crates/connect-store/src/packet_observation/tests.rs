use super::*;
use std::sync::Barrier;
struct Fixture {
    pool: Observers,
    path: PathBuf,
    _writer: Connection,
    _dir: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let writer = Connection::open(&path).unwrap();
        writer
            .execute_batch(
                "PRAGMA journal_mode=WAL; CREATE TABLE marker(value); INSERT INTO marker VALUES(7)",
            )
            .unwrap();
        Self {
            pool: Observers::new(Database::file(&path)).unwrap(),
            path,
            _writer: writer,
            _dir: dir,
        }
    }
}
fn value(c: &Connection) -> i64 {
    c.query_row("SELECT value FROM marker", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn metadata_contention_arms_only_the_original_pool_unlock() {
    use std::{future::Future, pin::pin, task::Context};

    let f = Fixture::new();
    let physical = f.pool.scope().unwrap();
    let owner = &f.pool.0.ownership;
    let before = owner.state_released.seen();
    drop(f.pool.observe().unwrap());
    assert_eq!(owner.state_released.seen(), before);

    // An observation attempt can lose to the short ownership lock before
    // it acquires a SQL slot. Neither a slot release nor a scope hint counts.
    let holder = owner.lock_state().unwrap();
    let (result, mut wait) = Store::contended_attempt(|| f.pool.observe());
    assert!(matches!(result, Err(e) if e.code == "authority-busy"));
    assert!(wait.blocked());
    {
        let mut release = pin!(wait.released());
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(release.as_mut().poll(&mut cx).is_pending());
        owner.claim_released.notify();
        owner.changed.notify();
        assert!(release.as_mut().poll(&mut cx).is_pending());
        drop(holder);
        assert!(release.as_mut().poll(&mut cx).is_ready());
    }
    assert!(!wait.blocked());
    let observed = f.pool.observe().unwrap();
    assert_eq!(value(&f.pool.connection(&observed, None).unwrap()), 7);
    drop(observed);
    assert_eq!(owner.state_released.seen(), before + 1);

    // A late waiter must still observe an early unlock. Physical loss in
    // that interval forbids a new observation even after the wake.
    let holder = owner.try_state().unwrap();
    let (result, mut wait) = Store::contended_attempt(|| f.pool.observe());
    assert!(matches!(result, Err(e) if e.code == "authority-busy"));
    drop(holder);
    drop(physical);
    let mut cx = Context::from_waker(std::task::Waker::noop());
    assert!(pin!(wait.released()).poll(&mut cx).is_ready());
    let (result, wait) = Store::contended_attempt(|| f.pool.observe());
    assert!(matches!(result, Err(e) if e.code == "authority-busy"));
    assert!(!wait.blocked());
    assert!(f.pool.reap().unwrap());
}
#[cfg(target_os = "linux")]
fn descriptors(path: &Path) -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|v| std::fs::read_link(v.unwrap().path()).ok())
        .filter(|v| v == path)
        .count()
}
#[test]
fn two_original_scopes_reuse_four_slots_and_last_drop_only_queues_close() {
    let f = Fixture::new();
    let first = f.pool.scope().unwrap();
    let second = first.clone();
    let independent = f.pool.scope().unwrap();
    let read = f.pool.observe().unwrap();
    let mut guards = Vec::new();
    for _ in 0..OBSERVERS {
        let c = f.pool.connection(&read, None).unwrap();
        assert_eq!(value(&c), 7);
        guards.push(c);
    }
    assert!(matches!(f.pool.connection(&read,None),Err(e) if e.code=="authority-busy"));
    let ids: Vec<_> = guards.iter().map(Guard::id).collect();
    drop(guards);
    drop(read);
    drop(first);
    drop(second);
    let read = f.pool.observe().unwrap();
    for id in ids {
        assert_eq!(value(&f.pool.connection(&read, Some(id)).unwrap()), 7);
    }
    drop(read);
    drop(independent);
    assert!(matches!(
        f.pool.0.ownership.state.lock().unwrap().phase,
        Phase::Retiring { closing: false, .. }
    ));
    assert!(f.pool.reap().unwrap());
    assert!(matches!(
        f.pool.0.ownership.state.lock().unwrap().phase,
        Phase::Idle
    ));
}
#[test]
fn original_observation_survives_last_scope_drop_and_only_exact_reseal() {
    let f = Fixture::new();
    let physical = f.pool.scope().unwrap();
    let read = f.pool.observe().unwrap();
    let c = f.pool.connection(&read, None).unwrap();
    let id = c.id();
    assert_eq!(value(&c), 7);
    drop(c);
    drop(physical);
    assert!(!f.pool.reap().unwrap());
    assert!(f.pool.observe().is_err());
    assert_eq!(f.pool.connection(&read, Some(id)).unwrap().id(), id);
    let foreign = Fixture::new();
    let other_scope = foreign.pool.scope().unwrap();
    let other = foreign.pool.observe().unwrap();
    assert!(f.pool.connection(&other, Some(id)).is_err());
    drop(other);
    drop(other_scope);
    drop(read);
    assert!(f.pool.reap().unwrap());
}
#[test]
fn last_original_observation_fences_new_physical_generation_until_reseal() {
    let f = Fixture::new();
    let old = f.pool.scope().unwrap();
    let original = f.pool.observe().unwrap();
    let id = f.pool.connection(&original, None).unwrap().id();
    drop(old);
    assert!(matches!(f.pool.scope(), Err(e) if e.code == "authority-busy"));
    assert_eq!(f.pool.connection(&original, Some(id)).unwrap().id(), id);
    drop(original);
    let next = f.pool.scope().unwrap();
    let read = f.pool.observe().unwrap();
    assert_ne!(f.pool.connection(&read, None).unwrap().id(), id);
    assert!(f.pool.connection(&read, Some(id)).is_err());
    drop(read);
    drop(next);
    assert!(f.pool.reap().unwrap());
}
#[test]
fn closing_original_batch_fences_new_scope_without_holding_pool_or_slot_guards() {
    let f = Fixture::new();
    let old = f.pool.scope().unwrap();
    drop(old);
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let (a, b) = (entered.clone(), resume.clone());
    let pool = f.pool.clone();
    *f.pool.0.before_close.lock().unwrap() = Some(Box::new(move || {
        drop(
            pool.0
                .ownership
                .state
                .try_lock()
                .expect("no pool gate across close"),
        );
        for slot in &pool.0.slots {
            drop(slot.try_lock().expect("no SQL slot across close"));
        }
        a.wait();
        b.wait();
    }));
    let pool = f.pool.clone();
    let worker = std::thread::spawn(move || pool.reap());
    entered.wait();
    assert!(matches!(f.pool.scope(),Err(e) if e.code=="authority-busy"));
    assert!(f.pool.observe().is_err());
    resume.wait();
    assert!(worker.join().unwrap().unwrap());
    let fresh = f.pool.scope().unwrap();
    drop(fresh);
    assert!(f.pool.reap().unwrap());
}
#[test]
fn cold_open_has_no_pool_or_slot_guard_and_failure_closes_partial_readers() {
    let f = Fixture::new();
    let pool = f.pool.clone();
    *f.pool.0.before_open.lock().unwrap() = Some(Box::new(move || {
        drop(
            pool.0
                .ownership
                .state
                .try_lock()
                .expect("cold open outside pool gate"),
        );
        for slot in &pool.0.slots {
            drop(slot.try_lock().expect("cold open outside SQL slot"));
        }
        assert!(pool.observe().is_err());
    }));
    let scope = f.pool.scope().unwrap();
    drop(scope);
    assert!(f.pool.reap().unwrap());
    #[cfg(target_os = "linux")]
    let before = descriptors(&f.path);
    let mut actual_opened = 0;
    let failed = open_each(&Database::file(&f.path), |index| {
        if index == 2 {
            return Err(Error::storage());
        }
        actual_opened += 1;
        Ok(())
    });
    assert!(failed.is_err());
    assert_eq!(actual_opened, 2);
    #[cfg(target_os = "linux")]
    assert_eq!(
        descriptors(&f.path),
        before,
        "partial real SQLite opens must close"
    );
}
#[test]
fn generation_overflow_refuses_without_reopening_or_reusing_stamp() {
    let f = Fixture::new();
    f.pool.0.ownership.state.lock().unwrap().next_generation = u64::MAX;
    assert!(f.pool.scope().is_err());
    assert!(f.pool.observe().is_err());
    assert!(f.pool.0.slots.iter().all(|v| v.lock().unwrap().0.is_none()));
}
#[test]
fn last_resource_free_lease_cannot_retain_or_close_store_connections() {
    let f = Fixture::new();
    let scope = f.pool.scope().unwrap();
    let read = f.pool.observe().unwrap();
    assert_eq!(value(&f.pool.connection(&read, None).unwrap()), 7);
    let resources = Arc::downgrade(&f.pool.0);
    let ownership = Arc::downgrade(&f.pool.0.ownership);
    drop(f.pool);
    assert!(
        resources.upgrade().is_none(),
        "leases retain counters, not SQLite resources"
    );
    assert!(ownership.upgrade().is_some());
    // Both destructors have only resource-free ownership, even after the Store
    // owner is gone. They cannot become a last SQLite owner inside a caller lock.
    drop(scope);
    drop(read);
    assert!(ownership.upgrade().is_none());
}

fn actual_store() -> (tempfile::TempDir, Arc<Store>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap(),
    );
    (dir, store)
}

#[test]
fn bounded_concurrent_admissions_share_the_original_cold_open_without_capacity_refusal() {
    let (_dir, store) = actual_store();
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let (a, b) = (entered.clone(), resume.clone());
    *store.packet_connections.0.before_open.lock().unwrap() = Some(Box::new(move || {
        a.wait();
        b.wait();
    }));
    let cutoff = std::time::Instant::now() + Duration::from_secs(2);
    let first_store = store.clone();
    let first = std::thread::spawn(move || {
        first_store.retain_packet_observers_until(cutoff, std::future::pending())
    });
    entered.wait();
    let (parked, signaled) = std::sync::mpsc::channel();
    let second_store = store.clone();
    let second = std::thread::spawn(move || {
        let mut attempts = 0;
        second_store.retain_packet_observers_until(
            cutoff,
            std::future::poll_fn(move |_| {
                attempts += 1;
                if attempts == 2 {
                    let _ = parked.send(());
                }
                std::task::Poll::Pending
            }),
        )
    });
    let actually_waited =
        signaled.recv_timeout(Duration::from_secs(1)).is_ok() && !second.is_finished();
    resume.wait();
    let first = first.join().unwrap();
    let second = second.join().unwrap();
    assert!(
        actually_waited,
        "second real admission did not reach the cold-open contention"
    );
    assert!(
        first.is_ok() && second.is_ok(),
        "normal concurrent admission became a capacity refusal"
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(first._scope.generation, second._scope.generation);
    drop(first);
    assert!(store.packet_connections.observe().is_ok());
    drop(second);
    assert!(store.reap_idle_packet_observers().unwrap());
}

#[test]
fn bounded_admission_preserves_original_deadline_and_cancel_without_ending_another_opener() {
    let (_dir, store) = actual_store();
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let (a, b) = (entered.clone(), resume.clone());
    *store.packet_connections.0.before_open.lock().unwrap() = Some(Box::new(move || {
        a.wait();
        b.wait();
    }));
    let first_store = store.clone();
    let first = std::thread::spawn(move || {
        first_store.retain_packet_observers_until(
            std::time::Instant::now() + Duration::from_secs(2),
            std::future::pending(),
        )
    });
    entered.wait();
    let cutoff = std::time::Instant::now() + Duration::from_millis(25);
    let expired = store.retain_packet_observers_until(cutoff, std::future::pending());
    let (parked, signaled) = std::sync::mpsc::channel();
    let stop = tokio_util::sync::CancellationToken::new();
    let other = store.clone();
    let owner = stop.clone();
    let waiter = std::thread::spawn(move || {
        use std::future::Future;
        let mut cancel = std::pin::pin!(owner.cancelled());
        let mut attempts = 0;
        other.retain_packet_observers_until(
            std::time::Instant::now() + Duration::from_secs(2),
            std::future::poll_fn(move |cx| {
                let ready = cancel.as_mut().poll(cx);
                attempts += 1;
                if attempts == 2 {
                    let _ = parked.send(());
                }
                ready
            }),
        )
    });
    let reached = signaled.recv_timeout(Duration::from_secs(1)).is_ok();
    let began = std::time::Instant::now();
    stop.cancel();
    let cancelled = waiter.join().unwrap();
    let prompt = began.elapsed() < Duration::from_secs(1);
    let original_unaffected = !first.is_finished();
    resume.wait();
    let original = first.join().unwrap();
    assert!(matches!(expired, Err(e) if e.code == "cancelled"));
    assert!(matches!(cancelled, Err(e) if e.code == "cancelled"));
    assert!(
        reached && prompt,
        "cancellation did not wake the parked admission"
    );
    assert!(
        original_unaffected && original.is_ok(),
        "another admission was cancelled or adopted"
    );
    drop(original);
    assert!(store.reap_idle_packet_observers().unwrap());
}

#[test]
fn bounded_admission_never_retries_poisoned_resource_ownership_as_contention() {
    let (_dir, store) = actual_store();
    let original = store.clone();
    let poison = std::thread::spawn(move || {
        let _held = original
            .packet_connections
            .0
            .ownership
            .state
            .lock()
            .unwrap();
        panic!("controlled original ownership poison");
    });
    assert!(poison.join().is_err());
    let checks = std::cell::Cell::new(0);
    let result = store.retain_packet_observers_until(
        std::time::Instant::now() + Duration::from_secs(1),
        std::future::poll_fn(|_| {
            checks.set(checks.get() + 1);
            std::task::Poll::Pending
        }),
    );
    assert!(matches!(result, Err(e) if e.code == Error::storage().code));
    assert_eq!(checks.get(), 1, "permanent ownership failure was retried");
}
#[cfg(target_os = "linux")]
#[test]
fn actual_wal_handles_close_only_after_original_query_lease_and_custodian() {
    let f = Fixture::new();
    let wal = PathBuf::from(format!("{}-wal", f.path.display()));
    let before = descriptors(&wal);
    let scope = f.pool.scope().unwrap();
    let read = f.pool.observe().unwrap();
    let mut guards = Vec::new();
    for _ in 0..OBSERVERS {
        let c = f.pool.connection(&read, None).unwrap();
        assert_eq!(value(&c), 7);
        guards.push(c);
    }
    assert_eq!(descriptors(&wal), before + OBSERVERS);
    drop(scope);
    drop(guards);
    assert!(!f.pool.reap().unwrap());
    assert_eq!(descriptors(&wal), before + OBSERVERS);
    drop(read);
    assert_eq!(
        descriptors(&wal),
        before + OBSERVERS,
        "Drop queues; it cannot close under caller authority"
    );
    assert!(f.pool.reap().unwrap());
    assert_eq!(descriptors(&wal), before);
    assert_eq!(
        value(&f._writer),
        7,
        "the original primary connection remains live"
    );
}

mod retirement;
mod slot_reservation;

/// Release measurement: a cold pool generation (admission after idle) and its
/// first observer read, against a held warm generation. `--ignored --nocapture`.
#[test]
#[ignore = "measurement"]
fn cold_generation_first_read_time() {
    let (_dir, store) = actual_store();
    let read = |store: &Store| {
        let observation = store.packet_connections.observe().unwrap();
        let c = store
            .packet_connections
            .connection(&observation, None)
            .unwrap();
        let _: i64 = c
            .query_row("SELECT COUNT(*) FROM installation", [], |r| r.get(0))
            .unwrap();
    };
    let (mut admit, mut first) = (Duration::ZERO, Duration::ZERO);
    let runs = 20u32;
    for _ in 0..runs {
        let began = std::time::Instant::now();
        let scope = store.retain_packet_observers().unwrap();
        admit += began.elapsed();
        let began = std::time::Instant::now();
        read(&store);
        first += began.elapsed();
        drop(scope);
        assert!(store.reap_idle_packet_observers().unwrap());
    }
    let scope = store.retain_packet_observers().unwrap();
    read(&store);
    let began = std::time::Instant::now();
    for _ in 0..runs {
        read(&store);
    }
    let warm = began.elapsed();
    drop(scope);
    println!(
        "cold generation: admit {:?}, first read {:?}; warm read {:?} (per run)",
        admit / runs,
        first / runs,
        warm / runs
    );
}

#[test]
fn bounded_admission_retries_when_a_reader_releases_the_short_ownership_lock() {
    let (_dir, store) = actual_store();
    // A reader of the pool's state holds its short lock and changes nothing,
    // so it gives no `changed` notice when it lets go.
    let holder = store.packet_connections.0.ownership.lock_state().unwrap();
    let cutoff = std::time::Instant::now() + Duration::from_secs(3);
    let (parked, signaled) = std::sync::mpsc::channel();
    let admitting = store.clone();
    let admission = std::thread::spawn(move || {
        let began = std::time::Instant::now();
        let mut checks = 0;
        let result = admitting.retain_packet_observers_until(
            cutoff,
            std::future::poll_fn(move |_| {
                checks += 1;
                if checks == 2 {
                    let _ = parked.send(());
                }
                std::task::Poll::Pending
            }),
        );
        (result.map(drop), began.elapsed())
    });
    // The second check is the one just before the admission parks.
    signaled.recv().unwrap();
    drop(holder);
    let (result, took) = admission.join().unwrap();
    assert!(
        result.is_ok(),
        "the admission waited for its cutoff: {:?} after {took:?}",
        result.map_err(|e| e.message)
    );
    assert!(took < Duration::from_secs(2), "{took:?}");
}
