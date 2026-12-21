use super::*;
use event_listener::Listener;

#[test]
fn original_lifetime_wakes_on_publish_withdraw_and_refresh_but_not_delivery() {
    let f = Fixture::new();
    let handle = f.register_hinted_for(
        &f.scope,
        std::slice::from_ref(&f.scope),
        Instant::now() + Duration::from_secs(10),
    );
    let published = handle.changes();
    let mut watcher = f.start();
    assert!(published.wait_timeout(Duration::from_secs(1)).is_some());
    let stamp = admit(&handle).stamp();
    let quiet = handle.changes();
    for _ in 0..1000 {
        assert!(handle.admit_original(stamp).unwrap().current());
    }
    assert!(quiet.wait_timeout(Duration::from_millis(20)).is_none());
    let withdrawn = handle.changes();
    let guard = f
        .manager
        .acquire(
            &[f.scope.write_scope()],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    assert!(withdrawn.wait_timeout(Duration::from_secs(1)).is_some());
    assert!(handle.admit_original(stamp).is_err());
    let renewed = handle.changes();
    f.revision.store(2, Ordering::Release);
    drop(guard);
    assert!(renewed.wait_timeout(Duration::from_secs(1)).is_some());
    let current = admit(&handle);
    assert_eq!(current.facts().revision, 2);
    assert!(handle.admit_original(stamp).is_err());
    drop(current);
    watcher.shutdown().unwrap();
}

#[test]
fn empty_and_dormant_worker_parks_until_activation_then_enforces_original_scope() {
    let f = Fixture::new();
    let parked = f.registry.wait_started.listen();
    let mut watcher = f.registry.start_watcher(Duration::from_millis(1)).unwrap();
    assert!(parked.wait_timeout(Duration::from_secs(1)).is_some());
    let quiet = f.registry.wait_started.listen();
    assert!(
        quiet.wait_timeout(Duration::from_millis(25)).is_none(),
        "empty registry woke without an event"
    );
    let manager = f.manager.clone();
    let owner = f.owner.clone();
    let scope = f.scope.clone();
    let expires = Instant::now() + Duration::from_secs(5);
    let armed = f.registry.wait_started.listen();
    f.registry.enable_after_writer_boundary().unwrap();
    assert!(armed.wait_timeout(Duration::from_secs(1)).is_some());
    let registered = f.registry.wait_started.listen();
    let handle = f
        .registry
        .try_register_dormant_with_hints(std::slice::from_ref(&f.scope), move || {
            Prepared::new(
                Arc::new(Facts {
                    owner: owner.clone(),
                    revision: 1,
                }),
                manager.try_acquire(std::slice::from_ref(&scope))?,
                expires,
            )
        })
        .unwrap();
    assert!(registered.wait_timeout(Duration::from_secs(1)).is_some());
    let quiet = f.registry.wait_started.listen();
    assert!(
        quiet.wait_timeout(Duration::from_millis(25)).is_none(),
        "a dormant name scheduled a kernel probe"
    );
    let published = handle.changes();
    f.registry.try_activate_dormant(&handle).unwrap();
    assert!(published.wait_timeout(Duration::from_secs(1)).is_some());
    let lease = handle.admit().unwrap();
    let stamp = lease.stamp();
    let revoked = handle.changes();
    f.manager.with_external_probe_writer_for_test(&f.scope, || {
        assert!(revoked.wait_timeout(Duration::from_secs(1)).is_some());
        assert!(!lease.current());
        assert!(handle.admit_original(stamp).is_err());
    });
    drop(lease);
    watcher.shutdown().unwrap();
}

#[test]
fn unhinted_transient_retry_uses_its_deadline_without_a_registration_or_writer_change() {
    // Keep the historical regression ID. Only an explicit new control
    // preparation can retry this miss in the absence of an authority event.
    for code in ["authority-busy", "storage-unavailable"] {
        let f = Fixture::new();
        f.registry.availability.enable().unwrap();
        let attempts = f.refreshes.clone();
        let handle: Handle<Facts> = f
            .registry
            .register(move || {
                if attempts.fetch_add(1, Ordering::AcqRel) == 0 {
                    Err(Error::new(code, "Original factory refused"))
                } else {
                    Err(Error::forbidden())
                }
            })
            .unwrap();
        handle.slot.refresh_if_missing(&f.registry);
        // A distant synthetic scheduler time does not turn a missing
        // release signal into a timer or a definitive loss of authority.
        for offset in [1, 250, 60_000, 86_400_000] {
            let at = Instant::now() + Duration::from_millis(offset);
            let state = f.registry.control.lock().unwrap();
            assert!(handle.slot.refresh_at(&state, at).is_none());
            drop(state);
            assert!(handle.admit().is_err());
            assert_eq!(handle.observe().err().unwrap().code, "authority-busy");
            handle.slot.refresh_if_missing(&f.registry);
        }
        assert_eq!(f.refreshes.load(Ordering::Acquire), 1);
        let refused = handle.changes();
        assert_eq!(
            f.registry.try_prepare_current(&handle).unwrap_err().code,
            "forbidden"
        );
        assert!(refused.wait_timeout(Duration::from_secs(1)).is_some());
        assert_eq!(handle.observe().err().unwrap().code, "forbidden");
        // Another demand cannot override a definitive refusal.
        assert!(f.registry.try_prepare_current(&handle).is_err());
        assert_eq!(f.refreshes.load(Ordering::Acquire), 2);
    }
}

#[test]
fn factory_parks_until_its_exact_store_holder_releases() {
    let f = Fixture::new();
    f.registry.availability.enable().unwrap();
    let store = Arc::new(
        crate::Store::initialize(&f._dir.path().join("held.sqlite3"), Default::default()).unwrap(),
    );
    let observed = store.clone();
    let manager = f.manager.clone();
    let scope = f.scope.clone();
    let owner = f.owner.clone();
    let attempts = f.refreshes.clone();
    let deadline = Instant::now() + Duration::from_secs(10);
    let handle = f
        .registry
        .register(move || {
            attempts.fetch_add(1, Ordering::AcqRel);
            drop(observed.try_connection()?);
            Prepared::new(
                Arc::new(Facts {
                    owner: owner.clone(),
                    revision: 1,
                }),
                manager.try_acquire(std::slice::from_ref(&scope))?,
                deadline,
            )
        })
        .unwrap();
    let held = store.connection().unwrap();
    handle.slot.refresh_if_missing(&f.registry);
    assert!(handle.slot.attempt.lock().unwrap().release.is_some());
    assert!(f.registry.try_prepare_current(&handle).is_err());
    assert_eq!(f.refreshes.load(Ordering::Acquire), 1);
    let fired = f.registry.changed.listen();
    drop(held);
    assert!(fired.wait_timeout(Duration::from_secs(1)).is_some());
    handle.slot.refresh_if_missing(&f.registry);
    assert!(handle.admit().unwrap().current());
    assert_eq!(f.refreshes.load(Ordering::Acquire), 2);
}

#[test]
fn missing_factory_recovers_once_on_a_real_owner_or_writer_change_and_never_revives_old_io() {
    for promotion in [true, false] {
        let f = Fixture::new();
        let manager = f.manager.clone();
        let scope = f.scope.clone();
        let attempts = f.refreshes.clone();
        let owner = f.owner.clone();
        let (failed, observed) = mpsc::channel();
        let deadline = Instant::now() + Duration::from_secs(10);
        let handle = f
            .registry
            .register_with_hints(std::slice::from_ref(&f.scope), move || {
                let count = attempts.fetch_add(1, Ordering::AcqRel);
                if count == 1 {
                    failed.send(()).unwrap();
                    return Err(Error::storage());
                }
                let guards = manager.try_acquire(std::slice::from_ref(&scope))?;
                Prepared::new(
                    Arc::new(Facts {
                        owner: owner.clone(),
                        revision: count as u64,
                    }),
                    guards,
                    deadline,
                )
            })
            .unwrap();
        let published = handle.changes();
        let mut watcher = f.start();
        assert!(published.wait_timeout(Duration::from_secs(1)).is_some());
        let old = handle.admit().unwrap();
        let stamp = old.stamp();
        let epoch = old.packet_epoch();
        let notice = f.registry.before_write(&[f.scope.write_scope()]).unwrap();
        assert!(!epoch.current());
        assert!(handle.admit_original(stamp).is_err());
        drop(old);
        drop(notice);
        observed.recv_timeout(Duration::from_secs(1)).unwrap();
        // Ordinary wakeups, including a wake racing the failing factory,
        // cannot substitute for a release or an actual owner change.
        let parked = f.registry.wait_started.listen();
        f.registry.changed.notify(usize::MAX);
        assert!(parked.wait_timeout(Duration::from_secs(1)).is_some());
        assert_eq!(f.refreshes.load(Ordering::Acquire), 2);
        assert!(handle.admit().is_err());
        let restored = handle.changes();
        if promotion {
            f.registry.owner_changed();
        } else {
            let mutation = f.registry.before_write(&[f.scope.write_scope()]).unwrap();
            assert!(f.registry.try_prepare_current(&handle).is_err());
            assert_eq!(f.refreshes.load(Ordering::Acquire), 2);
            drop(mutation);
        }
        assert!(restored.wait_timeout(Duration::from_secs(1)).is_some());
        assert_eq!(f.refreshes.load(Ordering::Acquire), 3);
        assert_ne!(handle.admit().unwrap().stamp().generation, stamp.generation);
        assert!(!epoch.current());
        assert!(handle.admit_original(stamp).is_err());
        watcher.shutdown().unwrap();
        assert!(handle.admit().is_err());
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn live_reader_parks_then_revokes_on_membership_alone_and_keeps_actual_io_fenced() {
    use crate::runtime_membership::{Generation, Withdrawals};
    struct Member(Generation);
    impl SnapshotFacts for Member {
        fn current(&self) -> bool {
            self.0.current()
        }
        fn watch(&self, watch: &mut Watch) {
            watch.generation(&self.0);
        }
    }
    let f = Fixture::new();
    let lifetime = Generation::default();
    let original = lifetime.clone();
    let manager = f.manager.clone();
    let scope = f.scope.clone();
    let until = Instant::now() + Duration::from_secs(10);
    let handle = f
        .registry
        .register(move || {
            Prepared::new(
                Arc::new(Member(original.clone())),
                manager.try_acquire(std::slice::from_ref(&scope))?,
                until,
            )
        })
        .unwrap();
    let published = handle.changes();
    let mut watcher = f.start();
    assert!(published.wait_timeout(Duration::from_secs(1)).is_some());
    let io = handle.admit().unwrap();
    let epoch = io.packet_epoch();
    let stamp = io.stamp();
    // The first opens can themselves generate a name-creation event.
    // A periodic 1-20 ms probe cannot pass the quiet interval.
    let mut parked = false;
    for _ in 0..4 {
        if f.registry
            .wait_started
            .listen()
            .wait_timeout(Duration::from_millis(50))
            .is_none()
        {
            parked = true;
            break;
        }
    }
    assert!(
        parked,
        "healthy live Reader kept scheduling filesystem probes"
    );
    let attempts = f.manager.test_admission_attempts();
    assert!(f
        .registry
        .wait_started
        .listen()
        .wait_timeout(Duration::from_millis(50))
        .is_none());
    assert_eq!(attempts, f.manager.test_admission_attempts());
    let withdrawn = handle.changes();
    let mut changes = Withdrawals::default();
    changes.invalidate(&lifetime);
    assert!(!io.current());
    drop(changes);
    assert!(withdrawn.wait_timeout(Duration::from_secs(1)).is_some());
    assert!(!epoch.current());
    assert!(handle.admit_original(stamp).is_err());
    assert!(f.manager.try_acquire(&[f.scope.write_scope()]).is_err());
    drop(io);
    assert!(f
        .manager
        .acquire(
            &[f.scope.write_scope()],
            &AuthorityWait::new(Duration::from_secs(1))
        )
        .is_ok());
    watcher.shutdown().unwrap();
}
