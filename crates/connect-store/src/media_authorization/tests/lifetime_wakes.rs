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
    let f = Fixture::new();
    let attempts = f.refreshes.clone();
    let handle: Handle<Facts> = f
        .registry
        .register(move || {
            if attempts.fetch_add(1, Ordering::AcqRel) == 0 {
                Err(busy())
            } else {
                Err(Error::forbidden())
            }
        })
        .unwrap();
    let refused = handle.changes();
    let mut watcher = f.start();
    assert!(refused.wait_timeout(Duration::from_secs(1)).is_some());
    assert_eq!(handle.observe().err().unwrap().code, "forbidden");
    assert_eq!(f.refreshes.load(Ordering::Acquire), 2);
    watcher.shutdown().unwrap();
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
