//! Actual Manager metadata exclusion versus actual kernel Writer intent.
//! Store fence/epoch tests only; no PCM, RTP or decoded quality is claimed.
use super::*;

// Trigger actual observations independently of metadata release. Confirm
// three fresh turns, then require silence even beyond the old retry window.
fn completed_turns(registry: &Registry) -> bool {
    use event_listener::Listener;
    let until = Instant::now() + Duration::from_secs(1);
    for _ in 0..3 {
        let turn = registry.wait_started.listen();
        registry.owner_changed();
        if turn.wait_deadline(until).is_none() {
            return false;
        }
    }
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    while registry
        .wait_started
        .listen()
        .wait_timeout(Duration::from_millis(140))
        .is_some()
    {
        if Instant::now() >= until {
            return false;
        }
    }
    true
}

#[test]
fn local_metadata_exclusion_preserves_same_original_epoch_and_stamp_without_writer_intent() {
    let mut observations = Vec::new();
    for kind in 0..2 {
        let f = Fixture::new();
        let handle = f.register(Instant::now() + Duration::from_secs(10));
        let mut watcher = f.start();
        let original = admit(&handle);
        let stamp = original.stamp();
        let epoch = original.packet_epoch();
        let initial = original.current() && epoch.current();
        let (turns, current, queued, same_stamp, no_writer, release) = f
            .manager
            .with_probe_metadata_exclusion_for_test(&f.scope, kind, || {
                let turns = completed_turns(&f.registry);
                let same = handle.admit_original(stamp);
                let same_stamp = same.as_ref().is_ok_and(Lease::current);
                drop(same);
                (
                    turns,
                    original.current(),
                    epoch.current(),
                    same_stamp,
                    f.registry.control.lock().unwrap().writers.is_empty(),
                    f.registry.wait_started.listen(),
                )
            });
        use event_listener::Listener;
        assert!(
            release.wait_timeout(Duration::from_secs(1)).is_some(),
            "metadata release never scheduled a fresh observation"
        );
        let same = handle.admit_original(stamp);
        let after = same.as_ref().is_ok_and(Lease::current) && epoch.current();
        drop(same);
        drop(original);
        let shutdown = watcher.shutdown();
        observations.push((
            kind, initial, turns, current, queued, same_stamp, no_writer, after, shutdown,
        ));
    }
    // Both original watchers are joined before checking the
    // failure. A cached old epoch is never restored by this control.
    for (kind, initial, turns, current, queued, stamp, no_writer, after, shutdown) in observations {
        shutdown.unwrap();
        assert!(
            initial && turns && no_writer,
            "metadata counter missing live original/actual watcher turns/no Writer, kind={kind}"
        );
        assert!(
            current && queued && stamp && after,
            "metadata-only exclusion revoked SAME original authority/epoch/stamp, kind={kind}"
        );
    }
}

#[test]
fn true_external_kernel_writer_still_revokes_only_affected_original_and_never_restores_it() {
    let f = Fixture::new();
    let other_scope =
        AuthorityScope::identity("unaffected-probe-owner", AuthorityMode::Read).unwrap();
    let target = f.register(Instant::now() + Duration::from_secs(10));
    let other = f.register_for(&other_scope, Instant::now() + Duration::from_secs(10));
    let mut watcher = f.start();
    let original = admit(&target);
    let healthy = admit(&other);
    let stamp = original.stamp();
    let epoch = original.packet_epoch();
    let initial = original.current() && epoch.current() && healthy.current();
    let (observed, no_local_notice, healthy_during, same_refused, knowledge_preserved) =
        f.manager.with_external_probe_writer_for_test(&f.scope, || {
            let until = Instant::now() + Duration::from_secs(1);
            while epoch.current() && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(1));
            }
            let observed = !epoch.current() && !original.current();
            let same_refused = target.admit_original(stamp).is_err();
            let no_local_notice = f.registry.control.lock().unwrap().writers.is_empty();
            // Once known blocked, a metadata miss must not clear that knowledge
            // or refresh a replacement through the same ongoing kernel Writer.
            let preserved = f
                .manager
                .with_probe_metadata_exclusion_for_test(&f.scope, 0, || {
                    let turns = completed_turns(&f.registry);
                    turns
                        && f.registry
                            .control
                            .lock()
                            .unwrap()
                            .external_scopes
                            .contains(&f.scope)
                        && target.admit().is_err()
                });
            (
                observed,
                no_local_notice,
                healthy.current(),
                same_refused,
                preserved,
            )
        });
    let old_still_refused = !epoch.current() && target.admit_original(stamp).is_err();
    let healthy_after = healthy.current();
    drop(original);
    drop(healthy);
    let fresh = admit(&target);
    let fresh_current = fresh.current();
    drop(fresh);
    watcher.shutdown().unwrap();
    assert!(initial && observed && no_local_notice && healthy_during && healthy_after);
    assert!(same_refused && old_still_refused && knowledge_preserved && fresh_current);
}

#[test]
fn namespace_storage_and_original_expiry_stay_fail_closed_without_epoch_renewal() {
    for failure in 0..3 {
        let f = Fixture::new();
        let until = Instant::now() + Duration::from_secs(if failure == 2 { 2 } else { 10 });
        let handle = f.register(until);
        let mut watcher = f.start();
        let original = admit(&handle);
        let stamp = original.stamp();
        let epoch = original.packet_epoch();
        let initial = original.current() && epoch.current() && Instant::now() < until;
        let control = match failure {
            0 => {
                f.manager.replace_probe_namespace_for_test(&f.scope);
                true
            }
            1 => f.manager.poison_probe_metadata_for_test(),
            _ => f
                .manager
                .with_probe_metadata_exclusion_for_test(&f.scope, 0, || {
                    let watchdog = Instant::now() + Duration::from_secs(3);
                    while Instant::now() < until && Instant::now() < watchdog {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Instant::now() >= until
                }),
        };
        let watchdog = Instant::now() + Duration::from_secs(1);
        while epoch.current() && Instant::now() < watchdog {
            std::thread::sleep(Duration::from_millis(1));
        }
        let refused =
            !original.current() && !epoch.current() && handle.admit_original(stamp).is_err();
        drop(original);
        watcher.shutdown().unwrap();
        assert!(
            initial && control && refused,
            "namespace/storage/expiry failed open or renewed original epoch, failure={failure}"
        );
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
impl Registry {
    pub(crate) fn assert_media_worker_parked_for_test(&self) {
        use event_listener::Listener;
        let until = Instant::now() + Duration::from_secs(1);
        let manager = self.manager.as_ref().unwrap().upgrade().unwrap();
        // Allow queued registration and name creation hints to drain.
        loop {
            let resumed = self.wait_started.listen();
            let before = manager.test_admission_attempts();
            if resumed.wait_timeout(Duration::from_millis(160)).is_none()
                && before == manager.test_admission_attempts()
            {
                return;
            }
            assert!(
                Instant::now() < until,
                "worker kept probing a held exclusion"
            );
        }
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn first_unhinted_publication_parks_on_the_exact_kernel_or_metadata_release() {
    use event_listener::Listener;
    for kind in 0..3 {
        let f = Fixture::new();
        let handle = f.register(Instant::now() + Duration::from_secs(10));
        let published = handle.changes();
        let held = || {
            let before = f.manager.test_admission_attempts();
            let next = f.registry.wait_started.listen();
            let watcher = f.start();
            assert!(next.wait_timeout(Duration::from_secs(1)).is_some());
            f.registry.assert_media_worker_parked_for_test();
            assert!(f.manager.test_admission_attempts() > before);
            assert!(handle.admit().is_err());
            assert_eq!(f.refreshes.load(Ordering::Acquire), 0);
            watcher
        };
        let mut watcher = if kind == 2 {
            // The reservation predates watcher startup. No writer FIFO
            // descriptor exists and release can send no final byte.
            f.manager
                .with_external_probe_writer_for_test(&f.scope, held)
        } else {
            f.manager
                .with_probe_metadata_exclusion_for_test(&f.scope, kind, held)
        };
        assert!(published.wait_timeout(Duration::from_secs(1)).is_some());
        assert!(handle.admit().unwrap().current());
        assert_eq!(f.refreshes.load(Ordering::Acquire), 1);
        watcher.shutdown().unwrap();
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn watcher_shutdown_cancels_the_old_listener_and_the_successor_shares_its_unlock_pool() {
    use event_listener::Listener;
    let mut f = Fixture::new();
    let manager = f.manager.clone();
    let scope = f.scope.clone();
    let first = f.register(Instant::now() + Duration::from_secs(10));
    let (mut watcher, current, published) =
        manager.with_external_probe_writer_for_test(&scope, || {
            let old = f.registry.clone();
            let mut prior = f.start();
            old.assert_media_worker_parked_for_test();
            assert!(first.admit().is_err());
            assert!(first.slot.attempt.lock().unwrap().release.is_some());
            // Shutdown must not join a foreign process or transfer custody.
            prior.shutdown().unwrap();
            assert!(old.stopped());
            assert!(first.slot.attempt.lock().unwrap().release.is_none());
            f.registry = manager.media_snapshot_registry().unwrap();
            assert!(!Arc::ptr_eq(&old, &f.registry));
            assert!(Arc::ptr_eq(&old.unlocks, &f.registry.unlocks));
            let current = f.register(Instant::now() + Duration::from_secs(10));
            let published = current.changes();
            let watcher = f.start();
            f.registry.assert_media_worker_parked_for_test();
            assert!(current.admit().is_err());
            assert!(current.slot.attempt.lock().unwrap().release.is_some());
            (watcher, current, published)
        });
    assert!(published.wait_timeout(Duration::from_secs(1)).is_some());
    assert!(current.admit().unwrap().current());
    assert!(first.admit().is_err());
    assert_eq!(f.refreshes.load(Ordering::Acquire), 1);
    watcher.shutdown().unwrap();
}
