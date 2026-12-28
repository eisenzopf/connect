//! Pure original-source binding against real authenticated native origins.
//! The two origins are those of an accepted call under the installed Session
//! owner; no device move is admitted or needed.
use super::*;
use crate::{NativeMediaRead, NativeMediaSnapshot};

/// A call of two people as the Session owner presents it: the fixture and the
/// live origin of each person's device.
fn call() -> (Fixture, [Arc<NativeMediaOrigin>; 2]) {
    let (f, _, origins) = Fixture::pending_replacement_pair();
    let f = Arc::try_unwrap(f)
        .ok()
        .expect("the fixture has one owner once the call is published");
    (f, origins)
}
use std::time::{Duration, Instant};

fn current(snapshot: &NativeMediaSnapshot) -> NativeMediaRead {
    let until = Instant::now() + Duration::from_secs(1);
    loop {
        if let Ok(read) = snapshot.admit() {
            return read;
        }
        assert!(
            Instant::now() < until,
            "original live snapshot did not publish"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn with_original_source(
    run: impl FnOnce(&Store, &NativeMediaSnapshot, &NativeMediaOrigin, &NativeMediaOrigin),
) {
    let (f, origins) = call();
    let source = origins[1].clone();
    let other = origins[0].clone();
    // All original setup and signed resource selection happened before this
    // worker is enabled. Remaining fixture fields retain its original directory
    // and packet observation scope throughout shutdown and source release.
    let store = Arc::new(f.store);
    let weak_store = Arc::downgrade(&store);
    let captured_source = source.clone();
    let snapshot = store
        .register_native_media_snapshot_for(&source, None, move || {
            weak_store
                .upgrade()
                .ok_or_else(Error::forbidden)?
                .try_native_media_read(&captured_source, None)
        })
        .unwrap();
    let registry = store.media_authorization_registry();
    let mut worker = registry.start_watcher(Duration::from_millis(1)).unwrap();
    registry.enable_after_writer_boundary().unwrap();
    run(&store, &snapshot, &source, &other);
    worker.shutdown().unwrap();
}

#[test]
fn unary_snapshot_preserves_exact_original_source_epoch_and_earliest_expiry() {
    with_original_source(|store, snapshot, source, _| {
        let original = current(snapshot);
        let original_epoch = original.packet_epoch().unwrap();
        // Real Store SQL and every packet observer are unavailable. An already
        // published unary source admission and pure binding must still work.
        let _primary = store.connection().unwrap();
        let _observers = store
            .packet_connections
            .iter()
            .map(|connection| connection.lock().unwrap())
            .collect::<Vec<_>>();
        let fresh = snapshot.admit().unwrap();
        let bound = fresh.bound_to_original_source(&original, source).unwrap();
        assert!(bound.current());
        assert!(bound.source().is_none());
        assert_eq!(
            bound.target().runtime_connection_id,
            source.runtime_connection_id()
        );
        assert!(bound.expires_at() <= original.expires_at());
        assert!(bound.packet_epoch().unwrap().current() && original_epoch.current());
    });
}

#[test]
fn unary_snapshot_cannot_bind_a_different_real_source_origin() {
    with_original_source(|_, snapshot, _, other| {
        let original = current(snapshot);
        let fresh = current(snapshot);
        assert_eq!(
            fresh
                .bound_to_original_source(&original, other)
                .err()
                .unwrap()
                .code,
            "forbidden"
        );
        assert!(
            original.current(),
            "foreign binding failure must not alter the original owner"
        );
    });
}

#[test]
fn unary_snapshot_refuses_expired_original_without_renewing_live_publication() {
    with_original_source(|_, snapshot, source, _| {
        let original = current(snapshot);
        let fresh = current(snapshot);
        let result = {
            let _clock = crate::test_clock::Clock::at(original.expires_at());
            fresh.bound_to_original_source(&original, source)
        };
        assert_eq!(result.err().unwrap().code, "forbidden");
        assert!(
            original.current(),
            "the scoped clock must restore its original owner interval"
        );
    });
}

#[test]
fn original_presence_lifetime_snapshot_observes_without_sql_and_rejects_foreign_origin() {
    let (f, origins) = call();
    let source = origins[1].clone();
    let other = origins[0].clone();
    let store = Arc::new(f.store);
    let snapshot = store
        .try_register_native_connection_lifetime_snapshot(source.clone())
        .unwrap();
    let registry = store.media_authorization_registry();
    let mut worker = registry.start_watcher(Duration::from_millis(1)).unwrap();
    registry.enable_after_writer_boundary().unwrap();
    let until = Instant::now() + Duration::from_secs(1);
    loop {
        match snapshot.observe_original(&source) {
            Ok(true) => break,
            Err(error) if error.code == "authority-busy" && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(1))
            }
            other => panic!(
                "actual Presence lifetime did not publish: {}",
                other.is_ok()
            ),
        }
    }
    {
        let _primary = store.connection().unwrap();
        let _observers = store
            .packet_connections
            .iter()
            .map(|connection| connection.lock().unwrap())
            .collect::<Vec<_>>();
        let generation = snapshot.observe_original_generation(&source).unwrap();
        for _ in 0..16 {
            assert_eq!(snapshot.observe_original(&source).unwrap(), true);
            assert!(snapshot.observe_original_generation(&source).unwrap() == generation);
        }
        assert_eq!(
            snapshot.observe_original(&other).unwrap_err().code,
            "forbidden"
        );
    }
    worker.shutdown().unwrap();
}

#[test]
fn retained_lifetime_metadata_releases_retired_installation_only_after_actual_io_drains() {
    let (mut f, origins) = call();
    let source = origins[1].clone();
    // Use the actual server ownership shape: Store and immutable origins borrow
    // this runtime owner; only admitted SQL/IO may keep it alive after retire.
    drop(f.packet_scope.take());
    let owner = f.store.require_runtime_owner().unwrap();
    let path = f.store.path().to_owned();
    let runtime_store =
        Store::open_with_ownership(&path, connect_protocol::Limits::default(), &owner).unwrap();
    drop(f.store);
    let store = Arc::new(runtime_store);
    let _packet_scope = store.retain_packet_observers().unwrap();
    let metadata = store
        .try_register_native_connection_lifetime_snapshot(source.clone())
        .unwrap();
    let weak_store = Arc::downgrade(&store);
    let captured_source = source.clone();
    let media = store
        .register_native_media_snapshot_for(&source, None, move || {
            weak_store
                .upgrade()
                .ok_or_else(Error::forbidden)?
                .try_native_media_read(&captured_source, None)
        })
        .unwrap();
    let mut worker = store.start_media_authorization_watcher().unwrap();
    let until = Instant::now() + Duration::from_secs(2);
    loop {
        match metadata.observe_original(&source) {
            Ok(true) => break,
            Err(error) if error.code == "authority-busy" && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(1));
            }
            result => panic!(
                "actual original lifetime failed to publish: {}",
                result.is_ok()
            ),
        }
    }
    let io = current(&media);
    let queued_epoch = io.packet_epoch().unwrap();
    assert!(io.current() && queued_epoch.current());
    // Same successful production watcher shutdown drops cached publications;
    // the already admitted IO still retains its original Read and owner.
    worker.shutdown().unwrap();
    owner.retire();
    drop(owner);
    assert!(!io.current() && !queued_epoch.current());
    assert_eq!(
        crate::InstallationOwnership::acquire(&path)
            .unwrap_err()
            .code,
        "installation-busy",
        "genuine admitted IO must retain the retired installation until drain"
    );
    drop(io);
    let next = crate::InstallationOwnership::acquire(&path)
        .expect("retained lifetime metadata must not pin the retired installation after IO drain");
    assert_eq!(
        metadata.observe_original(&source).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(media.admit().err().unwrap().code, "authority-busy");
    assert_eq!(store.installation_id().unwrap_err().code, "forbidden");
    let current =
        Store::open_with_ownership(&path, connect_protocol::Limits::default(), &next).unwrap();
    assert!(current.installation_id().is_ok());
    assert!(
        !queued_epoch.current(),
        "new runtime must never revive old queued media"
    );
}
