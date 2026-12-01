//! Allocation-only settlement must not withdraw an admitted sibling snapshot.
use super::*;
use crate::{NativeMediaOrigin, NativeReplacementAllocated};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

fn allocated_scene() -> (
    Fixture,
    NativeReplacementAllocated,
    Gone,
    Vec<Arc<NativeMediaOrigin>>,
) {
    let (f, _, _, prepared, request, sources) = prepared_target_scene();
    let proof = f.admit(&request);
    let (attempt, read) = f
        .store
        .begin_native_replacement_allocation_with_peer(&prepared, &request.credentials[0], &proof)
        .unwrap();
    let expected = attempt.expected_allocation().clone();
    let gone = Gone {
        runtime: expected["candidate"].as_str().unwrap().into(),
        generation: expected["generation"].as_u64().unwrap(),
    };
    let allocation = attempt.allocated(expected).unwrap();
    drop(read);
    f.store
        .record_native_replacement_allocated_with_peer(&allocation, &proof)
        .unwrap();
    drop(proof);
    (f, allocation, gone, sources)
}

#[test]
fn allocation_only_stop_preserves_the_original_sibling_media_generation() {
    let (f, allocation, gone, sources) = allocated_scene();
    let store = Arc::new(f.store);
    let weak = Arc::downgrade(&store);
    let sibling = Arc::clone(&sources[1]);
    let snapshot = store
        .register_native_media_snapshot_for(&sources[1], None, move || {
            weak.upgrade()
                .ok_or_else(Error::forbidden)?
                .try_native_media_read(&sibling, None)
        })
        .unwrap();
    let _watcher = store.start_media_authorization_watcher().unwrap();
    let until = Instant::now() + Duration::from_secs(2);
    let io = loop {
        match snapshot.admit() {
            Ok(io) => break io,
            Err(error) if error.code == "authority-busy" && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("sibling publication was not established: {error:?}"),
        }
    };
    let stamp = io.snapshot_stamp().unwrap();
    let epoch = io.packet_epoch().unwrap();
    let settle = || {
        let until = Instant::now() + Duration::from_secs(2);
        loop {
            let result = store.record_native_replacement_allocation_stopped(&allocation, &gone);
            assert!(
                epoch.current(),
                "allocation-only cleanup withdrew a healthy sibling media generation: {result:?}"
            );
            match result {
                Err(error) if error.code == "authority-busy" && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                result => break result,
            }
        }
    };
    let stopped = settle().unwrap();
    assert_eq!(stopped.state, OperationState::Failed);
    assert_eq!(stopped.effects.len(), 4);
    assert_eq!(
        stopped.problem.as_ref().and_then(|p| p["code"].as_str()),
        Some("allocation-stopped")
    );
    let after = Store::inspect_snapshot(store.path()).unwrap();
    assert_eq!(settle().unwrap(), stopped);
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), after);
    assert!(snapshot.admit_original(stamp).unwrap().current());
    assert!(io.current());
}

#[test]
fn allocation_only_stop_rolls_back_before_a_required_departure_writer() {
    let (f, allocation, gone, sources) = allocated_scene();
    let departing = &sources[1];
    {
        let writer = f.controlled_conversation_writer(0);
        let mut c = f.store.connection_with_authority(&writer).unwrap();
        let tx = c.transaction().unwrap();
        crate::session_participant_lifecycle::observed_join(
            &tx,
            &f.store,
            departing.conversation_id(),
            departing.session_id(),
            departing.participant_id(),
            departing.membership_epoch(),
            departing.connection_id(),
            crate::now() * 1000,
        )
        .unwrap();
        assert_eq!(
            tx.execute(
                "UPDATE connections SET state='retired' WHERE id=?1",
                [departing.connection_id()],
            )
            .unwrap(),
            1
        );
        tx.commit().unwrap();
    }
    let held = f.store.try_native_media_read(&sources[0], None).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .record_native_replacement_allocation_stopped(&allocation, &gone)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert!(held.current());
    drop(held);

    let settled = f
        .store
        .record_native_replacement_allocation_stopped(&allocation, &gone)
        .unwrap();
    assert_eq!(settled.state, OperationState::Failed);
    assert_eq!(settled.effects.len(), 4);
    let state: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT state FROM session_connected_presence
         WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=?3",
            rusqlite::params![
                departing.session_id(),
                departing.participant_id(),
                departing.membership_epoch()
            ],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(state, "left");
}
