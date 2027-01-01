//! Original handoff status uses the same peer admission and SQL snapshot as the server.
use super::*;
use crate::{
    AuthorityWait, PeerAuthorityRequest, PeerCommand, PeerDeviceClaim, PeerOperationClaim,
};
use std::time::Duration;

fn peer_get(
    f: &Fixture,
    request: &connect_protocol::transitions::TransitionRequest,
) -> (PeerOperationClaim, crate::PeerAuthorityGuard) {
    let claim = PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: request.operation_id.clone(),
        },
        conversation_id: Some(f.cid.clone()),
        session_id: Some("session".into()),
        connection_id: request.connection_id.clone(),
    };
    let request = PeerAuthorityRequest {
        credentials: vec![f.keys[0].clone()],
        device: PeerDeviceClaim {
            id: "device-0".into(),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: "native-key-0".into(),
        algorithm: "EdDSA".into(),
        command: PeerCommand::Operation(claim.clone()),
    };
    let proof = f
        .store
        .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    (claim, proof)
}

#[test]
fn accepted_handoff_get_and_planner_share_readers_and_get_uses_no_sql_writer() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let accepted = status(&f, &origin);
    let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    let (claim, peer) = peer_get(&f, origin.request());
    drop(read);
    assert!(Store::peer_scopes(&peer).held_write_scopes().is_empty());
    let read = f
        .store
        .try_native_handoff_read(&origin, &sources)
        .expect("status delivery must not exclude the next planning read");
    let external = rusqlite::Connection::open(f.store.path()).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    let view = f
        .store
        .observe_operation_get_with_recovery(&f.keys[0], &claim, Some(&peer));
    external.execute_batch("ROLLBACK").unwrap();
    let (view, recovered) = view.unwrap();
    assert!(!recovered);
    let record = view.operation;
    assert_eq!(record.record_id, origin.record_id());
    assert_eq!(record.state, OperationState::Accepted);
    assert_eq!(record.revision, accepted.revision);
    assert!(record.effects.is_empty());
    let wrong = PeerOperationClaim {
        session_id: Some("foreign-session".into()),
        ..claim.clone()
    };
    assert!(f
        .store
        .observe_operation_get(&f.keys[0], &wrong, Some(&peer))
        .is_err());
    let cancel = OperationAction::Cancel {
        operation_id: "do-not-upgrade".into(),
        target_operation_id: origin.request().operation_id.clone(),
        reason: None,
    };
    assert_eq!(
        f.store
            .execute_operation_action_with_authority(&f.admin, cancel, Store::peer_scopes(&peer))
            .unwrap_err()
            .code,
        "forbidden"
    );
    drop(read);
    drop(peer);
    let _lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let record = status(&f, &origin);
    assert_eq!(record.state, OperationState::Preparing);
    assert_eq!(record.effects.len(), 1);
}

#[test]
fn accepted_handoff_get_crossing_original_expiry_requires_fresh_recovery_writer() {
    let (f, _, origin) = fixture(OutgoingDisposition::Observe);
    super::cancel(&f, &origin);
    let clock = crate::test_clock::Clock::at(crate::now());
    let mut request = origin.request().clone();
    request.operation_id = "handoff-expiry-poll".into();
    request.expires_at = crate::now() + 2;
    let original = f
        .store
        .admit_transition(&f.keys[0], request.clone())
        .unwrap();
    let (claim, peer) = peer_get(&f, &request);
    assert_eq!(
        f.store
            .observe_operation_get(&f.keys[0], &claim, Some(&peer))
            .unwrap()
            .operation
            .state,
        OperationState::Accepted
    );
    clock.set(request.expires_at);
    let result = f
        .store
        .observe_operation_get(&f.keys[0], &claim, Some(&peer));
    assert_eq!(result.err().unwrap().code, "authority-busy");
    let raw: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT state FROM handoff_operations WHERE record_id=?1",
            [&original.record_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(raw, "accepted");
    drop(peer);
    let (claim, peer) = peer_get(&f, &request);
    assert!(!Store::peer_scopes(&peer).held_write_scopes().is_empty());
    let (snapshot, changed) = f
        .store
        .observe_operation_get_with_recovery(&f.keys[0], &claim, Some(&peer))
        .unwrap();
    assert!(changed, "expiry recovery must wake observers");
    let recovered = snapshot.operation;
    assert_eq!(recovered.record_id, original.record_id);
    assert_eq!(recovered.state, OperationState::Failed);
    assert!(recovered.effects.is_empty());
    drop(peer);
    let (claim, peer) = peer_get(&f, &request);
    let (stable, changed) = f
        .store
        .observe_operation_get_with_recovery(&f.keys[0], &claim, Some(&peer))
        .unwrap();
    assert_eq!(stable.operation, recovered);
    assert!(!changed, "the same terminal result must not wake observers");
}

fn command_for(
    original: &connect_protocol::transitions::TransitionRequest,
) -> connect_protocol::transitions::TransitionCommand {
    connect_protocol::transitions::TransitionCommand {
        operation_id: original.operation_id.clone(),
        conversation_id: original.conversation_id.clone(),
        session_id: original.session_id.clone(),
        connection_id: original.connection_id.clone(),
        expected_revision: original.expected_revision,
        intent: original.intent.clone(),
        payload_extensions: original.payload_extensions.clone(),
    }
}

#[test]
fn origin_and_context_must_coexist_with_original_signed_status_reader() {
    let (f, _, origin) = fixture(OutgoingDisposition::Observe);
    let expected = f.store.native_handoff_context(&origin).unwrap();
    let (claim, peer) = peer_get(&f, origin.request());
    let started = std::time::Instant::now();
    let actual_origin = f
        .store
        .native_handoff_origin(&f.keys[0], command_for(origin.request()));
    eprintln!(
        "original read elapsed={:?} error={:?}",
        started.elapsed(),
        actual_origin.as_ref().err().map(|e| &e.code)
    );
    let started = std::time::Instant::now();
    let actual_context = f.store.native_handoff_context(&origin);
    eprintln!(
        "context read elapsed={:?} error={:?}",
        started.elapsed(),
        actual_context.as_ref().err().map(|e| &e.code)
    );
    assert!(
        actual_origin.is_ok() && actual_context.is_ok(),
        "original and context must both return while the original signed Get holds its Read"
    );
    let actual_origin = actual_origin.unwrap();
    assert_eq!(actual_origin.record_id(), origin.record_id());
    assert!(actual_context.unwrap() == expected);
    assert_eq!(
        f.store
            .observe_operation_get(&f.keys[0], &claim, Some(&peer))
            .unwrap()
            .operation
            .state,
        OperationState::Accepted
    );
}

#[test]
fn narrow_metadata_reads_require_current_original_credential_and_immutable_intent() {
    let (f, _, origin) = fixture(OutgoingDisposition::Observe);
    let request = origin.request();
    let mut wrong = command_for(request);
    wrong.connection_id = Some("wrong-source".into());
    assert!(f.store.native_handoff_origin(&f.keys[0], wrong).is_err());
    assert!(f
        .store
        .native_handoff_origin(&f.keys[1], command_for(request))
        .is_err());
    super::cancel(&f, &origin);
    assert!(f
        .store
        .native_handoff_origin(&f.keys[0], command_for(request))
        .is_err());
    assert!(f.store.native_handoff_context(&origin).is_err());
    let clock = crate::test_clock::Clock::at(crate::now());
    let mut new = request.clone();
    new.operation_id = "short-native-source".into();
    new.expires_at = crate::now() + 2;
    f.store.admit_transition(&f.keys[0], new.clone()).unwrap();
    let short = f
        .store
        .native_handoff_origin(&f.keys[0], command_for(&new))
        .unwrap();
    assert!(f.store.native_handoff_context(&short).is_ok());
    clock.set(new.expires_at);
    assert!(f
        .store
        .native_handoff_origin(&f.keys[0], command_for(&new))
        .is_err());
    assert!(f.store.native_handoff_context(&short).is_err());
}

#[test]
fn retained_handoff_metadata_rechecks_its_original_after_credential_revocation() {
    let (f, _, origin) = fixture(OutgoingDisposition::Observe);
    let mut unknown = command_for(origin.request());
    unknown.operation_id = "other-original".into();
    assert!(f.store.native_handoff_origin(&f.keys[0], unknown).is_err());
    let revoked = &f.keys[0];
    assert!(f.store.native_handoff_context(&origin).is_ok());
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), revoked)
        .unwrap();
    assert!(f
        .store
        .native_handoff_origin(revoked, command_for(origin.request()))
        .is_err());
    assert!(f.store.native_handoff_context(&origin).is_err());
}

#[test]
fn cold_handoff_scene_and_refreshed_selection_survive_occupied_command_sql() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let before = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    let expected = before.context().clone();
    let selection = before.into_selection().unwrap();
    let (claim, peer) = peer_get(&f, origin.request());
    let read_twice = || {
        let wait = AuthorityWait::new(Duration::from_secs(5));
        let (initial, initial_calls) = crate::NativeHandoffSelection::count_resolutions(|| {
            f.store
                .native_handoff_planning_read(&origin, &sources, &[], &wait)
        });
        let (fresh, fresh_calls) = crate::NativeHandoffSelection::count_resolutions(|| {
            selection.planning_read(&f.store, &wait)
        });
        assert!(initial.is_ok_and(|r| r.current() && r.context() == &expected));
        assert!(fresh.is_ok_and(|r| r.current() && r.context() == &expected));
        assert_eq!(
            (initial_calls, fresh_calls),
            (2, 2),
            "one derivation and one revalidation each"
        );
    };
    let primary = f.store.connection().unwrap();
    read_twice();
    drop(primary);

    // Keep the same signed Read live across repeated real status responses.
    std::thread::scope(|scope| {
        let (ready, started) = std::sync::mpsc::channel();
        let store = &f.store;
        let credential = &f.keys[0];
        scope.spawn(move || {
            for n in 0..16 {
                let row = store
                    .observe_operation_get(credential, &claim, Some(&peer))
                    .unwrap()
                    .operation;
                assert!(row.effects.is_empty());
                if n == 0 {
                    ready.send(()).unwrap();
                }
            }
        });
        started.recv_timeout(Duration::from_secs(2)).unwrap();
        read_twice();
    });
}

#[test]
fn cold_scene_snapshot_pool_refuses_expired_wait_and_rechecks_withdrawn_source() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let wait = AuthorityWait::new(Duration::from_secs(5));
    let selection = f
        .store
        .native_handoff_planning_read(&origin, &sources, &[], &wait)
        .unwrap()
        .into_selection()
        .unwrap();
    let pool = (0..4)
        .map(|_| f.store.snapshot_reader.take(None).unwrap())
        .collect::<Vec<_>>();
    let cancelled = AuthorityWait::new(Duration::from_secs(30));
    cancelled.cancel();
    assert!(selection.planning_read(&f.store, &cancelled).is_err());
    let cut = AuthorityWait::new(Duration::from_millis(20));
    assert_eq!(
        selection.planning_read(&f.store, &cut).err().unwrap().code,
        "authority-busy"
    );
    drop(pool);
    assert!(selection.planning_read(&f.store, &wait).is_ok());
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    assert!(selection.planning_read(&f.store, &wait).is_err());
}

#[test]
fn cold_pre_begin_scene_rechecks_exact_prepared_lease_while_primary_sql_is_occupied() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let until = crate::now() + 3;
    let expected = f
        .store
        .native_handoff_attempt_read_until(&lease, until)
        .unwrap()
        .context()
        .clone();
    let primary = f.store.connection().unwrap();
    let read = f.store.native_handoff_attempt_read_until(&lease, until);
    eprintln!(
        "under held command SQL, exact prepared scene error={:?}",
        read.as_ref().err()
    );
    assert!(read
        .as_ref()
        .is_ok_and(|r| r.context() == &expected && r.current() && r.expires_at() <= until));
    drop(read);
    drop(primary);
    super::cancel(&f, &origin);
    assert!(f
        .store
        .native_handoff_attempt_read_until(&lease, until)
        .is_err());
}

#[test]
fn started_scene_writer_reuses_original_under_held_command_sql_but_excludes_status_reader() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let incumbent = f
        .store
        .try_install_native_established_media(&sources[1], Some(&sources[0]), |_| Ok(()))
        .expect("the existing route is active before handoff");
    let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let attempt = begin(&f, lease);
    let (claim, peer) = peer_get(&f, origin.request());
    let pending = f
        .store
        .observe_operation_get(&f.keys[0], &claim, Some(&peer))
        .unwrap()
        .operation;
    assert_eq!(pending.effects[0].state, EffectState::Submitting);
    let budget = || AuthorityWait::new(Duration::from_millis(150));
    let admission = attempt.admission();
    assert!(
        incumbent.admit().is_ok(),
        "a Get on the original cannot close the incumbent route"
    );
    let denied = f
        .store
        .try_native_handoff_started_scene_write(&admission, &budget());
    assert_eq!(denied.err().unwrap().code, "authority-busy");
    assert!(
        incumbent.admit().is_ok(),
        "refused authority cannot withdraw an incumbent route"
    );
    drop(peer);
    let readers = (0..4)
        .map(|_| f.store.snapshot_reader.take(None).unwrap())
        .collect::<Vec<_>>();
    std::thread::scope(|scope| {
        let (entry, started) = std::sync::mpsc::channel();
        let (done, result) = std::sync::mpsc::channel();
        let store = &f.store;
        let admitted = &admission;
        scope.spawn(move || {
            let limit = AuthorityWait::new(Duration::from_millis(100));
            entry.send(()).unwrap();
            done.send(
                store
                    .try_native_handoff_started_scene_write(admitted, &limit)
                    .err(),
            )
            .unwrap();
        });
        started.recv_timeout(Duration::from_secs(2)).unwrap();
        loop {
            assert!(
                incumbent.admit().is_ok(),
                "waiting for a control reader cannot interrupt established media"
            );
            match result.recv_timeout(Duration::from_millis(2)) {
                Ok(error) => {
                    assert_eq!(error.unwrap().code, "authority-busy");
                    break;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(error) => panic!("started writer worker disappeared: {error}"),
            }
        }
    });
    drop(readers);
    let sql = f.store.connection().unwrap();
    let same = f
        .store
        .try_native_handoff_started_scene_write(&admission, &budget());
    eprintln!(
        "unrelated primary SQL held, same original Started Writer error={:?}",
        same.as_ref().err()
    );
    let writer = same.unwrap();
    assert!(writer.current());
    assert_eq!(
        writer.context().operation_record_id,
        attempt.attempt_binding().0
    );
    drop(writer);
    drop(sql);
    let row = status(&f, &origin);
    assert_eq!(row.effects[0].state, EffectState::Submitting);
    assert_eq!(row.effects[0].id, attempt.attempt_binding().2);
    assert_eq!(row.effects[0].attempt, 1);
}

mod post_prepare;
