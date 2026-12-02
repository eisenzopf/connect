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
        .observe_operation_get(&f.keys[0], &claim, Some(&peer));
    external.execute_batch("ROLLBACK").unwrap();
    let record = view.unwrap().operation;
    assert_eq!(record.record_id, origin.record_id());
    assert_eq!(record.state, OperationState::Accepted);
    assert_eq!(record.revision, 0);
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
            "SELECT state FROM operations WHERE record_id=?1",
            [&original.record_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(raw, "accepted");
    drop(peer);
    let (claim, peer) = peer_get(&f, &request);
    assert!(!Store::peer_scopes(&peer).held_write_scopes().is_empty());
    let recovered = f
        .store
        .observe_operation_get(&f.keys[0], &claim, Some(&peer))
        .unwrap()
        .operation;
    assert_eq!(recovered.record_id, original.record_id);
    assert_eq!(recovered.state, OperationState::Failed);
    assert!(recovered.effects.is_empty());
}
