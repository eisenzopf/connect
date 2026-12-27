//! Installed operation proof, shared ledger and SQL admission failure boundaries.
use super::*;
use crate::changed_rows::Changed as _;
use crate::{
    AuthorityMode, AuthorityScope, AuthorityWait, PeerAuthorityRequest, PeerCommand,
    PeerDataCommand, PeerDeviceClaim, PeerOperationClaim,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_protocol::provisioning::{ProvisioningCommand, SigningAlgorithm};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::time::{Duration, Instant};
pub(super) fn enroll(store: &Store, credential: &str, identity: &str, device: &str, key: &str) {
    let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
    store
        .execute_provisioning(
            credential,
            ProvisioningCommand::SigningKey {
                operation_id: format!("enroll-{key}"),
                identity_id: identity.into(),
                credential_id: credential.into(),
                device_id: device.into(),
                key_id: key.into(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
                not_before: crate::now() - 1,
                expires_at: crate::now() + 300,
                expected_revision: None,
            },
        )
        .unwrap();
}
fn request(f: &Fixture, action: OperationAction) -> PeerAuthorityRequest {
    enroll(&f.store, &f.keys[0], &f.ids[0], "dev-0", "peer-key");
    PeerAuthorityRequest {
        credentials: vec![f.keys[0].clone()],
        device: PeerDeviceClaim {
            id: "dev-0".into(),
            kind: "fixture".into(),
            platform: "fixture".into(),
        },
        key_id: "peer-key".into(),
        algorithm: "EdDSA".into(),
        command: PeerCommand::Operation(PeerOperationClaim {
            action,
            conversation_id: Some(f.cid.clone()),
            session_id: Some(f.sid.clone()),
            connection_id: None,
        }),
    }
}
fn admit(f: &Fixture, request: &PeerAuthorityRequest) -> crate::PeerAuthorityGuard {
    f.store
        .admit_peer_authority(request, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap()
}
fn get(id: &str) -> OperationAction {
    OperationAction::Get {
        operation_id: id.into(),
    }
}

#[test]
fn bounded_peer_reads_refuse_while_primary_sql_is_held() {
    let f = Fixture::new();
    let operation = "bounded-peer-primary";
    f.store
        .admit_transition(&f.keys[0], f.request(operation))
        .unwrap();
    let status = request(&f, get(operation));
    let binding = PeerAuthorityRequest {
        command: PeerCommand::Binding,
        ..status.clone()
    };

    // Verify a current proof first. A held primary alone no longer
    // impedes the installed metadata read.
    drop(admit(&f, &status));
    std::thread::scope(|threads| {
        let primary = f.store.connection().unwrap();
        let (finished, result) = std::sync::mpsc::sync_channel(1);
        let store = &f.store;
        let read = &status;
        threads.spawn(move || {
            let proof = store
                .admit_peer_authority(read, &AuthorityWait::new(Duration::from_secs(1)))
                .unwrap();
            finished.send(proof.current()).unwrap();
        });
        let current = result.recv_timeout(Duration::from_secs(2));
        drop(primary);
        assert!(current.unwrap());
    });
    for read in [status, binding] {
        std::thread::scope(|threads| {
            let readers = hold_metadata_readers(&f.store);
            let primary = f.store.connection().unwrap();
            let (finished, result) = std::sync::mpsc::sync_channel(1);
            let store = &f.store;
            let request = &read;
            threads.spawn(move || {
                let error = store
                    .admit_peer_authority(request, &AuthorityWait::new(Duration::from_millis(100)))
                    .unwrap_err();
                finished.send(error.code).unwrap();
            });
            let refusal = result.recv_timeout(Duration::from_secs(2));
            drop(primary);
            drop(readers);
            assert_eq!(refusal.unwrap(), "authority-busy");
        });
        assert!(admit(&f, &read).current());
    }
}

fn hold_metadata_readers(store: &Store) -> Vec<crate::events::snapshot_reader::Reader<'_>> {
    // Acquire each distinct reader once. The first bounded refusal
    // proves that the complete pool is held.
    let mut held = Vec::new();
    loop {
        match store.snapshot_reader.take(None) {
            Ok(reader) => held.push(reader),
            Err(e) if e.code == "authority-busy" && !held.is_empty() => return held,
            Err(e) => panic!("metadata reader acquisition failed {e:?}"),
        }
    }
}

#[test]
fn bounded_peer_status_releases_its_file_reads_when_final_sql_cannot_admit() {
    let f = Fixture::new();
    let operation = "bounded-peer-file";
    let original = f
        .store
        .admit_transition(&f.keys[0], f.request(operation))
        .unwrap();
    let read = request(&f, get(operation));
    drop(admit(&f, &read));
    let identity = AuthorityScope::identity(&f.ids[0], AuthorityMode::Write).unwrap();
    let writer = f
        .store
        .try_acquire_authority(std::slice::from_ref(&identity))
        .unwrap();

    std::thread::scope(|threads| {
        let store = &f.store;
        let request = &read;
        let baseline_attempts = store.authority.test_admission_attempts();
        let (file_wait, initial) = std::sync::mpsc::channel();
        let (refused, final_read) = std::sync::mpsc::channel();
        let (resume, resumed) = std::sync::mpsc::channel();
        let (finished, result) = std::sync::mpsc::sync_channel(1);
        threads.spawn(move || {
            let error = crate::authority_fences::with_waited_lock_probe(
                move || file_wait.send(()).unwrap(),
                || {
                    // The pool and fallback both refused the final read.
                    // Observe the still-owned file scopes before unwinding.
                    super::super::handoff_status::READERS_BUSY.set(Some(Box::new(move || {
                        refused.send(()).unwrap();
                        resumed.recv_timeout(Duration::from_secs(2)).unwrap();
                    })));
                    store.admit_peer_authority(request, &AuthorityWait::new(Duration::from_secs(2)))
                },
            )
            .unwrap_err();
            finished.send(error.code).unwrap();
        });

        initial.recv_timeout(Duration::from_secs(2)).unwrap();
        let initial_sql_finished = store.authority.test_admission_attempts() > baseline_attempts;
        let readers = hold_metadata_readers(store);
        let primary = store.connection().unwrap();
        drop(writer);
        final_read.recv_timeout(Duration::from_secs(2)).unwrap();
        let file_read_in_flight = store
            .try_acquire_authority(std::slice::from_ref(&identity))
            .is_err_and(|error| error.code == "authority-busy");
        resume.send(()).unwrap();
        let refusal = result.recv_timeout(Duration::from_secs(2));
        let file_released = store.try_acquire_authority(&[identity]).is_ok();
        drop(primary);
        drop(readers);
        assert!(initial_sql_finished);
        assert!(file_read_in_flight);
        assert_eq!(refusal.unwrap(), "authority-busy");
        assert!(file_released);
    });

    let proof = admit(&f, &read);
    assert_eq!(
        f.store
            .execute_operation_action_with_peer(&f.keys[0], get(operation), &proof)
            .unwrap()
            .record_id,
        original.record_id
    );
}

// Historical/expiry fixture changes still use the actual mutation protocol.
// Acquire file Writers before borrowing SQL and release SQL before the proof.
fn fixture_operation_writer(f: &Fixture) -> Arc<crate::AuthorityGuardSet> {
    f.store
        .try_acquire_authority(&[
            AuthorityScope::identity(&f.ids[0], AuthorityMode::Write).unwrap(),
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap(),
        ])
        .unwrap()
}

fn historical_receipt(
    c: &Connection,
    owner: &str,
    name: &str,
    command: &str,
    ledger: bool,
) -> String {
    let record = format!("prior-{name}");
    c.execute(
        "INSERT INTO operations(record_id,tenant_id,owner_id,operation_id,digest,
         command_type,state,intent_json,created_at,updated_at,ledger_version)
         VALUES(?1,'tnt_default',?2,?3,?4,?5,'completed','{}',?6,?6,?7)",
        params![
            record,
            owner,
            name,
            "0".repeat(64),
            command,
            crate::now(),
            ledger
        ],
    )
    .changed();
    record
}

// A live consultation has no physical row for this cross-connection
// transaction probe. Exercise the retained SQL reader with two old receipts.
fn historical_pair(name: &str) -> (Fixture, OperationRecord) {
    let f = Fixture::with_observations(Limits::default(), true, |c, owner| {
        for operation in [name, "statement-two"] {
            historical_receipt(c, owner, operation, "session.handoff", false);
        }
    });
    let one = {
        let c = f.store.connection().unwrap();
        rows::find(&c, "tnt_default", &f.ids[0], name)
            .unwrap()
            .unwrap()
            .record
    };
    assert_eq!(one.operation_id, name);
    (f, one)
}

#[test]
fn packet_observer_operation_rows_keep_current_bindings_schema_and_wal_release() {
    let (f, one) = historical_pair("observer-statement-one");
    let c = f.store.connection().unwrap();
    let second: String = c
        .query_row(
            "SELECT record_id FROM operations WHERE record_id!=?1 ORDER BY record_id LIMIT 1",
            [&one.record_id],
            |r| r.get(0),
        )
        .unwrap();
    let two = rows::by_record(&c, &second).unwrap().record;
    drop(c);
    let peer = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    let writer = fixture_operation_writer(&f);
    assert!(peer.authority_covers(&writer, &[]));
    let _physical_scope = f.store.retain_packet_observers().unwrap();
    let observation = f.store.packet_connections.observe().unwrap();
    let observer = f.store.try_packet_connection(&observation).unwrap();
    let started = Instant::now();
    for _ in 0..100 {
        assert_eq!(
            rows::by_record(&observer, &one.record_id)
                .unwrap()
                .record
                .operation_id,
            "observer-statement-one"
        );
        assert_eq!(
            rows::by_record(&observer, &two.record_id)
                .unwrap()
                .record
                .operation_id,
            two.operation_id
        );
    }
    eprintln!(
        "PACKET_OBSERVER_OPERATION_ROWS_200_READS_MS={}",
        started.elapsed().as_millis()
    );
    assert!(observer
        .execute(
            "UPDATE operations SET revision=revision+1 WHERE record_id=?1",
            [&one.record_id]
        )
        .is_err());
    let before = rows::by_record(&observer, &one.record_id)
        .unwrap()
        .record
        .revision;
    let snapshot = observer.unchecked_transaction().unwrap();
    assert_eq!(
        rows::by_record(&snapshot, &one.record_id)
            .unwrap()
            .record
            .revision,
        before
    );
    {
        let external = peer.connection_with_authority(&writer).unwrap();
        external
            .execute(
                "UPDATE operations SET revision=revision+1 WHERE record_id=?1",
                [&one.record_id],
            )
            .changed();
    }
    assert_eq!(
        rows::by_record(&snapshot, &one.record_id)
            .unwrap()
            .record
            .revision,
        before
    );
    drop(snapshot);
    assert_eq!(
        rows::by_record(&observer, &one.record_id)
            .unwrap()
            .record
            .revision,
        before + 1,
        "compiled SQL must not retain the completed snapshot"
    );
    {
        let external = peer.connection_with_authority(&writer).unwrap();
        external
            .execute_batch("CREATE TABLE observer_statement_schema_probe(value INTEGER)")
            .unwrap();
    }
    assert_eq!(
        rows::by_record(&observer, &two.record_id)
            .unwrap()
            .record
            .operation_id,
        two.operation_id
    );
    drop(observer);
    let external = peer.connection_with_authority(&writer).unwrap();
    let checkpoint: (i64, i64, i64) = external
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!(
        checkpoint,
        (0, 0, 0),
        "completed cached rows cannot pin the observer WAL"
    );
}

#[test]
fn operation_row_reads_keep_bindings_commits_rollback_and_schema_current() {
    let (f, one) = historical_pair("statement-one");
    let peer = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    let writer = fixture_operation_writer(&f);
    assert!(peer.authority_covers(&writer, &[]));
    let c = f.store.connection_with_authority(&writer).unwrap();
    let second: String = c
        .query_row(
            "SELECT record_id FROM operations WHERE record_id!=?1 ORDER BY record_id LIMIT 1",
            [&one.record_id],
            |r| r.get(0),
        )
        .unwrap();
    let two = rows::by_record(&c, &second).unwrap().record;
    let started = Instant::now();
    for _ in 0..100 {
        assert_eq!(
            rows::by_record(&c, &one.record_id)
                .unwrap()
                .record
                .operation_id,
            "statement-one"
        );
        assert_eq!(
            rows::by_record(&c, &two.record_id)
                .unwrap()
                .record
                .operation_id,
            two.operation_id
        );
    }
    eprintln!(
        "OPERATION_ROWS_200_READS_MS={}",
        started.elapsed().as_millis()
    );
    let before = rows::by_record(&c, &one.record_id).unwrap().record.revision;
    // The Store retains the actual Connection and its statement cache while
    // its short SQL borrow is released before the other original SQL unit.
    drop(c);
    {
        let external = peer.connection_with_authority(&writer).unwrap();
        external
            .execute(
                "UPDATE operations SET revision=revision+1 WHERE record_id=?1",
                [&one.record_id],
            )
            .changed();
    }
    let mut c = f.store.connection_with_authority(&writer).unwrap();
    assert_eq!(
        rows::by_record(&c, &one.record_id).unwrap().record.revision,
        before + 1,
        "a reused statement must read the current committed row"
    );
    {
        let tx = c.transaction().unwrap();
        tx.execute(
            "UPDATE operations SET revision=revision+1 WHERE record_id=?1",
            [&one.record_id],
        )
        .changed();
        assert_eq!(
            rows::by_record(&tx, &one.record_id)
                .unwrap()
                .record
                .revision,
            before + 2
        );
        tx.rollback().unwrap();
    }
    assert_eq!(
        rows::by_record(&c, &one.record_id).unwrap().record.revision,
        before + 1,
        "compiled statements retain no rolled-back result"
    );
    drop(c);
    {
        let external = peer.connection_with_authority(&writer).unwrap();
        external
            .execute_batch("CREATE TABLE statement_schema_probe(value INTEGER)")
            .unwrap();
    }
    let c = f.store.connection_with_authority(&writer).unwrap();
    assert_eq!(
        rows::by_record(&c, &two.record_id)
            .unwrap()
            .record
            .operation_id,
        two.operation_id
    );
    drop(c);
    let external = peer.connection_with_authority(&writer).unwrap();
    let checkpoint: (i64, i64, i64) = external
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!(
        checkpoint,
        (0, 0, 0),
        "completed row reads cannot pin a WAL snapshot"
    );
    external
        .execute_batch("DROP TABLE statement_schema_probe")
        .unwrap();
    drop(external);
    let c = f.store.connection_with_authority(&writer).unwrap();
    assert_eq!(
        rows::by_record(&c, &one.record_id).unwrap().record.revision,
        before + 1
    );
}

#[test]
fn http_transition_command_replay_preserves_expiry_and_checks_operation_resource_claims() {
    let f = Fixture::new();
    let r = f.request("http-command");
    let command = TransitionCommand {
        payload_extensions: Default::default(),
        operation_id: r.operation_id,
        conversation_id: r.conversation_id,
        session_id: r.session_id,
        connection_id: r.connection_id,
        expected_revision: r.expected_revision,
        intent: r.intent,
    };
    let first = f
        .store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    assert_eq!(
        f.store
            .admit_transition_command(&f.keys[0], command)
            .unwrap()
            .expires_at,
        first.expires_at
    );
    let claim = PeerOperationClaim {
        action: get("http-command"),
        conversation_id: Some(f.cid.clone()),
        session_id: Some(f.sid.clone()),
        connection_id: None,
    };
    assert_eq!(
        f.store
            .execute_operation_action_claim(&f.keys[0], claim.clone())
            .unwrap()
            .record_id,
        first.record_id
    );
    for field in 0..3 {
        let mut bad = claim.clone();
        match field {
            0 => bad.conversation_id = Some("foreign".into()),
            1 => bad.session_id = Some("foreign".into()),
            _ => bad.connection_id = Some("conn-bob".into()),
        };
        assert_eq!(
            f.store
                .execute_operation_action_claim(&f.keys[0], bad)
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
}
#[test]
fn canonical_operation_proof_covers_real_target_sources_and_refuses_spoofed_resource_assertions() {
    let f = Fixture::new();
    let row = f.admit("target");
    let request = request(&f, get("target"));
    let proof = admit(&f, &request);
    assert!(f.store.authority_covers(
        Store::peer_scopes(&proof),
        &[
            AuthorityScope::identity(&f.ids[0], AuthorityMode::Write).unwrap(),
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap(),
            AuthorityScope::identity(&f.ids[1], AuthorityMode::Read).unwrap()
        ]
    ));
    assert_eq!(
        f.store
            .execute_operation_action_with_peer(&f.keys[0], get("target"), &proof)
            .unwrap()
            .record_id,
        row.record_id
    );
    drop(proof);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    for field in 0..3 {
        let mut bad = request.clone();
        let PeerCommand::Operation(claim) = &mut bad.command else {
            panic!()
        };
        match field {
            0 => claim.conversation_id = Some("foreign".into()),
            1 => claim.session_id = Some("foreign".into()),
            _ => claim.connection_id = Some("conn-bob".into()),
        }
        assert!(f
            .store
            .admit_peer_authority(&bad, &AuthorityWait::new(Duration::from_millis(10)))
            .is_err());
    }
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}
#[test]
fn canonical_operation_proof_is_not_substitutable_for_another_action_target_credential_or_root() {
    let f = Fixture::new();
    f.admit("target");
    let request = request(&f, get("target"));
    let proof = admit(&f, &request);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let cancel = OperationAction::Cancel {
        operation_id: "cancel".into(),
        target_operation_id: "target".into(),
        reason: None,
    };
    assert!(f
        .store
        .execute_operation_action_with_peer(&f.keys[0], cancel, &proof)
        .is_err());
    assert!(f
        .store
        .execute_operation_action_with_peer(&f.keys[1], get("target"), &proof)
        .is_err());
    assert!(f
        .store
        .execute_operation_action_with_peer(&f.keys[0], get("other"), &proof)
        .is_err());
    let other = Fixture::new();
    other.admit("target");
    assert!(other
        .store
        .execute_operation_action_with_peer(&other.keys[0], get("target"), &proof)
        .is_err());
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(proof);
    let mut data = request;
    data.command = PeerCommand::Data {
        conversation_id: f.cid.clone(),
        command: PeerDataCommand::MessageHistory,
    };
    let read = admit(&f, &data);
    assert!(f
        .store
        .execute_operation_action_with_peer(&f.keys[0], get("target"), &read)
        .is_err());
}
#[test]
fn canonical_operation_cancel_replay_and_attributed_reconciliation_share_current_durable_receipts()
{
    let mut f = Fixture::new();
    f.admit("target");
    let action = OperationAction::Cancel {
        operation_id: "cancel".into(),
        target_operation_id: "target".into(),
        reason: Some("stop".into()),
    };
    let mut request = request(&f, action.clone());
    let proof = admit(&f, &request);
    let receipt = f
        .store
        .execute_operation_action_with_peer(&f.keys[0], action.clone(), &proof)
        .unwrap();
    assert_eq!(
        f.store
            .execute_operation_action_with_peer(&f.keys[0], action.clone(), &proof)
            .unwrap(),
        receipt
    );
    drop(proof);
    assert_eq!(f.get("target").state, OperationState::Cancelled);
    let counts = crate::session_control::ending::budget::durable_usage(&f.store);
    let evidence = f
        .store
        .record_transition_evidence(
            &f.keys[0],
            "target",
            "cancelled-fact",
            EvidenceSource::OperatorAttestation,
            ReconcileOutcome::Cancelled,
            None,
        )
        .unwrap();
    assert_eq!(
        f.store
            .record_transition_evidence(
                &f.keys[0],
                "target",
                "cancelled-fact",
                EvidenceSource::OperatorAttestation,
                ReconcileOutcome::Cancelled,
                None
            )
            .unwrap(),
        evidence
    );
    assert!(f
        .store
        .record_transition_evidence(
            &f.keys[0],
            "target",
            "cancelled-fact",
            EvidenceSource::OperatorAttestation,
            ReconcileOutcome::Failed,
            None
        )
        .is_err());
    assert_eq!(
        crate::session_control::ending::budget::durable_usage(&f.store),
        counts
    );
    let before = f.get("target");
    let reconcile = OperationAction::Reconcile {
        operation_id: "reconcile".into(),
        target_operation_id: "target".into(),
        outcome: ReconcileOutcome::Cancelled,
        evidence_id: evidence.clone(),
        release: None,
    };
    let PeerCommand::Operation(claim) = &mut request.command else {
        panic!()
    };
    claim.action = reconcile.clone();
    let proof = admit(&f, &request);
    let decision = f
        .store
        .execute_operation_action_with_peer(&f.keys[0], reconcile.clone(), &proof)
        .unwrap();
    assert_eq!(decision.state, OperationState::Completed);
    drop(proof);
    assert_eq!(f.get("target"), before);
    let proof = admit(&f, &request);
    assert_eq!(
        f.store
            .execute_operation_action_with_peer(&f.keys[0], reconcile.clone(), &proof)
            .unwrap(),
        decision
    );
    drop(proof);
    // Recreate the installation and replay the exact admission and evidence
    // under a fresh proof. A private observation is not a second settlement.
    f.offers.clear();
    let path = f.store.path().to_owned();
    let saved = f._session_host.take().unwrap().stop_for_restart();
    drop(f.store);
    f.store = Arc::new(Store::open_owned_for_test(&path, Limits::default()).unwrap());
    f._session_host = Some(f.store.restored_session_host_for_test(saved, &f.keys[0]));
    assert_eq!(f.get("target"), before);
    assert_eq!(
        f.store
            .record_transition_evidence(
                &f.keys[0],
                "target",
                "cancelled-fact",
                EvidenceSource::OperatorAttestation,
                ReconcileOutcome::Cancelled,
                None,
            )
            .unwrap(),
        evidence
    );
    let proof = admit(&f, &request);
    assert_eq!(
        f.store
            .execute_operation_action_with_peer(&f.keys[0], reconcile, &proof)
            .unwrap(),
        decision
    );
    drop(proof);
    let unbound = OperationAction::Reconcile {
        operation_id: "changed-proof".into(),
        target_operation_id: "target".into(),
        outcome: ReconcileOutcome::Cancelled,
        evidence_id: format!("obs_{}", uuid::Uuid::new_v4()),
        release: None,
    };
    assert!(f
        .store
        .execute_operation_action(&f.keys[0], unbound)
        .is_err());
    f.store
        .execute_provisioning(
            &f.keys[0],
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "retire-cancel-key".into(),
                key_id: "peer-key".into(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert!(f
        .store
        .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_secs(1)))
        .is_err());
    assert_eq!(f.get("target"), before);
}
#[test]
fn canonical_operation_held_get_does_not_reenter_behind_queued_key_retirement() {
    let f = Fixture::new();
    f.admit("target");
    let request = request(&f, get("target"));
    let proof = admit(&f, &request);
    let owner = f.store.require_runtime_owner().unwrap();
    let peer = Store::open_with_ownership(f.store.path(), Limits::default(), &owner).unwrap();
    let admin = f.keys[0].clone();
    let writer = std::thread::spawn(move || {
        peer.execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "retire".into(),
                key_id: "peer-key".into(),
                expected_revision: 0,
            },
        )
    });
    crate::authority_fences::test_wait_for_writer(
        &f.store,
        &AuthorityScope::identity(&f.ids[0], AuthorityMode::Write).unwrap(),
    );
    let start = Instant::now();
    assert_eq!(
        f.store
            .execute_operation_action_with_peer(&f.keys[0], get("target"), &proof)
            .unwrap()
            .state,
        OperationState::Accepted
    );
    assert!(start.elapsed() < Duration::from_millis(500));
    drop(proof);
    writer.join().unwrap().unwrap();
    assert!(f
        .store
        .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_millis(10)))
        .is_err());
}
#[test]
fn canonical_operation_source_expiry_during_sql_wait_rolls_back_lazy_recovery_and_decision() {
    let f = Fixture::new();
    // Only the Session owner may execute a mounted consultation. Wait for
    // the admitted deadline to make lazy recovery due on the very same
    // immutable original, without fabricating an expired standalone lease.
    let mut target = f.request("target");
    target.expires_at = crate::now() + 2;
    let original = f.store.admit_transition(&f.keys[0], target).unwrap();
    wait_until(original.expires_at.unwrap());
    let mut request = request(&f, get("target"));
    for is_cancel in [false, true] {
        let action = if is_cancel {
            OperationAction::Cancel {
                operation_id: "cancel".into(),
                target_operation_id: "target".into(),
                reason: None,
            }
        } else {
            get("target")
        };
        let PeerCommand::Operation(claim) = &mut request.command else {
            panic!()
        };
        claim.action = action.clone();
        let mut proof = admit(&f, &request);
        proof.limit_expiry(crate::now() + 4).unwrap();
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let connection = f.store.connection().unwrap();
        let store = f.store.clone();
        let actor = f.keys[0].clone();
        let expiry = proof.expires_at();
        let (entered, observed) = std::sync::mpsc::channel();
        let pending = std::thread::spawn(move || {
            entered.send(()).unwrap();
            store.execute_operation_action_with_peer(&actor, action, &proof)
        });
        observed.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(
            crate::now() < expiry,
            "source must still be live while SQL is held"
        );
        wait_until(expiry);
        drop(connection);
        assert!(pending.join().unwrap().is_err());
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
    let c = f.store.connection().unwrap();
    let saved = rows::by_record(&c, &original.record_id).unwrap();
    assert_eq!(saved.record.state, OperationState::Accepted);
    assert_eq!(saved.record.revision, original.revision);
    assert!(handoff_control::due(&c, &f.store, &saved)
        .unwrap()
        .is_some());
    assert!(rows::find(&c, "tnt_default", &f.ids[0], "cancel")
        .unwrap()
        .is_none());
}
fn wait_until(deadline: i64) {
    let deadline = std::time::UNIX_EPOCH + Duration::from_secs(deadline.try_into().unwrap());
    if let Ok(remaining) = deadline.duration_since(std::time::SystemTime::now()) {
        std::thread::sleep(remaining);
    }
}

#[test]
fn canonical_operation_get_retains_pending_invitation_projection_identity_until_delivery() {
    use connect_protocol::membership::{MembershipAction, MembershipRequest};
    let f = Fixture::new();
    let outsider = f.store.create_identity("outside").unwrap().id;
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "invite-outside".into(),
                conversation_id: f.cid.clone(),
                expected_revision: 0,
                change: MembershipAction::Invite {
                    identity_id: outsider.clone(),
                    kind: connect_protocol::provisioning::IdentityKind::Human,
                    role: "participant".into(),
                    expires_at: crate::now() + 300,
                },
            },
        )
        .unwrap();
    let mut request = request(&f, get("invite-outside"));
    let PeerCommand::Operation(claim) = &mut request.command else {
        panic!()
    };
    claim.session_id = None;
    let proof = admit(&f, &request);
    assert!(f.store.authority_covers(
        Store::peer_scopes(&proof),
        &[AuthorityScope::identity(&outsider, AuthorityMode::Read).unwrap()]
    ));
    assert!(f
        .store
        .execute_operation_action_with_peer(&f.keys[0], get("invite-outside"), &proof)
        .is_ok());
    assert_eq!(
        f.store
            .acquire_authority(
                &[AuthorityScope::identity(&outsider, AuthorityMode::Write).unwrap()],
                &AuthorityWait::new(Duration::from_millis(15))
            )
            .unwrap_err()
            .code,
        "authority-busy"
    );
}

#[test]
fn canonical_operation_lazy_get_recovers_possible_submission_once_without_reclaim_or_resubmit() {
    Store::with_submitted_consultation_for_test(|store, admin, request, pending, attempt| {
        wait_until(pending.expires_at.unwrap());
        let credential = &request.credentials[0];
        let admit = || {
            store
                .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_secs(1)))
                .unwrap()
        };
        // Its owner can still report the switch, so the deadline decides
        // nothing and the status stays readable.
        let proof = admit();
        assert_eq!(
            store
                .execute_operation_action_with_peer(credential, get(&pending.operation_id), &proof)
                .unwrap(),
            pending
        );
        drop((proof, attempt));
        let proof = admit();
        let recover = || {
            store
                .execute_operation_action_with_peer(credential, get(&pending.operation_id), &proof)
                .unwrap()
        };
        let recovered = recover();
        assert_eq!(recovered.record_id, pending.record_id);
        assert_eq!(recovered.state, OperationState::Unknown);
        assert_eq!(recovered.effects.len(), 1);
        assert_eq!(recovered.effects[0].id, pending.effects[0].id);
        assert_eq!(recovered.effects[0].attempt, 1);
        assert_eq!(recovered.effects[0].state, EffectState::Unknown);
        assert_eq!(recover(), recovered);
        drop(proof);
        assert!(store
            .claim_transition(admin, &pending.operation_id, 60)
            .unwrap()
            .is_none());
    });
}
#[test]
fn canonical_operation_decisions_reject_nested_mutations_and_bound_malformed_source_depth_and_cycles(
) {
    // Malformed persisted ancestry must be present before activation. It is
    // separate from the live public cancellation, whose record is in Rust.
    let f = Fixture::with_observations(Limits::default(), true, |c, owner| {
        let mut previous = historical_receipt(c, owner, "old-target", "session.consult", true);
        for n in 0..32 {
            let record = historical_receipt(
                c,
                owner,
                &format!("malformed-{n}"),
                "operation.cancel",
                false,
            );
            c.execute(
                "INSERT INTO operation_decisions VALUES(?1,?2,'cancel')",
                params![record, previous],
            )
            .changed();
            previous = record;
        }
    });
    f.admit("target");
    let first = f.cancel("decision", "target");
    assert_eq!(
        f.store
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Cancel {
                    operation_id: "nested".into(),
                    target_operation_id: "decision".into(),
                    reason: None
                }
            )
            .unwrap_err()
            .code,
        "invalid-request"
    );
    let mut request = request(&f, get("decision"));
    let proof = admit(&f, &request);
    assert!(f
        .store
        .execute_operation_action_with_peer(&f.keys[0], get("decision"), &proof)
        .is_ok());
    drop(proof);
    assert_eq!(f.get("decision").record_id, first.record_id);
    let previous = "prior-malformed-31";
    let PeerCommand::Operation(claim) = &mut request.command else {
        panic!()
    };
    // The damaged graph predates the live Conversation and Session.
    claim.conversation_id = None;
    claim.session_id = None;
    claim.action = get("malformed-31");
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_millis(15)))
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    {
        let writer = fixture_operation_writer(&f);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute("UPDATE operation_decisions SET target_record_id=operation_record_id WHERE operation_record_id=?1",[&previous]).changed();
    }
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_millis(15)))
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    {
        let writer = fixture_operation_writer(&f);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "UPDATE operation_decisions SET action='reconcile' WHERE operation_record_id=?1",
            [&previous],
        )
        .changed();
    }
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_millis(15)))
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let target_record = "prior-old-target";
    {
        let writer = fixture_operation_writer(&f);
        let c = f.store.connection_with_authority(&writer).unwrap();
        c.execute(
            "INSERT INTO operation_decisions VALUES(?1,?2,'cancel')",
            params![target_record, "prior-malformed-0"],
        )
        .unwrap();
    }
    let PeerCommand::Operation(claim) = &mut request.command else {
        panic!()
    };
    claim.action = get("old-target");
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_millis(15)))
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}
#[test]
fn canonical_operation_get_keeps_nonconversation_provisioning_projection_source_current() {
    let f = Fixture::new();
    let outcome = f
        .store
        .execute_provisioning(
            &f.keys[0],
            ProvisioningCommand::Identity {
                operation_id: "new-identity".into(),
                alias: "new-identity".into(),
                kind: connect_protocol::provisioning::IdentityKind::Human,
                display_name: None,
            },
        )
        .unwrap();
    let connect_protocol::provisioning::ProvisioningOutcome::Identity { identity_id, .. } = outcome
    else {
        panic!()
    };
    let mut request = request(&f, get("new-identity"));
    let PeerCommand::Operation(claim) = &mut request.command else {
        panic!()
    };
    claim.conversation_id = None;
    claim.session_id = None;
    let proof = admit(&f, &request);
    assert!(f.store.authority_covers(
        Store::peer_scopes(&proof),
        &[AuthorityScope::identity(&identity_id, AuthorityMode::Read).unwrap()]
    ));
    assert!(f
        .store
        .execute_operation_action_with_peer(&f.keys[0], get("new-identity"), &proof)
        .is_ok());
    assert_eq!(
        f.store
            .acquire_authority(
                &[AuthorityScope::identity(&identity_id, AuthorityMode::Write).unwrap()],
                &AuthorityWait::new(Duration::from_millis(15))
            )
            .unwrap_err()
            .code,
        "authority-busy"
    );
}
#[test]
fn canonical_operation_get_requires_both_recovery_permission_and_current_original_command_scope() {
    let f = Fixture::new();
    f.admit("target");
    let request = request(&f, get("target"));
    let meta = f.store.credential_metadata(&f.keys[0]).unwrap();
    let key = f
        .store
        .resolve_peer_signing_key(&f.keys[0], &meta.tenant_id, "peer-key", "EdDSA")
        .unwrap();
    for (n, only) in ["operation.get", "session.consult"].into_iter().enumerate() {
        let narrow = f
            .store
            .issue(
                &f.ids[0],
                Scope {
                    operations: vec![only.into()],
                    recipients: vec!["*".into()],
                },
                crate::now() + 300,
            )
            .unwrap();
        f.store
            .execute_provisioning(
                &f.keys[0],
                ProvisioningCommand::SigningKey {
                    operation_id: format!("bind-{n}"),
                    identity_id: f.ids[0].clone(),
                    credential_id: narrow.id.clone(),
                    device_id: "dev-0".into(),
                    key_id: "peer-key".into(),
                    algorithm: SigningAlgorithm::EdDSA,
                    public_key: URL_SAFE_NO_PAD.encode(&key.public_key),
                    not_before: key.not_before,
                    expires_at: key.expires_at,
                    expected_revision: Some(n as u64),
                },
            )
            .unwrap();
        let mut denied = request.clone();
        denied.credentials = vec![narrow.id];
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert!(f
            .store
            .admit_peer_authority(&denied, &AuthorityWait::new(Duration::from_millis(15)))
            .is_err());
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}

#[test]
fn canonical_message_receipt_proof_retains_typed_scope_and_refuses_extra_session_assertion() {
    let f = Fixture::new();
    let outcome = f
        .store
        .execute(
            &f.keys[0],
            &connect_protocol::Operation::Send {
                request_id: "core-peer-message".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all("receipt authority"),
            },
        )
        .unwrap();
    let mut request = request(&f, get("core-peer-message"));
    let PeerCommand::Operation(claim) = &mut request.command else {
        panic!()
    };
    claim.session_id = None;
    let proof = admit(&f, &request);
    let record = f
        .store
        .execute_operation_action_with_peer(&f.keys[0], get("core-peer-message"), &proof)
        .unwrap();
    assert_eq!(record.result, Some(serde_json::to_value(outcome).unwrap()));
    assert!(f.store.authority_covers(
        Store::peer_scopes(&proof),
        &[
            AuthorityScope::identity(&f.ids[1], AuthorityMode::Read).unwrap(),
            AuthorityScope::identity(&f.ids[0], AuthorityMode::Write).unwrap(),
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ]
    ));
    drop(proof);
    let PeerCommand::Operation(claim) = &mut request.command else {
        panic!()
    };
    claim.session_id = Some(f.sid.clone());
    assert_eq!(
        f.store
            .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_millis(20)))
            .unwrap_err()
            .code,
        "forbidden"
    );
}

fn transition_command(
    request: TransitionRequest,
) -> connect_protocol::transitions::TransitionCommand {
    let mut command = connect_protocol::transitions::TransitionCommand {
        payload_extensions: Default::default(),
        operation_id: request.operation_id,
        conversation_id: request.conversation_id,
        session_id: request.session_id,
        connection_id: request.connection_id,
        expected_revision: request.expected_revision,
        intent: request.intent,
    };
    command.normalize().unwrap();
    command
}
fn replacement_endpoint(f: &Fixture) -> String {
    crate::provisioning::endpoint_fixture::verified(
        &f.store,
        &f.keys[0],
        &f.ids[0],
        "replacement",
        "desktop",
        connect_protocol::provisioning::EndpointTransport::Quic,
        "quic://localhost:4666",
    )
}

#[test]
fn endpoint_replacement_during_mount_refuses_a_second_writer_and_retains_packet_readers() {
    let f = Fixture::new();
    let replacement = replacement_endpoint(&f);
    let mut command = f.request("endpoint-replace-with-live-readers");
    command.connection_id = Some("conn-alice".into());
    command.intent = TransitionIntent::Replace {
        retained_connid: "conn-bob".into(),
        endpoint_id: Some(replacement),
        candidate_connid: None,
        video: None,
    };
    let command = transition_command(command);
    let mut signed = request(&f, get("unused"));
    signed.command = PeerCommand::Transition(command.clone());
    let packet_readers = f
        .store
        .acquire_authority(
            &[
                AuthorityScope::identity(&f.ids[0], AuthorityMode::Read).unwrap(),
                AuthorityScope::conversation(&f.cid, AuthorityMode::Read).unwrap(),
            ],
            &AuthorityWait::new(Duration::from_millis(50)),
        )
        .unwrap();
    let pair = intent_birth::controller(&f, &command);
    let proof = f
        .store
        .admit_runtime_controller_peer(&signed, &AuthorityWait::new(Duration::from_secs(1)), &pair)
        .unwrap();
    assert!(proof
        .controller_record(&f.keys[0], &command)
        .unwrap()
        .is_none());
    let signed_pin = proof
        .runtime_controller_witness()
        .expect("signed controller generation");
    assert!(signed_pin.current());
    assert!(f.store.runtime_target_witness(&proof).is_err());
    // The mounted writer must fail closed until the Session owner is ready.
    // The matching success case runs with Core in the server integration test.
    let db = rusqlite::Connection::open(f.store.path()).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let denied = f
        .store
        .admit_transition_with_peer(&f.keys[0], command.clone(), &proof);
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(denied.unwrap_err().code, "unavailable");
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE mutation_id=?1",
            [&command.operation_id],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM native_replacements", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    assert_eq!(c.query_row("SELECT COUNT(*) FROM operations WHERE operation_id='endpoint-replace-with-live-readers'", [], |r| r.get::<_,u64>(0)).unwrap(), 0);
    let source = crate::peer_authority::held_connection(&c, &f.sid, "conn-alice")
        .unwrap()
        .unwrap();
    assert!(f.offers[0].current());
    assert_eq!(
        source.origin().runtime_connection_id(),
        f.offers[0].origin().runtime_connection_id()
    );
    assert_eq!(source.endpoint(), "ep-0");
    assert_eq!(source.origin().generation(), 1);
    drop(c);
    assert_eq!(
        f.store
            .acquire_authority(
                &[AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()],
                &AuthorityWait::new(Duration::from_millis(20))
            )
            .unwrap_err()
            .code,
        "authority-busy"
    );
    let mut changed = command.clone();
    changed.expected_revision += 1;
    assert_eq!(
        proof
            .controller_record(&f.keys[0], &changed)
            .unwrap_err()
            .code,
        "forbidden"
    );
    drop(proof);
    drop(packet_readers);
    f.store
        .acquire_authority(
            &[AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()],
            &AuthorityWait::new(Duration::from_millis(50)),
        )
        .unwrap();
    assert!(signed_pin.current());
    f.store
        .execute_provisioning(
            &f.keys[0],
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "retire-controller".into(),
                key_id: "peer-key".into(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert!(!signed_pin.current());
}
#[test]
fn canonical_transition_admission_reuses_exact_proof_and_never_renews_original_expiry() {
    let f = Fixture::new();
    let command = transition_command(f.request("canonical-transition"));
    let mut signed = request(&f, get("unused"));
    signed.command = PeerCommand::Transition(command.clone());
    let proof = admit(&f, &signed);
    let first = f
        .store
        .admit_transition_with_peer(&f.keys[0], command.clone(), &proof)
        .unwrap();
    assert_eq!(first.state, OperationState::Accepted);
    assert!(first.result.is_none());
    assert!(first.expires_at.unwrap() <= crate::now() + MAX_OPERATION_TTL);
    assert!(f.store.authority_covers(
        Store::peer_scopes(&proof),
        &[
            AuthorityScope::identity(&f.ids[0], AuthorityMode::Write).unwrap(),
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap(),
            AuthorityScope::identity(&f.ids[1], AuthorityMode::Read).unwrap(),
            AuthorityScope::identity(&f.ids[2], AuthorityMode::Read).unwrap(),
        ]
    ));
    drop(proof);
    std::thread::sleep(Duration::from_millis(1100));
    let proof = admit(&f, &signed);
    let replay = f
        .store
        .admit_transition_with_peer(&f.keys[0], command.clone(), &proof)
        .unwrap();
    assert_eq!(replay, first);
    drop(proof);
    assert_eq!(
        f.store
            .admit_transition(&f.keys[0], command.with_expiry(first.expires_at.unwrap()))
            .unwrap(),
        first
    );
    f.assert_consultation("canonical-transition", Some(&first.record_id));
}
#[test]
fn canonical_transition_proof_binds_every_resource_and_intent_without_fallback() {
    let f = Fixture::new();
    let command = transition_command(f.request("bound-transition"));
    let mut signed = request(&f, get("unused"));
    signed.command = PeerCommand::Transition(command.clone());
    let proof = admit(&f, &signed);
    for change in 0..5 {
        let mut other = command.clone();
        match change {
            0 => other.operation_id = "different-operation".into(),
            1 => other.conversation_id = "conv_foreign".into(),
            2 => other.session_id = "session_foreign".into(),
            3 => other.expected_revision = 9,
            _ => {
                if let TransitionIntent::Consult { hold_treatment, .. } = &mut other.intent {
                    *hold_treatment = HoldTreatment::ConfiguredMedia;
                }
            }
        }
        assert_eq!(
            f.store
                .admit_transition_with_peer(&f.keys[0], other, &proof)
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
    drop(proof);
    signed.command = PeerCommand::Binding;
    let binding = admit(&f, &signed);
    assert_eq!(
        f.store
            .admit_transition_with_peer(&f.keys[0], command, &binding)
            .unwrap_err()
            .code,
        "forbidden"
    );
    f.assert_consultation("bound-transition", None);
}
#[test]
fn canonical_transition_source_readers_block_target_writers_but_not_unrelated_identity() {
    let f = Fixture::new();
    let outsider = f
        .store
        .create_identity("unrelated-transition-owner")
        .unwrap();
    let revision = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .revision;
    f.store
        .execute_membership(
            &f.keys[0],
            connect_protocol::membership::MembershipRequest {
                operation_id: "add-unselected-member".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change: connect_protocol::membership::MembershipAction::Add {
                    identity_id: outsider.id.clone(),
                    kind: connect_protocol::provisioning::IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    f.republish();
    let command = transition_command(f.request("transition-readers"));
    let mut signed = request(&f, get("unused"));
    signed.command = PeerCommand::Transition(command.clone());
    let proof = admit(&f, &signed);
    assert!(!f.store.authority_covers(
        Store::peer_scopes(&proof),
        &[AuthorityScope::identity(&outsider.id, AuthorityMode::Read).unwrap()]
    ));
    f.store
        .admit_transition_with_peer(&f.keys[0], command.clone(), &proof)
        .unwrap();
    for identity in &f.ids[1..] {
        assert_eq!(
            f.store
                .acquire_authority(
                    &[AuthorityScope::identity(identity, AuthorityMode::Write).unwrap()],
                    &AuthorityWait::new(Duration::from_millis(15))
                )
                .unwrap_err()
                .code,
            "authority-busy"
        );
    }
    let unrelated = f
        .store
        .acquire_authority(
            &[AuthorityScope::identity(&outsider.id, AuthorityMode::Write).unwrap()],
            &AuthorityWait::new(Duration::from_millis(100)),
        )
        .unwrap();
    drop(unrelated);
    assert_eq!(
        f.store
            .admit_transition_with_peer(&f.keys[0], command, &proof)
            .unwrap()
            .state,
        OperationState::Accepted
    );
    // Readers remain owned for the caller's delivery lifetime after commit.
    assert_eq!(
        f.store
            .acquire_authority(
                &[AuthorityScope::identity(&f.ids[2], AuthorityMode::Write).unwrap()],
                &AuthorityWait::new(Duration::from_millis(15))
            )
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(proof);
    f.store
        .acquire_authority(
            &[AuthorityScope::identity(&f.ids[2], AuthorityMode::Write).unwrap()],
            &AuthorityWait::new(Duration::from_millis(100)),
        )
        .unwrap();
}
#[test]
fn canonical_transition_replay_uses_existing_http_expiry_without_operation_get_permission() {
    let f = Fixture::new();
    let http = f.request("http-first-transition");
    let first = f.store.admit_transition(&f.keys[0], http.clone()).unwrap();
    let command = transition_command(http);
    let mut signed = request(&f, get("unused"));
    signed.command = PeerCommand::Transition(command.clone());
    let admin = f.store.revalidate(&f.keys[0]).unwrap();
    f.store
        .set_credential_operations_for_test(
            &admin,
            &f.ids[0],
            &f.keys[0],
            &["session.consult".into()],
        )
        .unwrap();
    let proof = admit(&f, &signed);
    assert_eq!(
        f.store
            .admit_transition_with_peer(&f.keys[0], command, &proof)
            .unwrap(),
        first
    );
}

mod intent_birth;
