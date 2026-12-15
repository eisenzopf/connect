//! A decision must be discoverable from its original append, even on replay.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_protocol::{
    connection_control::OfferIntent,
    conversations::CreateRequest,
    provisioning::{
        DeviceSpec, EndpointTransport, ProvisioningCommand as Provision, ProvisioningOutcome,
        SigningAlgorithm,
    },
    session_control::SessionView,
    transitions::{OperationAction, OperationRecord, OperationState},
    Limits, Operation, Outcome,
};
use connect_store::{
    AuthorityWait, PeerAuthorityRequest, PeerCommand, PeerDeviceClaim, RuntimeRoster,
    RuntimeRosterMember, Scope, Store,
};
use ring::signature::{Ed25519KeyPair, KeyPair};
use rusqlite::{params, Connection};
use serde_json::json;

fn get(store: &Store, key: &str, id: &str) -> OperationRecord {
    store
        .execute_operation_action(
            key,
            OperationAction::Get {
                operation_id: id.into(),
            },
        )
        .unwrap()
}

fn journal_count(sql: &Connection) -> u64 {
    sql.query_row("SELECT count(*) FROM journal", [], |row| row.get(0))
        .unwrap()
}

fn reject_relink(sql: &Connection, event: &str) {
    const RELINK: &str =
        "UPDATE journal SET data_json=json_set(data_json,'$.decision_record_id','forged')
         WHERE id=?1";
    // The outer Store writer guard rejects a raw connection at SQL prepare time.
    let denied = sql.execute(RELINK, [event]).unwrap_err();
    assert!(
        denied.to_string().contains("connect_store_writer_guard_v1"),
        "{denied}"
    );

    // Independently exercise the installed immutability trigger on a private
    // copy of the real row. Do not disable a guard or fake a Store write proof.
    let trigger: String = sql
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name='journal_fact_immutable'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let copy = Connection::open_in_memory().unwrap();
    copy.execute("ATTACH DATABASE ?1 AS source", [sql.path().unwrap()])
        .unwrap();
    copy.execute(
        "CREATE TABLE journal AS SELECT * FROM source.journal WHERE id=?1",
        [event],
    )
    .unwrap();
    copy.execute_batch("DETACH DATABASE source").unwrap();
    assert_eq!(journal_count(&copy), 1);
    copy.execute_batch(&trigger).unwrap();
    let error = copy.execute(RELINK, [event]).unwrap_err();
    assert_eq!(
        error.sqlite_error().unwrap().extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER,
        "{error}"
    );
}

fn create(path: &std::path::Path) -> (Store, String, String) {
    let store = Store::initialize(path, Limits::default()).unwrap();
    let owner = store.create_identity("owner").unwrap().id;
    let peer = store.create_identity("peer").unwrap().id;
    let key = store
        .issue(
            &owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "create".into(),
                request: CreateRequest::persistent(vec![peer]),
            },
        )
        .unwrap()
    else {
        panic!("expected conversation")
    };
    store.load_runtime_memberships().unwrap();
    (store, key, room.id)
}

#[test]
fn terminal_cancel_appends_one_immutable_decision_and_replays_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let (store, key, _) = create(&path);
    let sql = Connection::open(&path).unwrap();
    let original = get(&store, &key, "create");
    assert_eq!(original.state, OperationState::Completed);
    let before = journal_count(&sql);
    let cancel = OperationAction::Cancel {
        operation_id: "cancel-create".into(),
        target_operation_id: "create".into(),
        reason: None,
    };
    let decision = store
        .execute_operation_action(&key, cancel.clone())
        .unwrap();
    assert_eq!(decision.state, OperationState::Completed);
    assert_eq!(
        decision.result,
        Some(
            json!({"target_operation_id":"create", "state_at_decision":"completed",
                    "disposition":"already_terminal", "evidence_id":null})
        )
    );
    assert_eq!(decision.causal_event_ids.len(), 1);
    let event = &decision.causal_event_ids[0];
    let linked: bool = sql
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM journal j JOIN operation_decisions d
               ON d.operation_record_id=j.operation_record_id
             WHERE j.id=?1 AND j.kind='operation_decision' AND j.operation_record_id=?2
               AND d.target_record_id=?3 AND d.action='cancel' AND j.resource_revision=?4
               AND json_extract(j.data_json,'$.operation_id')='cancel-create'
               AND json_type(j.data_json,'$.decision_record_id') IS NULL)",
            params![
                event,
                decision.record_id,
                original.record_id,
                decision.revision
            ],
            |r| r.get(0),
        )
        .unwrap();
    assert!(linked);
    reject_relink(&sql, event);
    assert_eq!(get(&store, &key, "create"), original);
    assert_eq!(journal_count(&sql), before + 1);
    drop(store);
    let reopened = Store::open(&path, Limits::default()).unwrap();
    reopened.load_runtime_memberships().unwrap();
    assert_eq!(
        reopened.execute_operation_action(&key, cancel).unwrap(),
        decision
    );
    assert_eq!(get(&reopened, &key, "cancel-create"), decision);
    assert_eq!(journal_count(&sql), before + 1);
}

// Use an accepted offer as the cancellable target. No allocation, media
// attempt, historical Session table or direct operation seeding is involved.
fn accepted_offer(store: &Store, key: &str, cid: &str) -> OperationRecord {
    let owner = store.revalidate(key).unwrap().identity_id;
    let room = store.membership_snapshot(key, cid).unwrap();
    let peer = room
        .participants
        .iter()
        .find(|m| m.identity_id != owner)
        .unwrap();
    let audio = json!({"audio":["opus"]});
    store
        .publish_runtime_roster(RuntimeRoster {
            closed: false,
            codec_policy: None,
            record_retention: None,
            terminal_reason_code: None,
            record_connections: Vec::new(),
            counterpart_identity: peer.identity_id.clone(),
            session: SessionView {
                id: "session".into(),
                conversation_id: cid.into(),
                state: "active".into(),
                media: vec!["audio".into()],
                intent: None,
                capabilities_offer: Some(audio.clone()),
                codec_preferences: Vec::new(),
                is_main: true,
                revision: 1,
                topology_revision: 1,
                created_at: 1,
                updated_at: 1,
                ended_reason: None,
            },
            reconnect_deadline: None,
            initiator_identity: owner.clone(),
            conversation_k: store.conversation_key(cid).unwrap().unwrap(),
            conversation_revision: room.revision,
            tenant: store.identity_durable_keys(&owner).unwrap().tenant_id,
            members: room
                .participants
                .into_iter()
                .map(|member| RuntimeRosterMember {
                    invitation: None,
                    role: member.role.clone(),
                    member,
                    state: "present".into(),
                    accepted: Some(audio.clone()),
                })
                .collect(),
        })
        .unwrap();
    let device = DeviceSpec {
        id: "device-1".into(),
        kind: "desktop".into(),
        platform: "macos".into(),
    };
    let provision = |command| store.execute_provisioning(key, command).unwrap();
    let ProvisioningOutcome::Endpoint {
        endpoint_id,
        revision,
        ..
    } = provision(Provision::Endpoint {
        operation_id: "device".into(),
        identity_id: owner.clone(),
        device: device.clone(),
        transport: EndpointTransport::Quic,
        address: "quic://localhost:4444".into(),
        capabilities: vec!["audio".into()],
        secret_ref: None,
    })
    else {
        panic!("expected endpoint")
    };
    provision(Provision::VerifyEndpoint {
        operation_id: "verify".into(),
        endpoint_id,
        expected_revision: revision,
        evidence_ref: "fixture_proof".into(),
    });
    let now = chrono::Utc::now().timestamp();
    let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
    provision(Provision::SigningKey {
        operation_id: "enroll".into(),
        identity_id: owner,
        credential_id: key.into(),
        device_id: device.id.clone(),
        key_id: "key".into(),
        algorithm: SigningAlgorithm::EdDSA,
        public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
        not_before: now - 1,
        expires_at: now + 300,
        expected_revision: None,
    });
    let request = PeerAuthorityRequest {
        credentials: vec![key.into()],
        device: PeerDeviceClaim {
            id: device.id,
            kind: device.kind,
            platform: device.platform,
        },
        key_id: "key".into(),
        algorithm: "EdDSA".into(),
        command: PeerCommand::NativeConnectionOffer(OfferIntent {
            operation_id: "offer".into(),
            conversation_id: cid.into(),
            session_id: "session".into(),
            connection_id: "connection-1".into(),
            by_participant: None,
            expected_revision: Some(0),
            offer: json!({"substrate":"quic","capabilities":{},"streams_offered":[
                {"id":"mic","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]}
            ]}),
        }),
    };
    let proof = store
        .admit_peer_authority(
            &request,
            &AuthorityWait::new(std::time::Duration::from_secs(2)),
        )
        .unwrap();
    store
        .prepare_native_offer_with_peer(key, &proof, Some(EndpointTransport::Quic))
        .unwrap()
}

#[test]
fn active_cancel_links_only_the_final_target_event_at_insert() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let (store, key, cid) = create(&path);
    let offer = accepted_offer(&store, &key, &cid);
    assert_eq!(offer.state, OperationState::Accepted);
    let sql = Connection::open(&path).unwrap();
    // Fail the append itself if the final revision would need a later UPDATE.
    sql.execute_batch(
        "CREATE TRIGGER require_decision_at_insert BEFORE INSERT ON journal
         WHEN NEW.kind='operation_updated' AND json_extract(NEW.data_json,'$.state')='cancelled'
          AND json_type(NEW.data_json,'$.decision_record_id') IS NOT 'text'
         BEGIN SELECT RAISE(ABORT,'missing decision on append'); END;",
    )
    .unwrap();
    let cancel = OperationAction::Cancel {
        operation_id: "cancel-offer".into(),
        target_operation_id: "offer".into(),
        reason: None,
    };
    let decision = store
        .execute_operation_action(&key, cancel.clone())
        .unwrap();
    let target = get(&store, &key, "offer");
    assert_eq!(target.record_id, offer.record_id);
    assert_eq!(target.state, OperationState::Cancelled);
    assert_eq!(target.revision, offer.revision + 1);
    assert_eq!(
        decision.result.as_ref().unwrap()["disposition"],
        "cancelled_before_commit"
    );
    assert_eq!(decision.causal_event_ids.len(), 1);
    let event = &decision.causal_event_ids[0];
    assert!(target.causal_event_ids.contains(event));
    let linked: bool = sql
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM journal j JOIN operation_decisions d
          ON d.operation_record_id=json_extract(j.data_json,'$.decision_record_id')
         WHERE j.id=?1 AND j.kind='operation_updated' AND d.operation_record_id=?2
          AND d.action='cancel' AND d.target_record_id=?3 AND j.operation_record_id=?3
          AND j.resource_revision=?4 AND json_extract(j.data_json,'$.state')='cancelled')
         AND (SELECT count(*) FROM journal WHERE operation_record_id=?2
          OR json_extract(data_json,'$.decision_record_id')=?2)=1",
            params![event, decision.record_id, target.record_id, target.revision],
            |r| r.get(0),
        )
        .unwrap();
    assert!(linked);
    reject_relink(&sql, event);
    let count = journal_count(&sql);
    assert_eq!(
        store.execute_operation_action(&key, cancel).unwrap(),
        decision
    );
    assert_eq!(get(&store, &key, "offer"), target);
    assert_eq!(journal_count(&sql), count);
}
