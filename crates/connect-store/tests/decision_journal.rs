//! A decision must be discoverable from its original append, even on replay.
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_protocol::{
    connection_control::OfferIntent,
    conversations::CreateRequest,
    native_streams::CodecBinding,
    provisioning::{
        DeviceSpec, EndpointTransport, ProvisioningCommand as Provision, ProvisioningOutcome,
        SigningAlgorithm,
    },
    session_control::SessionView,
    transitions::{
        HoldTreatment, OperationAction, OperationRecord, OperationState, ReconcileOutcome,
        TransitionIntent, TransitionRequest,
    },
    Limits, Operation, Outcome,
};
use connect_store::{
    native_handoff_pilot_for_test::{snapshot, PilotRun},
    AuthorityWait, EvidenceSource, NativeOfferObservation, NativeOfferRuntimeObservation,
    NativeReadyObservation, PeerAuthorityRequest, PeerCommand, PeerDeviceClaim, RuntimeRoster,
    RuntimeRosterMember, Scope, Store,
};
use ring::signature::{Ed25519KeyPair, KeyPair};
use rusqlite::{params, Connection};
use serde_json::json;
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

// The Store progress hook includes every pooled connection in this process.
// Hold the lock through Store teardown so another case cannot enter its trace.
static TRACE: Mutex<()> = Mutex::new(());

fn calibrate(store: &Store, pilot: &PilotRun) {
    store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    let calibration = pilot.report();
    assert!(
        calibration.calibrated && calibration.traced_writers > 0 && calibration.traced_readers > 0
    );
    assert_eq!(
        calibration.connection_read_canaries,
        calibration.traced_readers + calibration.traced_writers
    );
    assert_eq!(calibration.calibration_writer_sql.nested, 2);
    let (ticks, triggers) = pilot.vm_progress_and_triggers();
    assert!(ticks > 0 && triggers > 0);
    pilot.reset_after_calibration();
}

// Meter the complete public decision including authority acquisition. Exclude
// setup, direct invariant checks and the caller's separate GET requests.
// Progress includes trigger instructions and may include preparation work.
fn measured(
    pilot: &PilotRun,
    store: &Store,
    key: &str,
    action: &OperationAction,
    phase: &str,
) -> OperationRecord {
    let request = action.clone();
    let before = snapshot();
    let (base, markers) = pilot.vm_progress_and_triggers();
    let start = Instant::now();
    let decision = store.execute_operation_action(key, request).unwrap();
    let elapsed_us = start.elapsed().as_micros();
    let (ticks, triggers) = pilot.vm_progress_and_triggers();
    let sql = snapshot().since(before);
    let triggers = triggers - markers;
    let nested = sql
        .nested
        .checked_sub(triggers)
        .expect("trigger accounting");
    let executed = sql.top_level() + nested;
    eprintln!(
        "decision={} phase={phase} Store={sql:?} trigger_markers={triggers} nested_traces={nested} executed={executed} vm_progress={} elapsed_us={elapsed_us}",
        decision.operation_id, ticks - base,
    );
    assert_eq!(executed, sql.statements - triggers);
    assert!(sql.select > 0 && ticks > base);
    assert_eq!(sql.other, 0);
    if phase != "new" {
        assert_eq!(sql.dml, 0, "an observed decision must be read only");
        assert_eq!(sql.with_cte, 0, "unclassified replay CTE");
        assert_eq!(sql.nested, 0, "unexpected nested replay SQL");
        assert_eq!(sql.pragma, 0, "unexpected replay PRAGMA");
        assert_eq!(triggers, 0, "replay must never fire a write trigger");
    }
    decision
}

fn verify_replay(
    pilot: &PilotRun,
    reopened: &Store,
    sql: &Connection,
    key: &str,
    action: &OperationAction,
    decision: &OperationRecord,
    target: &OperationRecord,
) {
    let count = journal_count(sql);
    assert_eq!(measured(pilot, reopened, key, action, "restart"), *decision);
    assert_eq!(get(reopened, key, &decision.operation_id), *decision);
    assert_eq!(get(reopened, key, &target.operation_id), *target);
    assert_eq!(journal_count(sql), count);
}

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

fn create(path: &std::path::Path, consultation: bool) -> (Store, String, String) {
    let store = Store::initialize_owned_for_test(path, Limits::default()).unwrap();
    let owner = store.create_identity("owner").unwrap().id;
    let mut members = vec![store.create_identity("peer").unwrap().id];
    if consultation {
        members.push(store.create_identity("consultant").unwrap().id);
    }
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
                request: CreateRequest::persistent(members),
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
fn causal_page_is_a_top_level_read_on_the_real_operation_get() {
    let _exclusive = TRACE.lock().unwrap_or_else(|e| e.into_inner());
    let pilot = PilotRun::start_with_progress();
    let dir = tempfile::tempdir().unwrap();
    let (store, key, _) = create(&dir.path().join("state.sqlite3"), false);
    calibrate(&store, &pilot);
    let (before, markers) = pilot.vm_progress_and_triggers();
    let original = get(&store, &key, "create");
    assert_eq!(original.state, OperationState::Completed);
    let (after, triggers) = pilot.vm_progress_and_triggers();
    let report = pilot.report();
    let pages: u64 = report
        .all_shapes
        .iter()
        .filter(|(sql, _)| sql.starts_with("-- Deduplicate journal rows"))
        .map(|(_, count)| *count)
        .sum();
    // Both authority planning and the public response can read the original.
    assert!(pages > 0, "the real causal page must be executed");
    assert!(after > before && report.sql.select >= pages);
    assert_eq!(markers, triggers);
    assert_eq!(report.sql.nested, 0);
    assert_eq!(report.sql.with_cte, 0);
    assert_eq!(report.sql.other, 0);
    assert_eq!(report.sql.dml, 0);
    assert_eq!(
        report.sql.statements,
        report.sql.select + report.sql.transaction
    );
}

#[test]
fn terminal_cancel_appends_one_immutable_decision_and_replays_it() {
    let _exclusive = TRACE.lock().unwrap_or_else(|e| e.into_inner());
    let pilot = PilotRun::start_with_progress();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let (store, key, _) = create(&path, false);
    let sql = Connection::open(&path).unwrap();
    let original = get(&store, &key, "create");
    assert_eq!(original.state, OperationState::Completed);
    let before = journal_count(&sql);
    let cancel = OperationAction::Cancel {
        operation_id: "cancel-create".into(),
        target_operation_id: "create".into(),
        reason: None,
    };
    calibrate(&store, &pilot);
    let decision = measured(&pilot, &store, &key, &cancel, "new");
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
    let reopened = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    reopened.load_runtime_memberships().unwrap();
    verify_replay(&pilot, &reopened, &sql, &key, &cancel, &decision, &original);
    assert_eq!(journal_count(&sql), before + 1);
}

// The test owns the same current Session membership projection before and
// after restart. Never recover authority from the target or decision receipt.
fn publish_roster(store: &Store, key: &str, cid: &str) {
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
}

// Real public Store preparation, never direct operation or Session row seeding.
fn accepted_offer(store: &Store, key: &str, cid: &str, complete: bool) -> OperationRecord {
    publish_roster(store, key, cid);
    let owner = store.revalidate(key).unwrap().identity_id;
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
    let accepted = store
        .prepare_native_offer_with_peer(key, &proof, Some(EndpointTransport::Quic))
        .unwrap();
    if !complete {
        return accepted;
    }

    // Only the consultation fixture needs a retained Connection. A controlled
    // adapter supplies one local observation, never a provider or media claim.
    let (attempt, _) = store
        .begin_native_offer_with_peer(key, &proof)
        .unwrap()
        .unwrap();
    let origin = store
        .native_media_origin_with_peer(key, &proof, &attempt)
        .unwrap();
    drop(proof);
    let writer = store
        .resume_native_offer_activation_authority(
            key,
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(2)),
        )
        .unwrap();
    let read = store
        .native_media_read_with_peer(&origin, None, &writer)
        .unwrap();
    let target = read.target();
    let ready = Ready(NativeReadyObservation {
        private_consultation: target.private_consultation.clone(),
        handoff_preparation: target.handoff_preparation,
        conversation_id: target.connection.conversation_id.clone(),
        session_id: target.connection.session_id.clone(),
        runtime_connection_id: target.runtime_connection_id.clone(),
        participant_id: target.connection.participant_id.clone(),
        membership_epoch: target.connection.membership_epoch,
        endpoint_id: target.connection.endpoint_id.clone(),
        device_id: target.device_id.clone(),
        generation: attempt.generation(),
        stream_revision: 1,
        participant_revision: 1,
        streams: vec!["mic".into()],
    });
    store
        .complete_native_offer_with_peer(key, &attempt, &writer, &ready)
        .unwrap()
}

struct Ready(NativeReadyObservation);
impl NativeOfferRuntimeObservation for Ready {
    fn observe(&self) -> connect_protocol::Result<NativeOfferObservation> {
        Ok(NativeOfferObservation::Ready(self.0.clone()))
    }

    fn bindings(&self) -> connect_protocol::Result<Vec<CodecBinding>> {
        Ok(vec![CodecBinding {
            stream_id: "mic".into(),
            medium: "audio".into(),
            direction: "sendrecv".into(),
            codec: json!({"name":"opus","sample_rate":48000,"channels":2}),
            stream_local_id: 1,
            stream_generation: 1,
            connection_generation: self.0.generation,
        }])
    }
}

#[test]
fn active_cancel_links_only_the_final_target_event_at_insert() {
    let _exclusive = TRACE.lock().unwrap_or_else(|e| e.into_inner());
    let pilot = PilotRun::start_with_progress();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let (store, key, cid) = create(&path, false);
    let offer = accepted_offer(&store, &key, &cid, false);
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
    calibrate(&store, &pilot);
    let decision = measured(&pilot, &store, &key, &cancel, "new");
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
        measured(&pilot, &store, &key, &cancel, "live replay"),
        decision
    );
    assert_eq!(get(&store, &key, "offer"), target);
    assert_eq!(journal_count(&sql), count);
    drop(store);
    let reopened = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    reopened.load_runtime_memberships().unwrap();
    publish_roster(&reopened, &key, &cid);
    verify_replay(&pilot, &reopened, &sql, &key, &cancel, &decision, &target);
    assert_eq!(journal_count(&sql), count);
}

fn reconcile(operation: &str, evidence: &str) -> OperationAction {
    OperationAction::Reconcile {
        operation_id: operation.into(),
        target_operation_id: "consult".into(),
        outcome: ReconcileOutcome::Failed,
        evidence_id: evidence.into(),
    }
}

fn verify_reconciliation(
    sql: &Connection,
    decision: &OperationRecord,
    target: &OperationRecord,
    evidence: &str,
    advanced: bool,
) {
    assert_eq!(decision.state, OperationState::Completed);
    assert_ne!(decision.record_id, target.record_id);
    assert_eq!(
        decision.result,
        Some(json!({
            "target_operation_id":"consult",
            "state_at_decision":"failed",
            "disposition":if advanced { "reconciled" } else { "already_terminal" },
            "evidence_id":evidence,
        }))
    );
    assert_eq!(decision.causal_event_ids.len(), 1);
    let event = &decision.causal_event_ids[0];
    assert_eq!(target.causal_event_ids.contains(event), advanced);
    let (kind, original, state) = if advanced {
        ("operation_updated", target, "failed")
    } else {
        ("operation_decision", decision, "completed")
    };
    let linked: bool = sql
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM journal j JOIN operation_decisions d
                ON d.operation_record_id=?2
              WHERE j.id=?1 AND d.action='reconcile' AND d.target_record_id=?3
                AND j.kind=?4 AND j.operation_record_id=?5 AND j.resource_revision=?6
                AND json_extract(j.data_json,'$.operation_id')=?7
                AND json_extract(j.data_json,'$.state')=?8
                AND json_extract(j.data_json,'$.decision_record_id') IS ?9)
              AND (SELECT count(*) FROM journal WHERE operation_record_id=?2
                OR json_extract(data_json,'$.decision_record_id')=?2)=1",
            params![
                event,
                decision.record_id,
                target.record_id,
                kind,
                original.record_id,
                original.revision,
                original.operation_id,
                state,
                advanced.then_some(&decision.record_id)
            ],
            |row| row.get(0),
        )
        .unwrap();
    assert!(linked);
    reject_relink(sql, event);
}

#[test]
fn interrupted_and_terminal_reconcile_keep_one_original_link_each_across_restart() {
    let _exclusive = TRACE.lock().unwrap_or_else(|e| e.into_inner());
    let pilot = PilotRun::start_with_progress();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let (store, owner_key, cid) = create(&path, true);
    // The controlled offer activation still requires the installation's
    // current packet observation scope, exactly as on a live server.
    let observers = store.retain_packet_observers().unwrap();
    let retained = accepted_offer(&store, &owner_key, &cid, true);
    assert_eq!(retained.state, OperationState::Completed);

    // Generic reconciliation cannot conclude an ambiguous native exchange.
    // Use a separate authorized private consultation, interrupted before IO.
    let retained_owner = store.revalidate(&owner_key).unwrap().identity_id;
    let private = store
        .membership_snapshot(&owner_key, &cid)
        .unwrap()
        .participants
        .into_iter()
        .filter(|m| m.identity_id != retained_owner)
        .collect::<Vec<_>>();
    assert_eq!(private.len(), 2);
    let key = store
        .issue(
            &private[0].identity_id,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let request = TransitionRequest {
        operation_id: "consult".into(),
        conversation_id: cid.clone(),
        session_id: "session".into(),
        connection_id: None,
        expected_revision: 1,
        expires_at: chrono::Utc::now().timestamp() + 300,
        intent: TransitionIntent::Consult {
            retained_connid: retained.connection_id.unwrap(),
            private_participants: private.into_iter().map(|m| m.participant_id).collect(),
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    let original = store.admit_transition(&key, request).unwrap();
    assert_eq!(original.state, OperationState::Accepted);
    let (lease, _) = store
        .claim_transition(&key, "consult", 60)
        .unwrap()
        .unwrap();
    let interrupted = store
        .advance_transition(&key, &lease, OperationState::Interrupted)
        .unwrap();
    assert_eq!(interrupted.state, OperationState::Interrupted);
    assert!(interrupted.effects.is_empty());
    let evidence = store
        .record_transition_evidence(
            &key,
            "consult",
            "failed-before-submission",
            EvidenceSource::OperatorAttestation,
            ReconcileOutcome::Failed,
            None,
        )
        .unwrap();
    let sql = Connection::open(&path).unwrap();
    sql.execute_batch(
        "CREATE TRIGGER require_reconciliation_at_insert BEFORE INSERT ON journal
         WHEN NEW.kind='operation_updated' AND json_extract(NEW.data_json,'$.state')='failed'
          AND json_type(NEW.data_json,'$.decision_record_id') IS NOT 'text'
         BEGIN SELECT RAISE(ABORT,'missing reconciliation on append'); END;",
    )
    .unwrap();
    calibrate(&store, &pilot);
    let advance = reconcile("resolve-interrupted", &evidence);
    let first = measured(&pilot, &store, &key, &advance, "new");
    let target = get(&store, &key, "consult");
    assert_eq!(target.record_id, original.record_id);
    assert_eq!(target.revision, interrupted.revision + 1);
    assert_eq!(target.state, OperationState::Failed);
    verify_reconciliation(&sql, &first, &target, &evidence, true);

    let count = journal_count(&sql);
    let forged = reconcile("confirm-failed", "unattributed");
    assert_eq!(
        store
            .execute_operation_action(&key, forged.clone())
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(journal_count(&sql), count);
    let confirm = reconcile("confirm-failed", &evidence);
    let second = measured(&pilot, &store, &key, &confirm, "new");
    assert_ne!(second.record_id, first.record_id);
    assert_eq!(get(&store, &key, "consult"), target);
    verify_reconciliation(&sql, &second, &target, &evidence, false);
    assert_eq!(journal_count(&sql), count + 1);
    drop(observers);
    drop(store);

    let reopened = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    reopened.load_runtime_memberships().unwrap();
    publish_roster(&reopened, &owner_key, &cid);
    verify_replay(&pilot, &reopened, &sql, &key, &advance, &first, &target);
    verify_replay(&pilot, &reopened, &sql, &key, &confirm, &second, &target);
    assert_eq!(
        reopened
            .execute_operation_action(&key, forged)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(journal_count(&sql), count + 1);
}
