//! One target-only grant, no catalogue load, no mutation of stream revision.
use super::*;
use crate::connection_control::tests::control_receipt::Attempt;
use connect_protocol::native_streams::{Command, Intent, QualityObservation};
use std::time::Duration;

#[tokio::test]
async fn quality_settlement_is_bound_to_the_issued_cadence_and_current_target() {
    let mut f = Fixture::new();
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    if !scope.operations.iter().any(|s| s == "connection.update") {
        scope.operations.push("connection.update".into());
    }
    f.keys[0] = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
    let db = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    f.store.bind_session_writer(&db).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let host = f.durable_principal(&db, 0).await;
    let (lease, mut signed) = role_wake::activate_signed(&f, &db, host, 0).await;
    let origin = lease.origin();
    let mut wire = Intent {
        command: Command::Update,
        operation_id: "quality".into(),
        session_id: origin.session_id().into(),
        conversation_id: origin.conversation_id().into(),
        connection_id: origin.connection_id().into(),
        by_participant: None,
        expected_revision: Some(1),
        payload: serde_json::json!({"action":"quality","quality_interval_ms":700}),
    };
    for revision in [2, 1] {
        wire.operation_id = format!("quality-{revision}");
        wire.expected_revision = Some(revision);
        signed.command = crate::PeerCommand::NativeStream(wire.clone());
        let proof = f
            .store
            .admit_session_control_peer(
                &signed,
                &crate::AuthorityWait::new(Duration::from_secs(1)),
                None,
            )
            .unwrap()
            .unwrap();
        let control = f.store.prepare_session_control(&proof).unwrap();
        let mut slot = control.reserve(&f.store, &proof).unwrap();
        let issued = Attempt::begin(&db, &control).await;
        let mut observed = QualityObservation {
            connection_id: wire.connection_id.clone(),
            connection_generation: origin.generation(),
            stream_revision: revision,
            resources_changed: false,
            quality_interval_ms: 700,
        };
        let (aborted, mut lost) = issued.finish(&observed, true).await;
        assert!(slot.publish(&control, &mut lost, &aborted).is_err());
        let _writer = f.store.connection().unwrap();
        if revision == 2 {
            assert!(control.local_update_read(&f.store, &proof).is_err());
            assert!(issued.dispatch(&mut slot, &control).is_err());
            continue;
        }
        let read = control.local_update_read(&f.store, &proof).unwrap();
        assert!(read.current());
        assert_eq!(read.target().connection.connection_id, wire.connection_id);
        issued.dispatch(&mut slot, &control).unwrap();
        let (row, mut receipt) = issued.finish(&observed, false).await;
        let mut altered = row.clone();
        observed.quality_interval_ms = 1800;
        altered.outcome = Some(serde_json::to_vec(&observed).unwrap());
        assert!(slot.publish(&control, &mut receipt, &altered).is_err());
        observed.quality_interval_ms = 700;
        observed.connection_generation += 1;
        altered.outcome = Some(serde_json::to_vec(&observed).unwrap());
        assert!(slot.publish(&control, &mut receipt, &altered).is_err());
        slot.publish(&control, &mut receipt, &row).unwrap();
        assert!(slot.publish(&control, &mut receipt, &row).is_err());
        drop(slot);
        assert_eq!(control.stream_revision(), 1);
        assert!(control.reserve(&f.store, &proof).is_ok());
    }
    wire.operation_id = "quality-without-proof".into();
    signed.command = crate::PeerCommand::NativeStream(wire.clone());
    {
        let proof = f
            .store
            .admit_session_control_peer(
                &signed,
                &crate::AuthorityWait::new(Duration::from_secs(1)),
                None,
            )
            .unwrap()
            .unwrap();
        let control = f.store.prepare_session_control(&proof).unwrap();
        let issued = Attempt::begin(&db, &control).await;
        issued
            .baseline(&QualityObservation {
                connection_id: wire.connection_id.clone(),
                connection_generation: origin.generation(),
                stream_revision: 1,
                resources_changed: false,
                quality_interval_ms: 700,
            })
            .await;
    }
    wire.operation_id = "hold".into();
    wire.payload =
        serde_json::json!({"action":"hold","streams":["voice"],"details":{"direction":"sendonly"}});
    signed.command = crate::PeerCommand::NativeStream(wire.clone());
    let proof = f
        .store
        .admit_session_control_peer(
            &signed,
            &crate::AuthorityWait::new(Duration::from_secs(1)),
            None,
        )
        .unwrap()
        .unwrap();
    let control = f.store.prepare_session_control(&proof).unwrap();
    let mut slot = control.reserve(&f.store, &proof).unwrap();
    let issued = Attempt::begin(&db, &control).await;
    issued.dispatch(&mut slot, &control).unwrap();
    let mut observed = serde_json::json!({
        "connection_id":wire.connection_id, "connection_generation":1,
        "stream_revision":2, "resources_changed":false, "action":"hold",
        "gate_streams":[{
            "binding":{"stream_id":"voice","medium":"audio","direction":"sendrecv",
                "codec":{"name":"pcmu","params":{}},"stream_local_id":1,
                "stream_generation":1,"connection_generation":1},
            "state":"active","source_muted":false,"held_direction":"recvonly"
        }]
    });
    let (row, mut receipt) = issued.finish(&observed, false).await;
    let mut altered = row.clone();
    observed["gate_streams"][0]["held_direction"] = serde_json::json!("sendonly");
    altered.outcome = Some(serde_json::to_vec(&observed).unwrap());
    assert!(slot.publish(&control, &mut receipt, &altered).is_err());
    assert!(control.check(&f.store, &proof).is_ok());
    let _writer = f.store.connection().unwrap();
    // Core made this hold and then moved somebody else, before either of the
    // two is recorded here. The hold keeps its own revision, and the move's
    // step follows it.
    origin.observe_other_move(2, 3, Vec::new()).unwrap();
    slot.publish(&control, &mut receipt, &row).unwrap();
    assert_eq!(origin.retained_stream_revision_for_test().unwrap(), 2);
    assert!(control.check(&f.store, &proof).is_err());
    drop(slot);
    let newer = f.store.prepare_session_control(&proof).unwrap();
    assert_eq!(newer.stream_revision(), 3);
    assert!(!newer.revision_matches());
}
