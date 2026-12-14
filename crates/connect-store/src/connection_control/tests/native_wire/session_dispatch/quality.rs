//! One target-only grant, no catalogue load, no mutation of stream revision.
use super::*;
use connect_protocol::native_streams::{Command, Intent};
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
    let host = db
        .write(|tx| {
            let tenant = tx.provision_tenant("tenant")?;
            tx.provision_principal(tenant, "host")
        })
        .await
        .unwrap()
        .value;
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
        assert!(slot.confirm_quality(&control, 700).is_err());
        let _writer = f.store.connection().unwrap();
        if revision == 2 {
            assert!(control.local_update_read(&f.store, &proof).is_err());
            assert!(slot.dispatch(&control).is_err());
            continue;
        }
        let read = control.local_update_read(&f.store, &proof).unwrap();
        assert!(read.current());
        assert_eq!(read.target().connection.connection_id, wire.connection_id);
        slot.dispatch(&control).unwrap();
        assert!(slot.confirm_quality(&control, 1800).is_err());
        slot.confirm_quality(&control, 700).unwrap();
        assert!(slot.confirm_quality(&control, 700).is_err());
        drop(slot);
        assert_eq!(control.stream_revision(), 1);
        assert!(control.reserve(&f.store, &proof).is_ok());
    }
}
