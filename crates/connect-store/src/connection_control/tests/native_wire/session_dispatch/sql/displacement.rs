//! Exercise real credential issuance and successful keyed reads on the
//! same Store, with no authority or enrollment change for the active actor.
use super::*;
use connect_protocol::native_streams::{Command, Intent};

#[tokio::test]
async fn signed_controls_keep_their_origin_after_unrelated_credential_reads_and_writes() {
    let _exclusive = exclusive_unit_test();
    let pilot = PilotRun::start();
    let mut f = Fixture::new();
    let store = &f.store;
    let actor = store.revalidate(&f.keys[1]).unwrap().identity_id;
    f.keys[1] = store
        .issue(&actor, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let other = store.create_identity("unrelated").unwrap().id;
    let mut credentials = Vec::new();
    for _ in 0..2049 {
        credentials.push(
            store
                .issue(&other, Scope::operator(), crate::now() + 600)
                .unwrap()
                .id,
        );
    }
    let writer = open(&f);
    let _watcher = store.start_media_authorization_watcher().unwrap();
    store.bind_session_writer(&writer).unwrap();
    store.load_runtime_memberships().unwrap();
    store.endpoint_directory().unwrap();
    let owner = writer
        .write(|tx| {
            let tenant = tx.provision_tenant("tenant")?;
            tx.provision_principal(tenant, "guest")
        })
        .await
        .unwrap()
        .value;
    let (lease, mut signed) = role_wake::activate_signed(&f, &writer, owner, 1).await;
    let origin = lease.origin();
    signed.command = crate::PeerCommand::NativeStream(Intent {
        command: Command::End,
        operation_id: "after-displacement".into(),
        conversation_id: origin.conversation_id().into(),
        session_id: origin.session_id().into(),
        connection_id: origin.connection_id().into(),
        expected_revision: Some(1),
        by_participant: None,
        payload: serde_json::json!({"reason_code":1000,"reason":"finished"}),
    });
    store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let check = |case: &str| {
        let before = thread_snapshot();
        let proof = store
            .admit_session_control_peer(&signed, &AuthorityWait::new(Duration::from_secs(3)), None)
            .unwrap()
            .unwrap();
        let plan = store.prepare_session_control(&proof).unwrap();
        assert!(Arc::ptr_eq(plan.origin(), origin));
        assert_eq!(proof.offer_record(), Some(origin.offer_record_id()));
        let cost = thread_snapshot().since(before);
        eprintln!("Live signed End {case} Store={cost:?}");
        assert_eq!(cost.dml, 0);
        cost.statements
    };
    check("initial");
    assert_eq!(check("warm"), 0);
    let before = thread_snapshot();
    for credential in &credentials {
        assert_eq!(
            store
                .credential_metadata(credential)
                .unwrap()
                .actor
                .identity_id,
            other
        );
    }
    let pressure = thread_snapshot().since(before);
    eprintln!(
        "Unrelated positive credential loads={} Store={pressure:?}",
        credentials.len()
    );
    assert!(pressure.select >= 8192);
    check("after displacement");
    assert_eq!(check("again warm"), 0);
    store
        .issue(&other, Scope::operator(), crate::now() + 600)
        .unwrap();
    check("after unrelated issuance");
    assert!(lease.current());
}
