//! Control grants must recheck the exact actor, even after another handle
//! classified the operation.
use super::*;
use connect_protocol::native_streams::{Command, Intent};
use connect_protocol::provisioning::ProvisioningCommand;

fn wait() -> AuthorityWait {
    AuthorityWait::new(Duration::from_secs(3))
}

async fn activate(
    f: &mut Fixture,
    writer: &Arc<durable::Durable>,
    end: bool,
) -> (crate::SessionOfferLease, PeerAuthorityRequest) {
    let actor = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let mut scope = Scope {
        operations: vec!["connection.offer".into()],
        recipients: vec!["*".into()],
    };
    if end {
        scope.operations.push("connection.end".into());
    }
    f.keys[1] = f.store.issue(&actor, scope, crate::now() + 300).unwrap().id;
    f.store.bind_session_writer(writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let principal = f.durable_principal(&writer, 1).await;
    let (lease, mut request) = role_wake::activate_signed(f, writer, principal, 1).await;
    let origin = lease.origin();
    request.command = crate::PeerCommand::NativeStream(Intent {
        command: Command::End,
        operation_id: "signed-end".into(),
        conversation_id: origin.conversation_id().into(),
        session_id: origin.session_id().into(),
        connection_id: origin.connection_id().into(),
        expected_revision: Some(1),
        by_participant: None,
        payload: serde_json::json!({"reason_code":1000,"reason":"finished"}),
    });
    (lease, request)
}

fn grant(f: &Fixture, request: &PeerAuthorityRequest) -> crate::Result<PeerAuthorityGuard> {
    f.store
        .admit_session_control_peer(request, &wait(), None)?
        .ok_or_else(crate::Error::forbidden)
}

#[tokio::test]
async fn unrelated_issuer_noop_and_rollback_leave_the_active_signer_unchanged() {
    let _exclusive = exclusive_unit_test();
    let pilot = PilotRun::start();
    let mut f = Fixture::new();
    let writer = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let (lease, request) = activate(&mut f, &writer, true).await;
    let metadata = || {
        f.store
            .session_control_metadata(&f.keys[1], &request, &wait())
            .unwrap()
    };
    let original = metadata();
    let other = f
        .store
        .issue(
            &original.actor.identity_id,
            Scope::operator(),
            crate::now() + 600,
        )
        .unwrap();
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let unchanged = || {
        let before = thread_snapshot();
        assert_eq!(metadata().actor.expires_at, original.actor.expires_at);
        let proof = grant(&f, &request).unwrap();
        let plan = f.store.prepare_session_control(&proof).unwrap();
        assert!(Arc::ptr_eq(plan.origin(), lease.origin()));
        assert_eq!(thread_snapshot().since(before).statements, 0);
    };
    unchanged();
    f.set_operations(&other.id, &["connection.offer".to_owned()]);
    unchanged();
    f.revoke_key(&other.id);
    unchanged();
    // A revocation that cannot be recorded withdraws nothing.
    f.store
        .connection()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fixture_grant_outage BEFORE INSERT ON durable_journal_facts
             BEGIN SELECT RAISE(ABORT,'controlled outage'); END;",
        )
        .unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    assert!(f.store.revoke(&admin, &f.keys[1]).is_err());
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fixture_grant_outage")
        .unwrap();
    unchanged();
    assert!(lease.current());
    // The same revocation withdraws the signer once it is recorded.
    f.revoke_key(&f.keys[1]);
    assert!(!lease.current());
    assert!(grant(&f, &request).is_err());
}

#[tokio::test]
async fn a_reduced_permission_fences_the_original_and_every_new_grant() {
    let mut f = Fixture::new();
    let writer = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let (denied, request) = activate(&mut f, &writer, false).await;
    assert!(denied.current());
    assert_eq!(grant(&f, &request).err().unwrap().code, "forbidden");
    let mut f = Fixture::new();
    let writer = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let (lease, request) = activate(&mut f, &writer, true).await;
    let permitted = || {
        f.store
            .session_control_metadata(&f.keys[1], &request, &wait())
            .unwrap()
            .actor
            .permits("connection.end")
    };
    assert!(permitted());
    drop(grant(&f, &request).unwrap());
    f.drop_operation(&f.keys[1], "connection.end");
    assert!(!lease.current());
    assert!(grant(&f, &request).is_err());
    assert!(!permitted());
}

#[tokio::test]
async fn revocation_after_classification_never_grants_a_new_command() {
    for kind in ["device", "key", "credential"] {
        let mut f = Fixture::new();
        let writer = open(&f);
        let _watcher = f.store.start_media_authorization_watcher().unwrap();
        let (lease, request) = activate(&mut f, &writer, true).await;
        let original = f
            .store
            .session_control_metadata(&f.keys[1], &request, &wait())
            .unwrap();
        let proof = grant(&f, &request).unwrap();
        let plan = f.store.prepare_session_control(&proof).unwrap();
        drop(proof);
        let operation_id = format!("withdraw-{kind}");
        let withdraw = match kind {
            "device" => ProvisioningCommand::RevokeDevice {
                operation_id,
                device_id: request.device.id.clone(),
                expected_revision: 0,
            },
            "key" => ProvisioningCommand::RevokeSigningKey {
                operation_id,
                key_id: request.key_id.clone(),
                expected_revision: 0,
            },
            _ => ProvisioningCommand::RevokeCredential {
                operation_id,
                credential_id: original.actor.credential_id,
            },
        };
        f.store.execute_provisioning(&f.admin, withdraw).unwrap();
        assert!(!lease.current());
        assert_eq!(plan.origin().session_offer_live(), Some(false));
        assert!(grant(&f, &request).is_err());
    }
}
