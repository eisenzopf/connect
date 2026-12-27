use super::*;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};
use crate::{PeerAuthorityGuard, PeerAuthorityRequest, PeerCommand, PeerDeviceClaim};

fn enrolled() -> (Fixture, PeerAuthorityRequest) {
    let f = Fixture::new(SigningAlgorithm::EdDSA, EnrollmentTransport::Quic);
    let offer = f.offer();
    let completed = f.complete(&offer);
    let actor = f
        .store
        .authenticate(&completed.credential.credential)
        .unwrap();
    let request = PeerAuthorityRequest {
        credentials: vec![actor.credential_id],
        device: PeerDeviceClaim {
            id: f.request.device.id.clone(),
            kind: f.request.device.kind.clone(),
            platform: f.request.device.platform.clone(),
        },
        key_id: f.request.key_id.clone(),
        algorithm: f.request.algorithm.as_str().into(),
        command: PeerCommand::Binding,
    };
    (f, request)
}

fn admit(store: &Store, request: &PeerAuthorityRequest) -> Result<PeerAuthorityGuard> {
    store.admit_peer_authority(request, &AuthorityWait::new(Duration::from_secs(2)))
}

#[test]
fn held_enrollment_reuses_the_fenced_binding_without_requerying_sql() {
    let _exclusive = exclusive_unit_test();
    let (f, request) = enrolled();
    let id = &request.credentials[0];
    let proof = admit(&f.store, &request).unwrap();
    let pilot = PilotRun::start();
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let before = thread_snapshot();
    f.store
        .connection()
        .unwrap()
        .query_row("SELECT count(*) FROM durable_journal_facts", [], |_| Ok(()))
        .unwrap();
    let control = thread_snapshot().since(before).statements;
    assert!(control > 0, "a statement on this thread must be counted");
    // The owner answers the ordinary lookup from its own state as well.
    let before = thread_snapshot();
    let current = f.store.enrollment_credential_binding(id).unwrap().unwrap();
    assert_eq!(thread_snapshot().since(before).statements, 0);
    let held = f.store.connection().unwrap();
    let before = thread_snapshot();
    for _ in 0..3 {
        let checked = f.store.held_peer_enrollment(&proof, id).unwrap().unwrap();
        assert_eq!(checked, &current);
    }
    let cost = thread_snapshot().since(before).statements;
    drop(held);
    assert_eq!(cost, 0);
    println!("control statements {control}, three held checks {cost}");
}

#[test]
fn an_expired_or_revoked_enrollment_cannot_replay_using_a_prior_binding() {
    let (f, request) = enrolled();
    let id = &request.credentials[0];
    let mut proof = admit(&f.store, &request).unwrap();
    let foreign =
        Store::initialize_owned_for_test(&f.dir.path().join("other.sqlite3"), Default::default())
            .unwrap();
    assert!(foreign.held_peer_enrollment(&proof, id).is_err());
    assert!(f
        .store
        .held_peer_enrollment(&proof, &f.admin.credential_id)
        .is_err());
    assert!(f.store.held_peer_enrollment(&proof, id).unwrap().is_some());
    assert!(proof.limit_expiry(crate::now()).is_err());
    assert!(f.store.held_peer_enrollment(&proof, id).is_err());
    drop(proof);
    let replay = admit(&f.store, &request).unwrap();
    assert!(f.store.held_peer_enrollment(&replay, id).unwrap().is_some());
    drop(replay);
    f.store.revoke(&f.admin, id).unwrap();
    assert!(admit(&f.store, &request).is_err());
}

#[test]
fn another_current_device_and_key_cannot_replay_the_enrolled_binding() {
    let (f, mut request) = enrolled();
    let original = request.clone();
    let id = request.credentials[0].clone();
    let provision = |command| {
        f.store
            .execute_provisioning(&f.admin.credential_id, command)
            .unwrap()
    };
    request.device.id = "other-device".into();
    request.key_id = "other-key".into();
    provision(ProvisioningCommand::Endpoint {
        operation_id: "other-endpoint".into(),
        identity_id: f.request.identity_id.clone(),
        device: DeviceSpec {
            id: request.device.id.clone(),
            kind: request.device.kind.clone(),
            platform: request.device.platform.clone(),
        },
        transport: EndpointTransport::Quic,
        address: "quic://localhost:4881".into(),
        capabilities: vec!["data".into()],
        secret_ref: None,
    });
    // The Session owner never lets a second key stand in for the enrolled
    // one, so the other key's own credential proves that it is a live key of
    // the same person. A third key claims the enrolled credential directly.
    let ordinary = f
        .store
        .issue(
            &f.request.identity_id,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 600,
        )
        .unwrap()
        .id;
    for (key_id, credential_id, seed) in [("other-key", &ordinary, 42), ("claiming-key", &id, 43)] {
        provision(ProvisioningCommand::SigningKey {
            operation_id: format!("provision-{key_id}"),
            identity_id: f.request.identity_id.clone(),
            credential_id: credential_id.clone(),
            device_id: request.device.id.clone(),
            key_id: key_id.into(),
            algorithm: SigningAlgorithm::EdDSA,
            public_key: Key::Ed(ed25519_dalek::SigningKey::from_bytes(&[seed; 32])).public(),
            not_before: crate::now() - 1,
            expires_at: crate::now() + 300,
            expected_revision: None,
        });
    }
    // Cryptographic ownership exists but credential-to-key admission is stricter.
    let mut original_proof = admit(&f.store, &original).unwrap();
    let resolve = |key_id: &str| {
        f.store.resolve_identity_signing_key(
            &f.request.identity_id,
            &original_proof.metadata.installation_id,
            key_id,
            &request.algorithm,
        )
    };
    let other_key = resolve("other-key").unwrap();
    assert_eq!(other_key.device_id, request.device.id);
    assert_eq!(resolve("claiming-key").unwrap_err().code, "forbidden");
    let mut own = request.clone();
    own.credentials = vec![ordinary];
    drop(admit(&f.store, &own).unwrap());
    for key_id in ["other-key", "claiming-key"] {
        let mut replay = request.clone();
        replay.key_id = key_id.into();
        assert_eq!(
            admit(&f.store, &replay).unwrap_err().code,
            "forbidden",
            "{key_id}"
        );
    }
    assert!(f
        .store
        .held_peer_enrollment(&original_proof, &id)
        .unwrap()
        .is_some());
    original_proof.key = other_key;
    assert!(f.store.held_peer_enrollment(&original_proof, &id).is_err());
}
