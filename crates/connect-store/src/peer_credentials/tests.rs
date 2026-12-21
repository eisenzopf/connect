#![allow(clippy::unwrap_used)]
use super::*;
use crate::{PeerDeviceClaim, Scope};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn key(name: &str, identity: &str, credential: &str) -> ProvisioningCommand {
    let pair = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(pair.as_ref()).unwrap();
    ProvisioningCommand::SigningKey {
        operation_id: format!("bind-{name}"),
        identity_id: identity.into(),
        credential_id: credential.into(),
        device_id: "device".into(),
        key_id: name.into(),
        algorithm: SigningAlgorithm::EdDSA,
        public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
        not_before: now() - 1,
        expires_at: now() + 300,
        expected_revision: None,
    }
}

fn check(store: &Store, credential: &str, id: &str, allowed: bool) {
    let meta = store.credential_metadata(credential).unwrap();
    let resolved = store.resolve_peer_signing_key(credential, &meta.tenant_id, id, "EdDSA");
    let identity = store.resolve_identity_signing_key(
        &meta.actor.identity_id,
        &meta.installation_id,
        id,
        "EdDSA",
    );
    let mut conn = store.connection().unwrap();
    let tx = conn.transaction().unwrap();
    let mut device = PeerDeviceClaim {
        id: "device".into(),
        kind: "desktop".into(),
        platform: "fixture".into(),
    };
    let proof = signed_credential(&tx, credential, None, &device, id, "EdDSA");
    assert_eq!(resolved.is_ok(), allowed);
    assert_eq!(identity.is_ok(), allowed);
    assert_eq!(proof.is_ok(), allowed);
    if let Ok((_, key)) = proof {
        assert_eq!(key.public_key, resolved.unwrap().public_key);
        assert_eq!(key.public_key, identity.unwrap().public_key);
    }
    device.platform = "other".into();
    assert!(signed_credential(&tx, credential, None, &device, id, "EdDSA").is_err());
}

#[test]
fn bootstrap_signatures_follow_current_grants_in_transactions_and_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize(&path, Default::default()).unwrap();
    // These rows predate the first signed assignment. Activate capacity
    // independently so mounting the journal remains part of the test.
    store
        .session_capacity(crate::runtime_transition_journal())
        .unwrap();
    assert!(!store.has_session_journal());
    let subject = store.create_identity("owner").unwrap().id;
    let admin = store
        .issue(&subject, Scope::operator(), now() + 600)
        .unwrap()
        .id;
    let user = store
        .issue(
            &subject,
            Scope::collaboration(vec!["*".into()]),
            now() + 600,
        )
        .unwrap()
        .id;
    store
        .import_provisioning_for_test(
            &admin,
            ProvisioningCommand::Endpoint {
                operation_id: "device".into(),
                identity_id: subject.clone(),
                device: DeviceSpec {
                    id: "device".into(),
                    kind: "desktop".into(),
                    platform: "fixture".into(),
                },
                transport: EndpointTransport::Quic,
                address: "quic://localhost:4444".into(),
                capabilities: vec!["data".into()],
                secret_ref: None,
            },
        )
        .unwrap();
    store
        .import_provisioning_for_test(&admin, key("first", &subject, &user))
        .unwrap();
    store
        .import_provisioning_for_test(&admin, key("second", &subject, &user))
        .unwrap();
    crate::identity::test_installation(&path);
    let writer = crate::artifacts::bind_test_writer(&store, &[&subject]);
    store.load_runtime_memberships().unwrap();
    check(&store, &user, "first", true);
    store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeSigningKey {
                operation_id: "withdraw".into(),
                key_id: "first".into(),
                expected_revision: 0,
            },
        )
        .unwrap();
    check(&store, &user, "first", false);
    store
        .execute_provisioning(&admin, key("third", &subject, &user))
        .unwrap();
    check(&store, &user, "first", false);
    check(&store, &user, "second", true);
    check(&store, &user, "third", true);
    assert!(store
        .resolve_peer_signing_key(&admin, "tnt_default", "third", "EdDSA")
        .is_err());
    drop(writer);
    drop(store);
    let store = Store::open_owned_for_test(&path, Default::default()).unwrap();
    let writer = crate::artifacts::bind_test_writer(&store, &[]);
    store.load_runtime_memberships().unwrap();
    check(&store, &user, "first", false);
    check(&store, &user, "second", true);
    check(&store, &user, "third", true);
    store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeDevice {
                operation_id: "retire".into(),
                device_id: "device".into(),
                expected_revision: 0,
            },
        )
        .unwrap();
    check(&store, &user, "second", false);
    check(&store, &user, "third", false);
    drop(writer);
    drop(store);
    let store = Store::open_owned_for_test(&path, Default::default()).unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    store.load_runtime_memberships().unwrap();
    for id in ["first", "second", "third"] {
        check(&store, &user, id, false)
    }
    let parents:i64=store.connection().unwrap().query_row(
        "SELECT COUNT(*) FROM main.peer_signing_keys k JOIN main.devices d ON k.device_id=d.id
         JOIN main.credential_signing_keys b ON k.key_id=b.key_id WHERE k.revoked=0 AND d.revoked=0 AND b.credential_id=?1",
        [&user],|r|r.get(0),
    ).unwrap();
    assert_eq!(
        parents, 2,
        "unchanged bootstrap rows cannot restore a withdrawn binding"
    );
}

#[cfg(feature = "test-support")]
#[test]
fn bootstrap_scope_requires_authenticated_replay_before_reusing_an_original_grant() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize(&path, Default::default()).unwrap();
    // These rows predate the first signed assignment. Activate capacity
    // independently so mounting the journal remains part of the test.
    store
        .session_capacity(crate::runtime_transition_journal())
        .unwrap();
    assert!(!store.has_session_journal());
    let subject = store.create_identity("subject").unwrap().id;
    let admin = store
        .issue(&subject, Scope::operator(), now() + 600)
        .unwrap()
        .id;
    let user = store
        .issue(
            &subject,
            Scope::collaboration(vec!["*".into()]),
            now() + 600,
        )
        .unwrap()
        .id;
    let prior = store.revalidate(&user).unwrap().scope.operations;
    let reduced = vec!["dtmf.receive".to_string()];
    assert_ne!(prior, reduced);
    crate::identity::test_installation(&path);
    let writer = crate::artifacts::bind_test_writer(&store, &[&subject]);
    store.load_runtime_memberships().unwrap();
    store
        .set_credential_operations_for_test(
            &store.revalidate(&admin).unwrap(),
            &subject,
            &user,
            &reduced,
        )
        .unwrap();
    assert_eq!(store.revalidate(&user).unwrap().scope.operations, reduced);
    drop(writer);
    drop(store);
    let store = Store::open(&path, Default::default()).unwrap();
    assert!(!store.has_session_journal());
    assert!(store.revalidate(&admin).is_ok());
    assert_eq!(store.revalidate(&user).unwrap_err().code, "unauthorized");
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    store.load_runtime_memberships().unwrap();
    assert_eq!(store.revalidate(&user).unwrap().scope.operations, reduced);
    let raw: String = store
        .connection()
        .unwrap()
        .query_row(
            "SELECT operations FROM main.credentials WHERE id=?1",
            [&user],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(serde_json::from_str::<Vec<String>>(&raw).unwrap(), prior);
}
