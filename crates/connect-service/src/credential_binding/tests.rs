use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_protocol::provisioning::{
    DeviceSpec, EndpointTransport, ProvisioningCommand, SigningAlgorithm,
};
use connect_store::{AuthorityWait, PeerAuthorityRequest, PeerCommand, PeerDeviceClaim, Scope};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::time::{Duration, UNIX_EPOCH};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_principal_requires_the_admitted_bearer_floor_assurance_and_lifetime() {
    let dir = tempfile::tempdir().unwrap();
    let store = std::sync::Arc::new(
        Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap(),
    );
    let identity = store.create_identity("principal").unwrap().id;
    let now = chrono::Utc::now().timestamp();
    let id = store
        .issue(&identity, Scope::operator(), now + 600)
        .unwrap()
        .id;
    let _host = crate::session_runtime::durable_open::test_session_host(store.clone()).await;
    let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
    let device = DeviceSpec {
        id: "peer".into(),
        kind: "desktop".into(),
        platform: "macos".into(),
    };
    for command in [
        ProvisioningCommand::Endpoint {
            operation_id: "device".into(),
            identity_id: identity.clone(),
            device: device.clone(),
            transport: EndpointTransport::Quic,
            address: "quic://localhost:4433".into(),
            capabilities: vec!["data".into()],
            secret_ref: None,
        },
        ProvisioningCommand::SigningKey {
            operation_id: "signer".into(),
            identity_id: identity.clone(),
            credential_id: id.clone(),
            device_id: device.id.clone(),
            key_id: "key".into(),
            algorithm: SigningAlgorithm::EdDSA,
            public_key: URL_SAFE_NO_PAD.encode(key.public_key().as_ref()),
            not_before: now - 1,
            expires_at: now + 300,
            expected_revision: None,
        },
    ] {
        store.execute_provisioning(&id, command).unwrap();
    }
    let request = PeerAuthorityRequest {
        credentials: vec![id.clone()],
        device: PeerDeviceClaim {
            id: device.id,
            kind: device.kind,
            platform: device.platform,
        },
        key_id: "key".into(),
        algorithm: "EdDSA".into(),
        command: PeerCommand::Binding,
    };
    let mut proof = store
        .admit_peer_authority(&request, &AuthorityWait::new(Duration::from_secs(2)))
        .unwrap();
    let principal = crate::authentication::canonical_principal(&proof.metadata).unwrap();
    let issued = UNIX_EPOCH + Duration::from_secs(proof.metadata.issued_at as u64);
    let bearer = ValidatedBearer::new(principal.clone(), Some(id.clone()), Some(issued)).unwrap();
    let binding = StoreCredentialBinding::from_peer(&proof, &bearer).unwrap();
    assert_eq!(binding.authorize_held(&proof, &principal).unwrap(), id);
    assert!(store.held_peer_enrollment(&proof, &id).unwrap().is_none());
    for change in 0..7 {
        let mut altered = principal.clone();
        match change {
            0 => altered.subject = "foreign".into(),
            1 => altered.issuer = Some("foreign".into()),
            2 => altered.tenant = Some("foreign".into()),
            3 => altered.scopes.push("unknown".into()),
            4 => altered
                .scopes
                .retain(|s| s != connect_protocol::REQUIRED_SCOPE),
            5 => altered.expires_at = Some(chrono::Utc::now()),
            _ => {
                altered.assurance = rvoip_core::IdentityAssurance::UserAuthorized {
                    identity: rvoip_core::ids::IdentityId::from_string(&identity),
                    user_id: rvoip_core::ids::IdentityId::from_string("other"),
                    scopes: vec![],
                }
            }
        }
        assert!(
            binding.authorize_held(&proof, &altered).is_err(),
            "variant {change}"
        );
    }
    let mut narrow = bearer.clone();
    narrow
        .principal
        .scopes
        .retain(|s| s != connect_protocol::REQUIRED_SCOPE);
    let reduced = StoreCredentialBinding::from_peer(&proof, &narrow).unwrap();
    assert!(reduced.authorize_held(&proof, &narrow.principal).is_err());
    assert!(proof.limit_expiry(now).is_err());
    assert!(binding.authorize_held(&proof, &principal).is_err());
}

#[tokio::test]
async fn subscription_release_remembers_early_ack_and_wakes_only_its_own_waiter() {
    use tokio::sync::Notify;
    let lane = || {
        let release = SubscriptionRelease::default();
        let signal = release.0.get_or_init(|| Arc::new(Notify::new())).clone();
        (release, signal)
    };
    let (ack, first) = lane();
    let (later, second) = lane();
    drop(ack);
    let next = second.notified();
    tokio::pin!(next);
    next.as_mut().enable();
    tokio::select! {
        biased;
        _ = &mut next => panic!("another ACK released this registration"),
        _ = first.notified() => (),
        _ = tokio::time::sleep(Duration::from_secs(1)) => panic!("lost the early ACK"),
    }
    drop(later);
    tokio::time::timeout(Duration::from_secs(1), next)
        .await
        .expect("registered reader missed release");
}
