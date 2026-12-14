//! Normal enrollment always inserts a fresh credential. A controlled
//! malformed assignment must not leave a previously direct credential
//! eligible to bypass enrollment's own current checks.
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_protocol::enrollment::{EnrollmentRequest, EnrollmentTransport};
use connect_protocol::provisioning::DeviceSpec;
use ring::signature::{Ed25519KeyPair, KeyPair};

#[tokio::test]
async fn an_existing_direct_issuer_never_survives_an_inconsistent_enrollment_link() {
    let mut f = Fixture::new();
    let writer = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let (lease, request) = activate(&mut f, &writer, true).await;
    let actor = f.store.revalidate(&f.keys[1]).unwrap();
    let key = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
    let enrollment = f
        .store
        .approve_enrollment(
            &f.admin,
            EnrollmentRequest {
                operation_id: "approve-other".into(),
                completion_operation_id: "claim-other".into(),
                identity_id: actor.identity_id,
                device: DeviceSpec {
                    id: "enrollment-other".into(),
                    kind: "desktop".into(),
                    platform: "fixture".into(),
                },
                key_id: "enrollment-key".into(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(key.public_key().as_ref()),
                transport: EnrollmentTransport::Quic,
                endpoint_address: "quic://enrollment.fixture.invalid:4443".into(),
                capabilities: vec!["control".into(), "data".into()],
                browser_origin: None,
                operations: vec!["send".into(), "operation.get".into()],
                recipients: vec![f.store.revalidate(&f.keys[0]).unwrap().identity_id],
                credential_expires_at: crate::now() + 600,
                challenge_expires_at: crate::now() + 300,
            },
        )
        .unwrap()
        .outcome()
        .unwrap()
        .enrollment_id
        .clone();
    assert!(lease.current());
    drop(grant(&f, &request).unwrap());
    const ASSIGN: &str =
        "UPDATE client_enrollments SET state='completed',credential_id=?2,issued_at=?3 WHERE id=?1";
    let params = rusqlite::params![enrollment, actor.credential_id, crate::now()];
    assert!(f
        .store
        .connection()
        .unwrap()
        .execute(ASSIGN, params)
        .is_err());
    assert_eq!(f.change_fixture().execute(ASSIGN, params).unwrap(), 1);
    assert!(f.store.credential_metadata(&actor.credential_id).is_err());
    assert!(f
        .store
        .session_control_metadata(&actor.credential_id, &request, &wait())
        .is_err());
    assert!(grant(&f, &request).is_err());
}
