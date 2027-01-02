//! Group `enrollment`: `EnrollmentClient::claim` against the real server.
//! A claim carries no sign-in: the signed proof of the approved key is the
//! right, so "without the right" is a claim whose approval was revoked.
use super::*;
use connect_client::enrollment::{
    EnrollmentClient, EnrollmentClientConfig, NativeEnrollment, NativeEnrollmentKey,
};
use connect_client::sdk::ApproveEnrollment;
use connect_client::ClientError;
use connect_protocol::enrollment::EnrollmentTransport;

async fn approved(
    f: &Fixture,
    admin: &AdministrativeClient,
    id: &str,
) -> (
    NativeEnrollment,
    connect_protocol::enrollment::EnrollmentOffer,
) {
    let key = NativeEnrollmentKey::generate(SigningAlgorithm::EdDSA).unwrap();
    let offer = admin
        .approve_enrollment(
            ApproveEnrollment {
                completion_operation_id: format!("complete-{id}"),
                identity_id: f.client.identity_id.clone(),
                device: DeviceSpec {
                    id: format!("device-{id}"),
                    kind: "desktop".into(),
                    platform: "wave3-fixture".into(),
                },
                key_id: format!("key-{id}"),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: key.public_key().into(),
                transport: EnrollmentTransport::Quic,
                endpoint_address: format!("quic://device.fixture.invalid:4443/{id}"),
                capabilities: vec!["control".into(), "data".into()],
                browser_origin: None,
                operations: vec!["operation.get".into()],
                recipients: vec![f.peer.identity_id.clone()],
                credential_expires_at: chrono::Utc::now().timestamp() + 240,
                challenge_expires_at: chrono::Utc::now().timestamp() + 120,
            },
            mutation(&format!("approve-{id}")),
        )
        .await
        .unwrap();
    let saved = NativeEnrollment::create(
        &f.temp.path().join(format!("enrollment-{id}")),
        offer.clone(),
        offer.request.clone(),
        key,
    )
    .unwrap();
    (saved, offer)
}
#[track_caller]
fn assert_code<T>(result: connect_client::Result<T>, code: &str) {
    match result {
        Err(ClientError::Application(error)) => assert_eq!(error.code, code),
        Err(other) => panic!("expected {code}, got {other:?}"),
        Ok(_) => panic!("expected {code}, the claim was answered"),
    }
}

pub(crate) async fn functions_match_http() {
    let f = Fixture::with_membership_scope("EdDSA", 16, true).await;
    let admin = administrative(&f, party(&f, &f.client.identity_id, 1, Scope::operator())).await;
    let client = EnrollmentClient::open(EnrollmentClientConfig {
        origin: format!("http://{}", f.server.http_address.unwrap()),
        trust_certificate: None,
        timeout_ms: 10_000,
    })
    .await
    .unwrap();

    // The result: the credential the approval named, and it signs in.
    let (saved, offer) = approved(&f, &admin, "w3-claim").await;
    let issued = client.claim(&saved).await.unwrap();
    assert_eq!(issued.enrollment_id, offer.enrollment_id);
    assert_eq!(issued.key_id, "key-w3-claim");
    assert_eq!(issued.credential.identity_id, f.client.identity_id);
    let actor = f
        .server
        .store
        .authenticate(&issued.credential.credential)
        .unwrap();
    assert_eq!(actor.credential_id, issued.credential.credential_id);
    // An exact repeat answers the same credential.
    let again = client.claim(&saved).await.unwrap();
    assert!(
        again == issued,
        "the repeat answers the original credential"
    );

    // Without the right: the approval was revoked before the claim.
    let (revoked, offer) = approved(&f, &admin, "w3-revoked").await;
    admin
        .revoke_enrollment(&offer.enrollment_id, mutation("w3-revoke-before-claim"))
        .await
        .unwrap();
    let refused = client.claim(&revoked).await;
    assert!(
        matches!(&refused, Err(connect_client::ClientError::Application(e)) if e.code == "forbidden"),
        "the claim is refused as forbidden"
    );

    // Wrong input: a proof made with another key than the approved one.
    let (_, offer) = approved(&f, &admin, "w3-other-key").await;
    let other = NativeEnrollmentKey::generate(SigningAlgorithm::EdDSA).unwrap();
    let mut forged = offer.clone();
    forged.request.public_key = other.public_key().into();
    let forged = NativeEnrollment::create(
        &f.temp.path().join("enrollment-w3-forged"),
        forged.clone(),
        forged.request.clone(),
        other,
    )
    .unwrap();
    let refused = client.claim(&forged).await;
    assert!(
        matches!(&refused, Err(connect_client::ClientError::Application(e)) if e.code == "forbidden"),
        "the claim is refused as forbidden"
    );

    admin.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
