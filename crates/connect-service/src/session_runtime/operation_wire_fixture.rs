//! Exercise the normal signed peer policy, verifier and canonical handler
//! against an installation with its own provisioned controller.
use super::durable_open::TestStore;
use crate::{CanonicalHandler, Service, StoreKeyResolver};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_protocol::provisioning::*;
use ring::signature::{Ed25519KeyPair, KeyPair};
use rvoip_auth_core::sig9421::*;
use rvoip_uctp::v2::auth_dispatch::*;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(crate) async fn signed(
    service: &Arc<Service>,
    world: &TestStore,
    credential: rvoip_auth_core::bearer::ValidatedBearer,
    request: &Value,
) -> Value {
    let now = chrono::Utc::now().timestamp();
    let key = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let public = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
    for command in [
        ProvisioningCommand::Endpoint {
            operation_id: "controller-device".into(),
            identity_id: world.owner.clone(),
            device: DeviceSpec {
                id: "desktop".into(),
                kind: "desktop".into(),
                platform: "fixture".into(),
            },
            transport: EndpointTransport::Quic,
            address: "quic://localhost:4444/controller".into(),
            capabilities: vec!["data".into()],
            secret_ref: None,
        },
        ProvisioningCommand::SigningKey {
            operation_id: "controller-key".into(),
            identity_id: world.owner.clone(),
            credential_id: credential.token_id.clone().unwrap(),
            device_id: "desktop".into(),
            key_id: "key".into(),
            algorithm: SigningAlgorithm::EdDSA,
            public_key: URL_SAFE_NO_PAD.encode(public.public_key().as_ref()),
            not_before: now - 1,
            expires_at: now + 300,
            expected_revision: None,
        },
    ] {
        world
            .store
            .execute_provisioning(&world.key, command)
            .unwrap();
    }
    let signer = Sig9421Signer::ed25519("key", key.as_ref()).unwrap();
    let device = serde_json::from_value(
        json!({"id":"desktop","kind":"desktop","platform":"fixture","sdk_version":"fixture"}),
    )
    .unwrap();
    let policy = service.canonical_peer_authority(8, None).await.unwrap();
    let held = policy
        .invocation_authority(credential.clone(), device)
        .unwrap();
    let verifier = Arc::new(Sig9421Verifier::new(StoreKeyResolver::new(
        world.store.clone(),
    )));
    let dispatch = AuthenticatedDispatch::new(
        credential.principal,
        verifier,
        held,
        CancellationToken::new(),
        8,
    )
    .unwrap();
    let bytes = serde_json::to_vec(&signer.sign(request).unwrap()).unwrap();
    let handler = CanonicalHandler::new(service.clone());
    let response = dispatch
        .dispatch(
            &bytes,
            handler.as_ref(),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
    match response {
        DispatchOutcome::Handled(reply) => reply.original().clone(),
        DispatchOutcome::HandledBatch(batch) => batch.into_envelopes()[0].original().clone(),
        DispatchOutcome::ReplyDelivered => panic!("expected an operation reply"),
    }
}
