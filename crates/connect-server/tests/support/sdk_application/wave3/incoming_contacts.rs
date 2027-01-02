//! Ground for the incoming contact functions: two conversations that both
//! claim one telephone number, so that a signed message from that number is
//! held for an administrator's decision. The message arrives as the provider
//! sends it, through the real callback listener.
use super::*;
use connect_connector_api::Connector;
use connect_server::canonical_messages::{
    CanonicalMessagesConfig, MessageAccount, TelnyxCallbacks,
};
use connect_store::{ProviderMessageEndpoint, Route};
use ed25519_dalek::{Signer, SigningKey};
use std::sync::Arc;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

const ASSISTANT: &str = "12345678-1234-1234-1234-123456789012";
const PHONE: &str = "+15555550101";
const SENDER: &str = "+15555550102";

pub(crate) struct Held {
    pub(crate) rooms: [String; 2],
    webhook: String,
    key: SigningKey,
    _provider: MockServer,
}
impl Held {
    /// One signed message from the shared number; the server holds it.
    pub(crate) async fn arrive(&self, id: &str) {
        let value = json!({"data":{"id":id,"event_type":"message.received","payload":{"id":format!("resource-{id}"),"from":{"phone_number":PHONE},"to":[{"phone_number":SENDER}],"text":"held for a decision"}}});
        let raw = serde_json::to_vec(&value).unwrap();
        let stamp = chrono::Utc::now().timestamp().to_string();
        let signature = self.key.sign(&[stamp.as_bytes(), b"|", &raw].concat());
        let answer = reqwest::Client::new()
            .post(&self.webhook)
            .header(
                "telnyx-signature-ed25519",
                STANDARD.encode(signature.to_bytes()),
            )
            .header("telnyx-timestamp", stamp)
            .body(raw)
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), 204);
    }
}

fn endpoint(
    f: &Fixture,
    root: &str,
    identity: &str,
    name: &str,
    transport: EndpointTransport,
    address: &str,
    secret: &str,
) -> String {
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .server
        .store
        .execute_provisioning(
            root,
            ProvisioningCommand::Endpoint {
                operation_id: format!("enroll-{name}"),
                identity_id: identity.into(),
                device: DeviceSpec {
                    id: format!("{name}-device"),
                    kind: "service".into(),
                    platform: "provider-message-fixture".into(),
                },
                transport,
                address: address.into(),
                capabilities: vec!["messaging".into()],
                secret_ref: Some(secret.into()),
            },
        )
        .unwrap()
    else {
        panic!("endpoint")
    };
    f.server
        .store
        .execute_provisioning(
            root,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("verify-{name}"),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "isolated-fixture".into(),
            },
        )
        .unwrap();
    endpoint_id
}

/// Configures the routes and restarts the server with the provider's
/// callback listener. The listeners keep their addresses.
pub(super) async fn prepare(mut f: Fixture) -> (Fixture, Held) {
    let store = f.server.store.clone();
    let root = store.authenticate(&f.admin).unwrap();
    let ProvisioningOutcome::Identity {
        identity_id: ai, ..
    } = store
        .execute_provisioning(
            &root.credential_id,
            ProvisioningCommand::Identity {
                operation_id: "message-ai".into(),
                alias: "message-ai".into(),
                kind: IdentityKind::Ai,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!("identity")
    };
    let until = chrono::Utc::now().timestamp() + 900;
    let key = store.issue(&ai, Scope::operator(), until).unwrap();
    let alice = store
        .issue(&f.client.identity_id, Scope::operator(), until)
        .unwrap();
    let mut native = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut rooms = Vec::new();
    for name in ["w3-provider-room", "w3-provider-overlap-room"] {
        let mut create = connect_client::conversations::CreateRequest::persistent(vec![
            ai.clone(),
            f.peer.identity_id.clone(),
        ]);
        create.tenant_id = Some("tnt_default".into());
        rooms.push(native.create_conversation(name, create).await.unwrap().id);
    }
    native.close();
    let member = |room: &str| {
        store
            .membership_snapshot(&alice.id, room)
            .unwrap()
            .participants
            .iter()
            .find(|m| m.identity_id == ai)
            .unwrap()
            .participant_id
            .clone()
    };
    store
        .configure_route(
            &root.credential_id,
            &Route {
                id: "canonical-vapi".into(),
                identity_id: ai.clone(),
                credential_id: key.id,
                conversation_id: rooms[0].clone(),
                connector: "vapi".into(),
                target: ASSISTANT.into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    let chat = endpoint(
        &f,
        &root.credential_id,
        &ai,
        "chat",
        EndpointTransport::VapiChat,
        ASSISTANT,
        "MESSAGE_VAPI",
    );
    let mut endpoints = vec![ProviderMessageEndpoint {
        route_id: "canonical-vapi".into(),
        connector: "vapi".into(),
        transport: EndpointTransport::VapiChat,
        endpoint_id: chat,
        source_endpoint_id: None,
        account_credential_id: root.credential_id.clone(),
        secret_reference: "MESSAGE_VAPI".into(),
    }];
    let target = endpoint(
        &f,
        &root.credential_id,
        &f.client.identity_id,
        "sms-contact",
        EndpointTransport::Sms,
        PHONE,
        "MESSAGE_SMS",
    );
    let source = endpoint(
        &f,
        &root.credential_id,
        &root.identity_id,
        "sms-source",
        EndpointTransport::Sms,
        SENDER,
        "MESSAGE_SMS",
    );
    for (route, room) in ["canonical-sms", "overlapping-sms"].iter().zip(&rooms) {
        store
            .configure_route(
                &root.credential_id,
                &Route {
                    id: (*route).into(),
                    identity_id: f.client.identity_id.clone(),
                    credential_id: alice.id.clone(),
                    conversation_id: room.clone(),
                    connector: "telnyx".into(),
                    target: PHONE.into(),
                    source: Some(SENDER.into()),
                    enabled: true,
                    incoming_to: connect_protocol::messages::MessageAudience::Participants(vec![
                        member(room),
                    ]),
                },
            )
            .unwrap();
        endpoints.push(ProviderMessageEndpoint {
            route_id: (*route).into(),
            connector: "telnyx".into(),
            transport: EndpointTransport::Sms,
            endpoint_id: target.clone(),
            source_endpoint_id: Some(source.clone()),
            account_credential_id: root.credential_id.clone(),
            secret_reference: "MESSAGE_SMS".into(),
        });
    }
    let grants = connect_store::SmsGrantSnapshot {
        revision: 1,
        grants: rooms
            .iter()
            .enumerate()
            .map(|(index, room)| connect_store::SmsGrant {
                id: format!("reviewed-{index}"),
                phone: PHONE.into(),
                sender: SENDER.into(),
                conversation_id: room.clone(),
                purpose: "Requested local test".into(),
                consent_id: "reviewed-form".into(),
                disclosure_version: "v1".into(),
                disclosure_text: "Explicit fixture consent".into(),
                submitted_at: chrono::Utc::now().timestamp() - 400,
                approved_at: chrono::Utc::now().timestamp() - 300,
                expires_at: chrono::Utc::now().timestamp() + 3600,
            })
            .collect(),
    };
    store.refresh_sms_grants("fixture", &grants).unwrap();
    drop(store);

    // The provider that would be asked if a held message were delivered.
    let provider = MockServer::start().await;
    Mock::given(method("GET")).and(path(format!("/assistant/{ASSISTANT}"))).respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":ASSISTANT,"model":{"messages":[{"role":"system","content":"Context: {{connect_context}}"}]}}))).mount(&provider).await;
    Mock::given(method("POST"))
        .and(path("/chat"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                json!({"id":"chat","output":[{"role":"assistant","content":"noted"}]}),
            ),
        )
        .mount(&provider)
        .await;
    Mock::given(method("POST"))
        .and(path("/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":{"id":"message"}})))
        .mount(&provider)
        .await;
    let drivers: Vec<Arc<dyn Connector>> = vec![
        Arc::new(
            connect_connectors::Vapi::with_reference("fake-vapi", &provider.uri(), "MESSAGE_VAPI")
                .unwrap(),
        ),
        Arc::new(
            connect_connectors::Telnyx::with_reference("fake-sms", &provider.uri(), "MESSAGE_SMS")
                .unwrap(),
        ),
    ];
    let key = SigningKey::from_bytes(&[17; 32]);
    f.config.bind = f.server.address;
    f.config.http_bind = f.server.http_address;
    f.config.provider_messages = Some(CanonicalMessagesConfig {
        operator_credential_id: root.credential_id.clone(),
        accounts: vec![
            MessageAccount {
                connector: "vapi".into(),
                secret_reference: "MESSAGE_VAPI".into(),
                receive_only: false,
            },
            MessageAccount {
                connector: "telnyx".into(),
                secret_reference: "MESSAGE_SMS".into(),
                receive_only: false,
            },
        ],
        endpoints,
        routes: vec![],
        telnyx_callbacks: Some(TelnyxCallbacks {
            bind: "127.0.0.1:0".parse().unwrap(),
            verification_key: STANDARD.encode(key.verifying_key().to_bytes()),
        }),
    });
    f.server.shutdown().await.unwrap();
    f.server =
        RunningCanonicalServer::start_with_message_drivers(f.config.clone(), Some(drivers), None)
            .await
            .unwrap();
    // A restart keeps the consent but not its lease: grant it again.
    f.server
        .store
        .refresh_sms_grants("fixture", &grants)
        .unwrap();
    let held = Held {
        rooms: [rooms[0].clone(), rooms[1].clone()],
        webhook: format!(
            "http://{}/webhooks/telnyx",
            f.server.telnyx_callback_address.unwrap()
        ),
        key,
        _provider: provider,
    };
    (f, held)
}
