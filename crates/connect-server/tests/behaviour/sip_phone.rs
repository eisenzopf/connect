//! Outbound telephone calls placed with the canonical `session.invite` of a
//! phone participant, answered by a real SIP user agent. Only the public
//! client, the server's public provisioning/credential operations and the SIP
//! peer are used. No SQL, no table names, no fault triggers.

#![allow(unused_imports)]
use crate::sip_support::free_udp_address;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig, CommandScope},
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::provisioning::*;
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_sip::{Config as SipConfig, StreamPeer};
use rvoip_uctp::v2::payloads::OperationState;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[path = "../support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::Fixture;

const PHONE: &str = "+14155550123";
pub(crate) const INVITE: &str = "behaviour-phone-invite";
pub(crate) const SESSION: &str = "behaviour-phone-session";
pub(crate) const NATIVE: &str = "behaviour-native";

/// A real SIP phone that answers every call, counts what it was offered and
/// reports the DTMF digits it hears. One event stream serves all of it, so no
/// event is dropped while another is awaited.
pub(crate) struct Phone {
    address: std::net::SocketAddr,
    offered: Arc<AtomicUsize>,
    answered: tokio::sync::mpsc::UnboundedReceiver<rvoip_sip::SessionHandle>,
    digits: tokio::sync::mpsc::UnboundedReceiver<char>,
    task: tokio::task::JoinHandle<()>,
}

impl Phone {
    pub(crate) async fn start() -> Self {
        let address = free_udp_address();
        let peer = StreamPeer::with_config(SipConfig::local(PHONE, address.port()))
            .await
            .unwrap();
        let offered = Arc::new(AtomicUsize::new(0));
        let counted = offered.clone();
        let (sender, answered) = tokio::sync::mpsc::unbounded_channel();
        let (heard, digits) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let (control, mut events) = peer.split();
            while let Some(event) = events.next().await {
                match event {
                    rvoip_sip::Event::IncomingCall { call_id, .. } => {
                        counted.fetch_add(1, Ordering::SeqCst);
                        if let Ok(call) = control.accept(&call_id).await {
                            let _ = sender.send(call);
                        }
                    }
                    rvoip_sip::Event::DtmfReceived { digit, .. } => {
                        let _ = heard.send(digit);
                    }
                    _ => {}
                }
            }
        });
        Self {
            address,
            offered,
            answered,
            digits,
            task,
        }
    }

    pub(crate) async fn next_answered(&mut self) -> rvoip_sip::SessionHandle {
        tokio::time::timeout(Duration::from_secs(15), self.answered.recv())
            .await
            .expect("the phone is called and answers")
            .unwrap()
    }

    pub(crate) async fn next_digit(&mut self) -> Option<char> {
        self.digits.recv().await
    }

    pub(crate) fn offered(&self) -> usize {
        self.offered.load(Ordering::SeqCst)
    }
}

impl Drop for Phone {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// One canonical installation with a provisioned, verified phone endpoint
/// and an initial telephone route to the SIP phone's authority.
pub(crate) struct Line {
    f: Fixture,
    pub(crate) client: CanonicalClient,
    pub(crate) conversation_id: String,
    caller: String,
    callee: String,
    route_credential: String,
}

impl Line {
    pub(crate) async fn start(phone: &Phone) -> Self {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "warn".into()),
            )
            .with_test_writer()
            .try_init();
        let f = Fixture::with_native_dtmf_scope("EdDSA", 12).await;
        let store = &f.server.store;
        let admin = store.authenticate(&f.admin).unwrap();
        let expiry = chrono::Utc::now().timestamp() + 600;
        let ProvisioningOutcome::Identity {
            identity_id: route_owner,
            ..
        } = store
            .execute_provisioning(
                &admin.credential_id,
                ProvisioningCommand::Identity {
                    operation_id: "behaviour-route-owner".into(),
                    alias: "behaviour-route-owner".into(),
                    kind: IdentityKind::System,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!("route owner identity")
        };
        let route_key = store
            .issue(&route_owner, Scope::operator(), expiry)
            .unwrap();
        let phone_key = store
            .issue(&f.peer.identity_id, Scope::operator(), expiry)
            .unwrap();
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
            .execute_provisioning(
                &route_key.id,
                ProvisioningCommand::Endpoint {
                    operation_id: "behaviour-phone-endpoint".into(),
                    identity_id: f.peer.identity_id.clone(),
                    device: DeviceSpec {
                        id: "behaviour-phone-device".into(),
                        kind: "telephone".into(),
                        platform: "behaviour-sip-peer".into(),
                    },
                    transport: EndpointTransport::Telephone,
                    address: PHONE.into(),
                    capabilities: vec!["audio".into()],
                    secret_ref: Some("behaviour_route".into()),
                },
            )
            .unwrap()
        else {
            panic!("phone endpoint")
        };
        store
            .execute_provisioning(
                &route_key.id,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: "behaviour-verify-phone".into(),
                    endpoint_id: endpoint_id.clone(),
                    expected_revision: 0,
                    evidence_ref: "behaviour-sip-peer".into(),
                },
            )
            .unwrap();
        let policy = connect_store::InitialTelephonePolicy {
            endpoint_id,
            endpoint_credential_id: phone_key.id.clone(),
            route_credential_id: route_key.id.clone(),
            route_reference: "behaviour_route".into(),
            sip_authority: phone.address.to_string(),
            timeout_seconds: 30,
        };
        let Fixture {
            temp,
            mut config,
            server,
            mut client,
            peer,
            admin,
            key_revision,
        } = f;
        server.shutdown().await.unwrap();
        config.telephone = Some(
            connect_server::canonical_telephone::CanonicalTelephoneConfig {
                media_bind_ip: None,
                advertised: None,
                media_public_ip: None,
                bind: free_udp_address(),
                media_port_start: 20400,
                media_port_end: 20463,
                outbound: None,
                routes: vec![],
                initial: vec![policy],
            },
        );
        let path = temp.path().join("behaviour-phone.toml");
        std::fs::write(&path, toml::to_string(&config).unwrap()).unwrap();
        let config = CanonicalServerConfig::load(&path).unwrap();
        let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
        client.endpoint = server.address;
        let f = Fixture {
            temp,
            config,
            server,
            client,
            peer,
            admin,
            key_revision,
        };
        let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
        let mut input = connect_client::conversations::CreateRequest::persistent(vec![f
            .peer
            .identity_id
            .clone()]);
        input.tenant_id = Some("tnt_default".into());
        let room = client
            .create_conversation("behaviour-phone-room", input)
            .await
            .unwrap();
        let participant = |identity: &str| {
            room.participants
                .iter()
                .find(|p| p.identity_id == identity)
                .unwrap()
                .participant_id
                .clone()
        };
        let caller = participant(&f.client.identity_id);
        let callee = participant(&f.peer.identity_id);
        Self {
            client,
            conversation_id: room.id,
            caller,
            callee,
            route_credential: route_key.id,
            f,
        }
    }

    pub(crate) fn invite(&self, operation_id: &str) -> Request {
        Request {
            operation_id: operation_id.into(),
            conversation_id: self.conversation_id.clone(),
            session_id: SESSION.into(),
            by_participant: Some(self.caller.clone()),
            expected_revision: None,
            action: Action::Invite {
                participants: vec![self.callee.clone()],
                medium: "voice".into(),
                intent: "call".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        }
    }

    async fn operation(&mut self, operation_id: &str) -> OperationState {
        self.client
            .operation_get(
                operation_id,
                CommandScope {
                    conversation_id: Some(self.conversation_id.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .state
    }

    /// Wait until the operation settles; `Completed` means the phone answered.
    pub(crate) async fn settled(&mut self, operation_id: &str) -> OperationState {
        let mut pause = Duration::from_millis(10);
        let end = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let state = self.operation(operation_id).await;
            if !matches!(
                state,
                OperationState::Accepted
                    | OperationState::Preparing
                    | OperationState::Ready
                    | OperationState::Committing
            ) {
                return state;
            }
            assert!(
                tokio::time::Instant::now() < end,
                "operation {operation_id} still {state:?}"
            );
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(200));
        }
    }

    pub(crate) fn scope(&self, connection: Option<&str>, operation: &str) -> CommandScope {
        CommandScope {
            conversation_id: Some(self.conversation_id.clone()),
            session_id: Some(SESSION.into()),
            connection_id: connection.map(Into::into),
            operation_id: Some(operation.into()),
            expected_revision: None,
        }
    }

    /// Next control frame, skipping lifecycle hints.
    async fn control_frame(&mut self) -> rvoip_uctp::v2::Envelope {
        let end = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let frame = tokio::time::timeout_at(end, self.client.receive())
                .await
                .expect("a control frame")
                .unwrap();
            let hint = frame.kind() == "operation.updated"
                && frame.scope(rvoip_uctp::v2::Scope::Reply).is_none();
            if !hint
                && !matches!(
                    frame.kind(),
                    "session.started"
                        | "session.ended"
                        | "session.participant.joined"
                        | "session.participant.left"
                        | "connection.ready"
                        | "stream.opened"
                        | "stream.closed"
                        | "connection.quality"
                        | "recording.vcon-ready"
                )
            {
                return frame;
            }
        }
    }

    /// Bring the caller's own signed native audio Connection up beside the
    /// phone leg: provision its device endpoint, offer, answer the callback.
    pub(crate) async fn native_audio(&mut self) {
        let store = &self.f.server.store;
        let admin = store.authenticate(&self.f.admin).unwrap().credential_id;
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Endpoint {
                    operation_id: "behaviour-native-endpoint".into(),
                    identity_id: self.f.client.identity_id.clone(),
                    device: DeviceSpec {
                        id: self.f.client.device_id.clone(),
                        kind: self.f.client.device_kind.clone(),
                        platform: self.f.client.device_platform.clone(),
                    },
                    transport: EndpointTransport::Quic,
                    address: format!(
                        "quic://localhost:{}/native-audio",
                        self.f.server.address.port()
                    ),
                    capabilities: vec!["audio".into()],
                    secret_ref: None,
                },
            )
            .unwrap()
        else {
            panic!("native endpoint")
        };
        store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: "behaviour-native-verified".into(),
                    endpoint_id,
                    expected_revision: 0,
                    evidence_ref: "behaviour-native".into(),
                },
            )
            .unwrap();
        let codecs = json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"});
        let mut scope = self.scope(Some(NATIVE), "behaviour-native-offer");
        scope.expected_revision = Some(0);
        let offer: rvoip_uctp::v2::payloads::Payload = serde_json::from_value(json!({
            "type": "connection.offer",
            "payload": {"substrate":"quic","capabilities":codecs,"streams_offered":[{"id":"behaviour-native-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]}
        }))
        .unwrap();
        self.client.send(offer, scope.clone()).await.unwrap();
        let answer = self.control_frame().await;
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{:?}",
            answer.original()
        );
        let callback = self.control_frame().await;
        assert_eq!(
            callback.kind(),
            "connection.offer",
            "{:?}",
            callback.original()
        );
        let p = &callback.original()["payload"];
        let streams = p["substrate_setup"]["streams"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| {
                json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})
            })
            .collect::<Vec<_>>();
        let response = serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":p["substrate"],"capabilities":codecs,"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap();
        self.client
            .answer_connection_offer(&callback, response, &scope)
            .await
            .unwrap();
        assert_eq!(
            self.settled("behaviour-native-offer").await,
            OperationState::Completed
        );
    }

    pub(crate) fn revoke_route(&self) {
        let store = &self.f.server.store;
        let admin = store.authenticate(&self.f.admin).unwrap();
        store.revoke(&admin, &self.route_credential).unwrap();
    }

    pub(crate) async fn shutdown(self) {
        self.client.close();
        self.f.server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn outbound_invite_to_a_phone_is_answered_and_a_retry_with_the_same_operation_never_redials()
{
    let mut phone = Phone::start().await;
    let mut line = Line::start(&phone).await;
    let request = line.invite(INVITE);
    let receipt = line.client.session_command(request.clone()).await.unwrap();
    let call = phone.next_answered().await;
    assert_eq!(line.settled(INVITE).await, OperationState::Completed);
    assert_eq!(phone.offered(), 1);
    // The caller lost the result and retries with the same operation ID: the
    // same receipt comes back and the phone is never dialled again.
    let again = line.client.session_command(request).await.unwrap();
    assert_eq!(again, receipt);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(phone.offered(), 1, "a retried invite never redials");
    assert!(call.is_active().await);
    let _ = call.hangup().await;
    line.shutdown().await;
}

#[tokio::test]
async fn outbound_call_ends_at_the_phone_when_the_route_credential_is_revoked_mid_call() {
    let mut phone = Phone::start().await;
    let mut line = Line::start(&phone).await;
    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    let call = phone.next_answered().await;
    assert_eq!(line.settled(INVITE).await, OperationState::Completed);
    line.revoke_route();
    let ended = tokio::time::timeout(Duration::from_secs(20), call.wait_for_end(None)).await;
    assert!(
        ended.is_ok() || !call.is_active().await,
        "revoking the route credential ends the live call"
    );
    line.shutdown().await;
}

#[tokio::test]
async fn outbound_call_hung_up_by_the_phone_frees_the_line_for_a_new_call() {
    let mut phone = Phone::start().await;
    let mut line = Line::start(&phone).await;
    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    let call = phone.next_answered().await;
    assert_eq!(line.settled(INVITE).await, OperationState::Completed);
    call.hangup().await.unwrap();
    // Hanging up ends the session; a new session to the same phone rings it.
    let mut second = line.invite("behaviour-phone-invite-again");
    second.session_id = "behaviour-phone-session-again".into();
    let operation = second.operation_id.clone();
    line.client.session_command(second).await.unwrap();
    let again = phone.next_answered().await;
    assert_eq!(line.settled(&operation).await, OperationState::Completed);
    assert_eq!(phone.offered(), 2);
    let _ = again.hangup().await;
    line.shutdown().await;
}
