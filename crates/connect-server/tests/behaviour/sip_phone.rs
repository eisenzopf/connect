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
use canonical_listener_fixture::{canonical_http_config, signing, Fixture};
use connect_client::canonical::CanonicalHttpClient;

const PHONE: &str = "+14155550123";
pub(crate) const INVITE: &str = "behaviour-phone-invite";
pub(crate) const SESSION: &str = "behaviour-phone-session";
pub(crate) const NATIVE: &str = "behaviour-native";
pub(crate) const NATIVE_STREAM: &str = "behaviour-native-audio";
/// The caller's own phone: the target of a device replacement (transfer).
const CALLER_PHONE: &str = "+14155550124";
const TRANSFER_ROUTE: &str = "behaviour_transfer";
const NATIVE_CAPABILITIES: &str = r#"{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"}"#;

fn native_capabilities() -> Value {
    serde_json::from_str(NATIVE_CAPABILITIES).unwrap()
}

/// What the installation is provisioned with besides the initial route.
#[derive(Clone, Copy, Default)]
pub(crate) struct Profile {
    /// The called phone's identity is a provisioned human.
    pub(crate) human_callee: bool,
    /// The caller has a verified phone endpoint and a replacement route to
    /// the same SIP peer, confirmed by the digits "55#".
    pub(crate) transfer: bool,
}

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
    pub(crate) caller: String,
    pub(crate) callee: String,
    route_credential: String,
    /// The caller's phone endpoint when the profile provisions a transfer.
    pub(crate) caller_phone: Option<String>,
}

impl Line {
    pub(crate) async fn start(phone: &Phone) -> Self {
        Self::start_profile(phone, Profile::default()).await
    }

    pub(crate) async fn start_profile(phone: &Phone, profile: Profile) -> Self {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "warn".into()),
            )
            .with_test_writer()
            .try_init();
        let mut f = Fixture::with_native_dtmf_scope("EdDSA", 12).await;
        let expiry = chrono::Utc::now().timestamp() + 600;
        if profile.human_callee {
            // Provision the kind explicitly; never infer it from an alias.
            let admin = f.server.store.authenticate(&f.admin).unwrap();
            let ProvisioningOutcome::Identity { identity_id, .. } = f
                .server
                .store
                .execute_provisioning(
                    &admin.credential_id,
                    ProvisioningCommand::Identity {
                        operation_id: "behaviour-human-callee".into(),
                        alias: "behaviour-human-callee".into(),
                        kind: IdentityKind::Human,
                        display_name: None,
                    },
                )
                .unwrap()
            else {
                panic!("human callee identity")
            };
            let issued = f
                .server
                .store
                .issue(&identity_id, Scope::operator(), expiry)
                .unwrap();
            f.peer.identity_id = identity_id;
            f.peer.credential_id = issued.id;
            f.peer.credential = issued.token;
        }
        let store = &f.server.store;
        let admin = store.authenticate(&f.admin).unwrap();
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
        let caller_phone = profile.transfer.then(|| {
            let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
                .execute_provisioning(
                    &route_key.id,
                    ProvisioningCommand::Endpoint {
                        operation_id: "behaviour-caller-phone".into(),
                        identity_id: f.client.identity_id.clone(),
                        device: DeviceSpec {
                            id: "behaviour-caller-phone-device".into(),
                            kind: "telephone".into(),
                            platform: "behaviour-sip-peer".into(),
                        },
                        transport: EndpointTransport::Telephone,
                        address: CALLER_PHONE.into(),
                        capabilities: vec!["audio".into()],
                        secret_ref: Some(TRANSFER_ROUTE.into()),
                    },
                )
                .unwrap()
            else {
                panic!("caller phone endpoint")
            };
            store
                .execute_provisioning(
                    &route_key.id,
                    ProvisioningCommand::VerifyEndpoint {
                        operation_id: "behaviour-verify-caller-phone".into(),
                        endpoint_id: endpoint_id.clone(),
                        expected_revision: 0,
                        evidence_ref: "behaviour-sip-peer".into(),
                    },
                )
                .unwrap();
            endpoint_id
        });
        let routes = if profile.transfer {
            vec![
                connect_server::canonical_telephone::CanonicalTelephoneRoute {
                    credential_id: route_key.id.clone(),
                    policy: connect_store::TelephoneReplacementPolicy {
                        route_reference: TRANSFER_ROUTE.into(),
                        sip_authority: phone.address.to_string(),
                        confirmation_digits: "55#".into(),
                        timeout_seconds: 30,
                    },
                },
            ]
        } else {
            vec![]
        };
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
                routes,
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
            caller_phone,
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

    /// Wait until the operation settles. For `session.invite` this is the
    /// Session receipt only; it does not say the phone answered.
    pub(crate) async fn settled(&mut self, operation_id: &str) -> OperationState {
        settled(&mut self.client, &self.conversation_id, operation_id).await
    }

    pub(crate) fn scope(&self, connection: Option<&str>, operation: &str) -> CommandScope {
        scope_in(&self.conversation_id, connection, operation)
    }

    /// The current conversation snapshot items, read through the client.
    pub(crate) async fn snapshot(&mut self) -> Vec<Value> {
        snapshot(&mut self.client, &self.conversation_id).await
    }

    /// Wait until Connect has the phone leg connected in `session`.
    pub(crate) async fn phone_connected(&mut self, session: &str) {
        connected(
            &mut self.client,
            &self.conversation_id,
            session,
            &self.callee,
        )
        .await
    }

    /// The Session's topology revision, or `None` before it exists.
    pub(crate) async fn session_revision(&mut self) -> Option<u64> {
        self.snapshot()
            .await
            .iter()
            .find(|item| item["kind"] == "session" && item["data"]["id"] == SESSION)
            .and_then(|item| item["data"]["topology_revision"].as_u64())
    }

    /// The Session's current topology revision, for transition commands.
    pub(crate) async fn topology_revision(&mut self) -> u64 {
        self.snapshot()
            .await
            .iter()
            .find(|item| item["kind"] == "session" && item["data"]["id"] == SESSION)
            .and_then(|item| item["data"]["topology_revision"].as_u64())
            .expect("the Session is in the snapshot")
    }

    /// A transition controller acting for the caller with its own key.
    pub(crate) async fn controller(&self) -> CanonicalHttpClient {
        let key = self
            .f
            .server
            .store
            .issue(
                &self.f.client.identity_id,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut config = canonical_http_config(&self.f);
        config.credential = key.token;
        CanonicalHttpClient::open(config).await.unwrap()
    }

    /// Bring the caller's own signed native audio Connection up beside the
    /// phone leg: provision its device endpoint, offer, answer the callback.
    /// Returns the stream handle for native media datagrams.
    pub(crate) async fn native_audio(&mut self) -> u16 {
        let store = &self.f.server.store;
        let admin = store.authenticate(&self.f.admin).unwrap().credential_id;
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = provision(
            &store,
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
        .await
        else {
            panic!("native endpoint")
        };
        provision(
            &store,
            &admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "behaviour-native-verified".into(),
                endpoint_id,
                expected_revision: 0,
                evidence_ref: "behaviour-native".into(),
            },
        )
        .await;
        let scope = self.scope(Some(NATIVE), "behaviour-native-offer");
        negotiate(&mut self.client, scope, NATIVE_STREAM).await
    }

    /// Add a human participant with its own signed native device to the
    /// conversation, invite it into the Session, accept, and bring its audio
    /// Connection (named `name`) up.
    pub(crate) async fn party(&mut self, name: &str) -> Party {
        let store = self.f.server.store.clone();
        let admin = store.authenticate(&self.f.admin).unwrap().credential_id;
        let ProvisioningOutcome::Identity {
            identity_id: identity,
            ..
        } = provision(
            &store,
            &admin,
            ProvisioningCommand::Identity {
                operation_id: format!("behaviour-identity-{name}"),
                alias: name.into(),
                kind: IdentityKind::Human,
                display_name: None,
            },
        )
        .await
        else {
            panic!("party identity")
        };
        let revision = self
            .snapshot()
            .await
            .iter()
            .find(|item| item["kind"] == "conversation")
            .and_then(|item| item["data"]["revision"].as_u64())
            .expect("conversation revision");
        let added = self
            .client
            .participant_change(
                &self.conversation_id,
                &format!("behaviour-add-{name}"),
                Some(revision),
                serde_json::from_value(json!({
                    "type": "conversation.participant.add",
                    "payload": {"identity_id": identity, "kind": "human", "role": "consultant"}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
        else {
            panic!("party participant")
        };
        let expires_at = chrono::Utc::now().timestamp() + 600;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope
            .operations
            .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
        let credential = store.issue(&identity, scope, expires_at).unwrap();
        let mut config = self.f.client.clone();
        config.identity_id = identity.clone();
        config.credential = credential.token;
        config.device_id = format!("{name}-device");
        config.signing_key_id = format!("{name}-key");
        config.signing_private_key = self.f.temp.path().join(format!("{name}.der"));
        let public = signing(&config.signing_private_key, &config.signing_algorithm);
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = provision(
            &store,
            &admin,
            ProvisioningCommand::Endpoint {
                operation_id: format!("behaviour-endpoint-{name}"),
                identity_id: identity.clone(),
                device: DeviceSpec {
                    id: config.device_id.clone(),
                    kind: config.device_kind.clone(),
                    platform: config.device_platform.clone(),
                },
                transport: EndpointTransport::Quic,
                address: format!("quic://localhost:{}/{name}", self.f.server.address.port()),
                capabilities: vec!["audio".into()],
                secret_ref: None,
            },
        )
        .await
        else {
            panic!("party endpoint")
        };
        provision(
            &store,
            &admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("behaviour-verify-{name}"),
                endpoint_id,
                expected_revision: 0,
                evidence_ref: "behaviour-native".into(),
            },
        )
        .await;
        provision(
            &store,
            &admin,
            ProvisioningCommand::SigningKey {
                operation_id: format!("behaviour-key-{name}"),
                identity_id: identity.clone(),
                credential_id: credential.id,
                device_id: config.device_id.clone(),
                key_id: config.signing_key_id.clone(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(public),
                not_before: chrono::Utc::now().timestamp() - 1,
                expires_at,
                expected_revision: None,
            },
        )
        .await;
        let mut client = CanonicalClient::open(config).await.unwrap();
        let capabilities = json!({"audio":["g.711-mu"]});
        // An existing Session takes changes at its current topology revision.
        let expected = self.session_revision().await;
        self.client
            .session_command(Request {
                operation_id: format!("behaviour-invite-{name}"),
                conversation_id: self.conversation_id.clone(),
                session_id: SESSION.into(),
                by_participant: Some(self.caller.clone()),
                expected_revision: expected,
                action: Action::Invite {
                    participants: vec![participant.participant_id.clone()],
                    medium: "voice".into(),
                    intent: "call".into(),
                    capabilities: capabilities.clone(),
                },
            })
            .await
            .unwrap();
        let expected = self.session_revision().await;
        client
            .session_command(Request {
                operation_id: format!("behaviour-accept-{name}"),
                conversation_id: self.conversation_id.clone(),
                session_id: SESSION.into(),
                by_participant: None,
                expected_revision: expected,
                action: Action::Accept { capabilities },
            })
            .await
            .unwrap();
        let stream = format!("{name}-audio");
        let offer = scope_in(
            &self.conversation_id,
            Some(name),
            &format!("behaviour-offer-{name}"),
        );
        let handle = negotiate(&mut client, offer, &stream).await;
        Party {
            client,
            conversation_id: self.conversation_id.clone(),
            participant: participant.participant_id,
            connection: name.into(),
            stream,
            handle,
        }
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

    /// The installation's SQLite file (connect-store and connect-durable
    /// share it), for genuine storage fault fixtures.
    pub(crate) fn database_path(&self) -> std::path::PathBuf {
        self.f.server.store.path().to_owned()
    }

    /// The server's worker supervision (not exposed through the canonical
    /// client).
    pub(crate) fn readiness(&self) -> std::sync::Arc<connect_service::readiness::OperationalReadiness> {
        self.f.server.service.readiness.clone()
    }

    /// Stop the server and return its shutdown result unchecked.
    pub(crate) async fn shutdown_result(self) -> Result<(), String> {
        self.client.close();
        self.f.server.shutdown().await.map_err(|e| e.to_string())
    }
}

/// Run one provisioning command, retrying the same logical operation while
/// the Store reports its authority busy (a live call's writers share it).
async fn provision(
    store: &connect_store::Store,
    admin: &str,
    command: ProvisioningCommand,
) -> ProvisioningOutcome {
    let end = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match store.execute_provisioning(admin, command.clone()) {
            Ok(outcome) => return outcome,
            Err(error) if error.code == "authority-busy" && tokio::time::Instant::now() < end => {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(error) => panic!("provisioning: {error:?}"),
        }
    }
}

/// A human participant with its own signed native audio Connection.
pub(crate) struct Party {
    pub(crate) client: CanonicalClient,
    conversation_id: String,
    pub(crate) participant: String,
    pub(crate) connection: String,
    pub(crate) stream: String,
    pub(crate) handle: u16,
}

impl Party {
    pub(crate) fn scope(&self, operation: &str) -> CommandScope {
        scope_in(&self.conversation_id, Some(&self.connection), operation)
    }
}

pub(crate) fn scope_in(
    conversation: &str,
    connection: Option<&str>,
    operation: &str,
) -> CommandScope {
    CommandScope {
        conversation_id: Some(conversation.into()),
        session_id: Some(SESSION.into()),
        connection_id: connection.map(Into::into),
        operation_id: Some(operation.into()),
        expected_revision: None,
    }
}

async fn operation_state(
    client: &mut CanonicalClient,
    conversation: &str,
    operation_id: &str,
) -> OperationState {
    client
        .operation_get(
            operation_id,
            CommandScope {
                conversation_id: Some(conversation.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .state
}

fn pending(state: OperationState) -> bool {
    matches!(
        state,
        OperationState::Accepted
            | OperationState::Preparing
            | OperationState::Ready
            | OperationState::Committing
    )
}

/// Wait, with growing pauses, until the client's operation settles.
pub(crate) async fn settled(
    client: &mut CanonicalClient,
    conversation: &str,
    operation_id: &str,
) -> OperationState {
    let mut pause = Duration::from_millis(10);
    let end = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let state = operation_state(client, conversation, operation_id).await;
        if !pending(state) {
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

/// The same wait for a transition submitted through the HTTP controller.
pub(crate) async fn transition_settled(
    controller: &mut CanonicalHttpClient,
    conversation: &str,
    operation_id: &str,
    limit: Duration,
) -> OperationState {
    let mut pause = Duration::from_millis(10);
    let end = tokio::time::Instant::now() + limit;
    loop {
        let state = controller
            .operation_get(
                operation_id,
                CommandScope {
                    conversation_id: Some(conversation.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .state;
        if !pending(state) || tokio::time::Instant::now() >= end {
            return state;
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_millis(200));
    }
}

/// Conversation snapshot items (`{"kind":..,"data":..}`) through the client.
pub(crate) async fn snapshot(client: &mut CanonicalClient, conversation: &str) -> Vec<Value> {
    client
        .conversation_snapshot(
            conversation,
            connect_client::canonical::payloads::ConversationGet {
                page: None,
                limit: Some(100),
            },
        )
        .await
        .unwrap()
        .items
}

/// The participant's live Connections in the Session, from the snapshot.
pub(crate) fn live_connections(items: &[Value], session: &str, participant: &str) -> Vec<Value> {
    items
        .iter()
        .filter(|item| {
            item["kind"] == "connection"
                && item["data"]["session_id"] == session
                && item["data"]["participant_id"] == participant
                && matches!(item["data"]["state"].as_str(), Some("ready" | "active"))
        })
        .map(|item| item["data"].clone())
        .collect()
}

/// Wait until Connect reports a live Connection for the participant: the
/// phone answering is not the call being connected.
pub(crate) async fn connected(
    client: &mut CanonicalClient,
    conversation: &str,
    session: &str,
    participant: &str,
) {
    let mut pause = Duration::from_millis(10);
    let end = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if !live_connections(&snapshot(client, conversation).await, session, participant).is_empty()
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < end,
            "no live connection for {participant}"
        );
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_millis(200));
    }
}

/// Next control frame, skipping lifecycle hints.
async fn control_frame(client: &mut CanonicalClient) -> rvoip_uctp::v2::Envelope {
    let end = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let frame = tokio::time::timeout_at(end, client.receive())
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

/// Answer a server callback offer with the streams it set up.
async fn answer_offer(
    client: &mut CanonicalClient,
    callback: &rvoip_uctp::v2::Envelope,
    scope: &CommandScope,
) {
    let p = &callback.original()["payload"];
    let streams = p["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})
        })
        .collect::<Vec<_>>();
    let response = serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":p["substrate"],"capabilities":native_capabilities(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap();
    client
        .answer_connection_offer(callback, response, scope)
        .await
        .unwrap();
}

/// Offer one PCMU audio stream on a new native Connection, answer the
/// server's callback and wait for completion. Returns the stream handle.
async fn negotiate(client: &mut CanonicalClient, mut scope: CommandScope, stream: &str) -> u16 {
    scope.expected_revision = Some(0);
    let offer: rvoip_uctp::v2::payloads::Payload = serde_json::from_value(json!({
        "type": "connection.offer",
        "payload": {"substrate":"quic","capabilities":native_capabilities(),"streams_offered":[{"id":stream,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]}
    }))
    .unwrap();
    client.send(offer, scope.clone()).await.unwrap();
    let answer = control_frame(client).await;
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    let callback = control_frame(client).await;
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{:?}",
        callback.original()
    );
    answer_offer(client, &callback, &scope).await;
    let conversation = scope.conversation_id.clone().unwrap();
    let operation = scope.operation_id.clone().unwrap();
    assert_eq!(
        settled(client, &conversation, &operation).await,
        OperationState::Completed
    );
    u16::try_from(
        answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
            .as_u64()
            .expect("negotiated stream handle"),
    )
    .unwrap()
}

/// Run a stream control command on the connection's current stream
/// revision, answering any re-offer, until the operation settles.
pub(crate) async fn stream_command(
    client: &mut CanonicalClient,
    mut scope: CommandScope,
    kind: &str,
    input: Value,
) {
    let conversation = scope.conversation_id.clone().unwrap();
    let operation = scope.operation_id.clone().unwrap();
    let connection = scope.connection_id.clone().unwrap();
    let items = snapshot(client, &conversation).await;
    let revision = items
        .iter()
        .find(|item| item["kind"] == "connection" && item["data"]["connection_id"] == connection)
        .and_then(|item| item["data"]["stream_revision"].as_u64())
        .unwrap_or(1);
    scope.expected_revision = Some(revision);
    client.send_value(kind, input, scope.clone()).await.unwrap();
    // The client's receive is not cancellation safe: read whole frames until
    // the operation's own final update, answering any re-offer on the way.
    let end = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let frame = tokio::time::timeout_at(end, client.receive())
            .await
            .unwrap_or_else(|_| panic!("{kind} {operation} did not settle"))
            .unwrap();
        match frame.kind() {
            "connection.offer" => answer_offer(client, &frame, &scope).await,
            // The reply ended while the operation prepares; the journal, not
            // a notification, says when it settles.
            "ack" if frame.original()["operation_id"] == operation => {
                assert_eq!(
                    settled(client, &conversation, &operation).await,
                    OperationState::Completed,
                    "{kind} {operation}"
                );
                return;
            }
            "operation.updated" if frame.original()["payload"]["operation_id"] == operation => {
                let state: OperationState =
                    serde_json::from_value(frame.original()["payload"]["state"].clone()).unwrap();
                if !pending(state) {
                    assert_eq!(state, OperationState::Completed, "{kind} {operation}");
                    return;
                }
            }
            _ => {}
        }
    }
}

/// One RTP datagram of PCMU on a native stream handle.
pub(crate) fn native_frame(handle: u16, seq: u32, payload: Vec<u8>) -> Vec<u8> {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: handle,
        seq,
        rtp: RtpMediaPayload {
            payload: payload.into(),
            payload_type: 0,
            sequence_number: seq as u16,
            timestamp: seq * 160,
            ssrc: 0x6265_6801,
        },
    })
    .unwrap()
    .to_vec()
}

/// The native talker's mark: PCMU square wave, 8 samples high, 8 low.
pub(crate) fn native_mark() -> Vec<u8> {
    (0..160)
        .map(|n| if n % 16 < 8 { 0x80 } else { 0x00 })
        .collect()
}

/// What a received PCMU frame carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Heard {
    Silence,
    /// The native square wave.
    Native,
    /// A steady non-silent level: the phone's constant tone.
    Phone,
    Other,
}

pub(crate) fn classify(payload: &[u8]) -> Heard {
    if payload.iter().all(|b| matches!(*b, 0xff | 0x7f)) {
        Heard::Silence
    } else if payload.contains(&0x80) && payload.contains(&0x00) {
        Heard::Native
    } else if payload.windows(2).all(|w| w[0] == w[1]) {
        Heard::Phone
    } else {
        Heard::Other
    }
}

/// Native media frames received for `duration`, with arrival times.
pub(crate) async fn native_heard(
    client: &mut CanonicalClient,
    duration: Duration,
) -> Vec<(tokio::time::Instant, Heard)> {
    let until = tokio::time::Instant::now() + duration;
    let mut heard = Vec::new();
    while let Ok(Ok(bytes)) =
        tokio::time::timeout_at(until, client.receive_native_media_datagram()).await
    {
        let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&bytes).unwrap();
        heard.push((tokio::time::Instant::now(), classify(&packet.rtp.payload)));
    }
    heard
}

/// Like [`native_heard`], after discarding datagrams that queued while
/// nobody was reading (they were sent before the state being measured).
pub(crate) async fn native_heard_fresh(
    client: &mut CanonicalClient,
    duration: Duration,
) -> Vec<(tokio::time::Instant, Heard)> {
    let queued = tokio::time::Instant::now() + Duration::from_millis(60);
    while let Ok(Ok(_)) =
        tokio::time::timeout_at(queued, client.receive_native_media_datagram()).await
    {}
    native_heard(client, duration).await
}

/// Send the native mark every 20 ms for `duration`. Send errors after a
/// Connection is retired are expected and ignored.
pub(crate) async fn native_talk(client: &CanonicalClient, handle: u16, duration: Duration) {
    let until = tokio::time::Instant::now() + duration;
    let mut seq = 1;
    while tokio::time::Instant::now() < until {
        let _ = client.send_native_media_datagram(&native_frame(handle, seq, native_mark()));
        seq += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The phone side of one call's audio: a steady tone sent while `level` is
/// non-zero, and every received frame's peak with its arrival time.
pub(crate) struct PhoneAudio {
    pub(crate) level: Arc<std::sync::atomic::AtomicI32>,
    heard: tokio::sync::mpsc::UnboundedReceiver<(tokio::time::Instant, i32)>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl PhoneAudio {
    pub(crate) async fn start(call: &rvoip_sip::SessionHandle, level: i32) -> Self {
        let (sender, mut receiver) = call.audio().await.unwrap().split();
        let shared = Arc::new(std::sync::atomic::AtomicI32::new(level));
        let current = shared.clone();
        let talk = tokio::spawn(async move {
            let mut timestamp = 0u32;
            loop {
                let level = current.load(Ordering::Relaxed) as i16;
                if level != 0 {
                    let frame = rvoip_sip::AudioFrame::new(vec![level; 160], 8_000, 1, timestamp);
                    if sender.send(frame).await.is_err() {
                        return;
                    }
                }
                timestamp = timestamp.wrapping_add(160);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        let (heard_sender, heard) = tokio::sync::mpsc::unbounded_channel();
        let listen = tokio::spawn(async move {
            while let Some(frame) = receiver.recv().await {
                let peak = frame
                    .samples
                    .iter()
                    .map(|s| i32::from(*s).abs())
                    .max()
                    .unwrap_or(0);
                if heard_sender
                    .send((tokio::time::Instant::now(), peak))
                    .is_err()
                {
                    return;
                }
            }
        });
        Self {
            level: shared,
            heard,
            tasks: vec![talk, listen],
        }
    }

    pub(crate) fn set_level(&self, level: i32) {
        self.level.store(level, Ordering::Relaxed);
    }

    /// Frames received so far, cleared.
    pub(crate) fn drain(&mut self) -> Vec<(tokio::time::Instant, i32)> {
        let mut frames = Vec::new();
        while let Ok(frame) = self.heard.try_recv() {
            frames.push(frame);
        }
        frames
    }

    /// Frames louder than background received during the next `duration`.
    pub(crate) async fn loud_during(&mut self, duration: Duration) -> usize {
        self.heard_during(duration)
            .await
            .iter()
            .filter(|peak| **peak > 1000)
            .count()
    }

    /// The peak of every frame received during the next `duration`.
    pub(crate) async fn heard_during(&mut self, duration: Duration) -> Vec<i32> {
        self.drain();
        tokio::time::sleep(duration).await;
        self.drain().into_iter().map(|(_, peak)| peak).collect()
    }
}

impl Drop for PhoneAudio {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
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
    line.phone_connected(SESSION).await;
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
    line.phone_connected(SESSION).await;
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
    // The phone answering is not the call being connected: hang up only an
    // established call. A hangup during admission is its own case below.
    line.phone_connected(SESSION).await;
    call.hangup().await.unwrap();
    // Hanging up ends the session; a new session to the same phone rings it.
    let mut second = line.invite("behaviour-phone-invite-again");
    second.session_id = "behaviour-phone-session-again".into();
    let operation = second.operation_id.clone();
    line.client.session_command(second).await.unwrap();
    let again = phone.next_answered().await;
    assert_eq!(line.settled(&operation).await, OperationState::Completed);
    line.phone_connected("behaviour-phone-session-again").await;
    assert_eq!(phone.offered(), 2);
    let _ = again.hangup().await;
    line.shutdown().await;
}

/// A phone that hangs up as it answers, before Connect has admitted the
/// call, must leave nothing behind: the line takes a new call and the server
/// stops cleanly. (Classified 2026-12-12 from the intermittent shutdown
/// failure; see p3-progress.txt.)
#[tokio::test]
async fn phone_hanging_up_as_it_answers_leaves_the_line_clean() {
    let mut phone = Phone::start().await;
    let mut line = Line::start(&phone).await;
    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    let call = phone.next_answered().await;
    call.hangup().await.unwrap();
    let mut second = line.invite("behaviour-phone-invite-after-early-hangup");
    second.session_id = "behaviour-phone-session-after-early-hangup".into();
    line.client.session_command(second).await.unwrap();
    let again = phone.next_answered().await;
    line.phone_connected("behaviour-phone-session-after-early-hangup")
        .await;
    assert_eq!(phone.offered(), 2);
    again.hangup().await.unwrap();
    line.shutdown().await;
}

/// Measurement (SIP runtime plan step 4), not a gate: one outbound call's
/// Store statements from the invite to the phone's connection, and the wall
/// time from the phone's BYE until the server no longer shows the call.
/// Run once per path, alone: `CONNECT_TELEPHONY_PATH=runtime` (or unset for
/// the old path) `--ignored --exact sip_phone::one_call_statements_and_release`.
#[tokio::test]
#[ignore = "measurement"]
async fn one_call_statements_and_release() {
    use connect_store::native_handoff_pilot_for_test::{snapshot as sql, PilotRun};
    let mut phone = Phone::start().await;
    let mut line = Line::start(&phone).await;
    let pilot = PilotRun::start();
    let store = line.f.server.store.clone();
    store.start_vm_steps_for_test().unwrap();
    let durable_before = connect_service::telephone_durable_cost_for_test();
    let before = sql();
    line.client
        .session_command(line.invite(INVITE))
        .await
        .unwrap();
    let call = phone.next_answered().await;
    line.phone_connected(SESSION).await;
    let setup = sql().since(before);
    let store_vm_steps = store.finish_vm_steps_for_test().unwrap();
    let durable_after = connect_service::telephone_durable_cost_for_test();
    let start = std::time::Instant::now();
    call.hangup().await.unwrap();
    let callee = line.callee.clone();
    loop {
        let items = line.snapshot().await;
        if live_connections(&items, SESSION, &callee).is_empty() {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(15), "the call stays visible");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let release = start.elapsed();
    println!(
        "MEASURE path={} store_statements_setup={} store_dml_setup={} store_vm_steps_setup={} durable_statements_setup={} durable_vm_steps_setup={} release_ms={:.1}",
        std::env::var("CONNECT_TELEPHONY_PATH").unwrap_or_else(|_| "old".into()),
        setup.statements,
        setup.dml,
        store_vm_steps,
        durable_after.0 - durable_before.0,
        durable_after.1 - durable_before.1,
        release.as_secs_f64() * 1000.0
    );
    drop(pilot);
    line.shutdown().await;
}
