//! Behaviour harness for `connection.replace`.
//!
//! Everything here goes through the public client interfaces (signed native
//! QUIC client, HTTP application client, Rust SDK) and the server's own
//! start/stop and credential administration. Store wakes only schedule public
//! reads. The harness never opens the database or arms fault triggers, so tests keep
//! working when live Session state moves out of SQLite.
#![allow(dead_code)]

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    application::ApplicationClientConfig,
    canonical::{
        CanonicalClient, CanonicalClientConfig, CanonicalHttpClient, CommandScope,
        NativeReplacementReadiness, NativeReplacementReady,
    },
    session_control::{Action, Request},
    ClientConfig, ClientError,
};
use connect_protocol::{
    provisioning::*,
    transitions::{TransitionCommand, TransitionIntent},
};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_uctp::substrate::{
    observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
    RtpMediaPayload,
};
use rvoip_uctp::v2::{payloads::OperationUpdated, Envelope};
use serde_json::{json, Value};
use std::{
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::Instant;

pub const SESSION: &str = "native-session";
/// The device that is being replaced (owner identity, first device).
pub const OLD: &str = "replace-old-device";
/// The other party in the call; its connection is retained across the move.
pub const REMOTE: &str = "replace-remote";
pub const THIRD: &str = "replace-third";
pub const TENANT: &str = "tnt_default";

pub fn pcmu_capabilities() -> Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}
/// A device that can do both G.711 codecs and so can change between them.
pub fn g711_capabilities() -> Value {
    let mut both = pcmu_capabilities();
    let mut pcma = both["audio_codecs"][0].clone();
    pcma["name"] = json!("pcma");
    both["audio_codecs"].as_array_mut().unwrap().push(pcma);
    both
}
fn signing(path: &Path, algorithm: &str) -> Vec<u8> {
    let pair = rcgen::KeyPair::generate_for(if algorithm == "ES256" {
        &rcgen::PKCS_ECDSA_P256_SHA256
    } else {
        &rcgen::PKCS_ED25519
    })
    .unwrap();
    std::fs::write(path, pair.serialize_der()).unwrap();
    pair.public_key_raw().to_vec()
}

/// One isolated production listener with its own state directory.
pub struct Host {
    pub temp: tempfile::TempDir,
    pub config: CanonicalServerConfig,
    server: Option<RunningCanonicalServer>,
    /// Owner identity, first device (the device that will be replaced).
    pub owner: CanonicalClientConfig,
    /// The other participant's identity (credential only; devices come later).
    pub peer: ClientConfig,
    pub admin: String,
}

impl Host {
    pub async fn start(algorithm: &str) -> Self {
        let temp = tempfile::Builder::new().tempdir().unwrap();
        let state = temp.path().join("state");
        init::initialize(&state, true, "127.0.0.1:0".parse().unwrap()).unwrap();
        let old = ServerConfig::load(&state.join("server.toml")).unwrap();
        let private = temp.path().join("canonical-server.der");
        let public = signing(&private, algorithm);
        let public_path = temp.path().join("canonical-server.pub");
        std::fs::write(&public_path, public).unwrap();
        let mut limits = old.limits;
        limits.connections = 16;
        let config = CanonicalServerConfig {
            orchestration_model: None,
            ephemeral_bootstrap_directory: None,
            https: Vec::new(),
            webrtc: None,
            network_profile: Default::default(),
            webtransport: None,
            websocket: None,
            session_reconnect_grace_seconds: 30,
            native_session_observe_owner: false,
            bind: old.bind,
            database: old.database,
            certificate: old.certificate.clone(),
            private_key: old.private_key,
            signing_key_id: "canonical-server".into(),
            signing_algorithm: algorithm.into(),
            signing_private_key: private,
            signing_key_not_before: chrono::Utc::now() - chrono::Duration::seconds(1),
            signing_key_expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            http_bind: Some("127.0.0.1:0".parse().unwrap()),
            mcp: None,
            record_https: None,
            record_retention: Default::default(),
            user_assurance: Vec::new(),
            telephone: None,
            public_vapi: None,
            provider_voice: None,
            provider_messages: None,
            limits,
        };
        let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
        let client = ClientConfig::load(&state.join("reviews.toml")).unwrap();
        let peer = ClientConfig::load(&state.join("agent.toml")).unwrap();
        let admin = ClientConfig::load(&state.join("operator.toml"))
            .unwrap()
            .credential;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.extend([
            "stream.subscribe".into(),
            "stream.unsubscribe".into(),
            "connection.end".into(),
        ]);
        let issued = server
            .store
            .issue(
                &client.identity_id,
                scope,
                chrono::Utc::now().timestamp() + 3600,
            )
            .unwrap();
        let private = temp.path().join("canonical-client.der");
        let public = signing(&private, algorithm);
        let actor = server.store.authenticate(&admin).unwrap();
        server
            .store
            .execute_provisioning(
                &actor.credential_id,
                ProvisioningCommand::Endpoint {
                    operation_id: "replace-owner-endpoint".into(),
                    identity_id: client.identity_id.clone(),
                    device: DeviceSpec {
                        id: OLD.into(),
                        kind: "desktop".into(),
                        platform: "runtime-test".into(),
                    },
                    transport: EndpointTransport::Quic,
                    address: format!("quic://localhost:{}/{OLD}", server.address.port()),
                    capabilities: vec!["audio".into()],
                    secret_ref: None,
                },
            )
            .map(|outcome| {
                let ProvisioningOutcome::Endpoint { endpoint_id, .. } = outcome else {
                    panic!("owner endpoint")
                };
                server
                    .store
                    .execute_provisioning(
                        &actor.credential_id,
                        ProvisioningCommand::VerifyEndpoint {
                            operation_id: "replace-owner-endpoint-verified".into(),
                            endpoint_id,
                            expected_revision: 0,
                            evidence_ref: "local-behaviour-test".into(),
                        },
                    )
                    .unwrap();
            })
            .unwrap();
        server
            .store
            .execute_provisioning(
                &actor.credential_id,
                ProvisioningCommand::SigningKey {
                    operation_id: "replace-owner-key".into(),
                    identity_id: client.identity_id.clone(),
                    credential_id: issued.id.clone(),
                    device_id: OLD.into(),
                    key_id: "replace-owner-key".into(),
                    algorithm: if algorithm == "ES256" {
                        SigningAlgorithm::ES256
                    } else {
                        SigningAlgorithm::EdDSA
                    },
                    public_key: URL_SAFE_NO_PAD.encode(public),
                    not_before: chrono::Utc::now().timestamp() - 1,
                    expires_at: chrono::Utc::now().timestamp() + 3600,
                    expected_revision: None,
                },
            )
            .unwrap();
        let owner = CanonicalClientConfig {
            network_profile: Default::default(),
            endpoint: server.address,
            server_name: "localhost".into(),
            trust_certificate: old.certificate,
            credential: issued.token,
            identity_id: client.identity_id,
            device_id: OLD.into(),
            device_kind: "desktop".into(),
            device_platform: "runtime-test".into(),
            signing_key_id: "replace-owner-key".into(),
            signing_algorithm: algorithm.into(),
            signing_private_key: private,
            server_key_id: config.signing_key_id.clone(),
            server_algorithm: algorithm.into(),
            server_public_key: public_path,
            server_key_not_before: config.signing_key_not_before,
            server_key_expires_at: config.signing_key_expires_at,
            timeout_ms: 5000,
        };
        Self {
            temp,
            config,
            server: Some(server),
            owner,
            peer,
            admin,
        }
    }

    pub fn server(&self) -> &RunningCanonicalServer {
        self.server.as_ref().expect("server is running")
    }

    /// Stop the listener. Every live connection and in-memory Session ends.
    pub async fn stop(&mut self) {
        self.server.take().unwrap().shutdown().await.unwrap();
    }

    /// Start the same installation again from its durable state.
    pub async fn restart(&mut self) {
        if let Some(server) = self.server.take() {
            server.shutdown().await.unwrap();
        }
        // QUIC and HTTP listeners rebind; keep the same UDP port so existing
        // client configs (endpoint) stay valid.
        let mut config = self.config.clone();
        config.bind = self.owner.endpoint;
        let server = RunningCanonicalServer::start(config).await.unwrap();
        assert_eq!(server.address, self.owner.endpoint);
        self.server = Some(server);
    }

    /// Start again while one result could not be saved before the stop. The
    /// stopping server may report that one failed drain, and nothing else.
    /// Returns whether it did.
    pub async fn restart_unsettled(&mut self) -> bool {
        let stopped = self.server.take().unwrap().shutdown().await;
        if let Err(error) = &stopped {
            assert!(
                error
                    .to_string()
                    .contains("failed: canonical runtime retirement; public Session failure: None"),
                "{error}"
            );
        }
        self.restart().await;
        stopped.is_err()
    }

    pub async fn finish(mut self) {
        if let Some(server) = self.server.take() {
            server.shutdown().await.unwrap();
        }
    }

    pub fn http_config(&self, credential: &str) -> ApplicationClientConfig {
        ApplicationClientConfig {
            endpoint: self.server().http_address.unwrap(),
            credential: credential.into(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: 10_000,
        }
    }

    /// Issue a credential for `identity`. Credential administration is not
    /// Session state; it stays behind the identity interface in every design.
    pub fn issue(&self, identity: &str, operations: &[&str]) -> connect_store::IssuedCredential {
        self.issue_for(identity, operations, 600)
    }

    /// The same credential, valid for `seconds`.
    pub fn issue_for(
        &self,
        identity: &str,
        operations: &[&str],
        seconds: i64,
    ) -> connect_store::IssuedCredential {
        self.issue_reaching(identity, operations, seconds, vec!["*".into()])
    }

    /// The same credential, for these recipients alone.
    fn issue_reaching(
        &self,
        identity: &str,
        operations: &[&str],
        seconds: i64,
        recipients: Vec<String>,
    ) -> connect_store::IssuedCredential {
        let mut scope = Scope::collaboration(recipients);
        scope
            .operations
            .extend(operations.iter().map(|op| (*op).to_owned()));
        self.server()
            .store
            .issue(identity, scope, chrono::Utc::now().timestamp() + seconds)
            .unwrap()
    }

    /// Issue a credential whose scope is exactly the collaboration default
    /// plus `operations`, with no wildcard extras.
    pub fn issue_exact(
        &self,
        identity: &str,
        operations: &[&str],
    ) -> connect_store::IssuedCredential {
        self.issue(identity, operations)
    }

    /// Revoke a credential through operator administration.
    pub async fn revoke(&self, token: &str) {
        // Revocation waits for current authority; keep it off the runtime
        // threads that are driving native IO.
        tokio::task::spawn_blocking(self.revocation(token))
            .await
            .unwrap();
    }

    /// Takes this login once it is called, on a thread that may block.
    pub fn revocation(&self, token: &str) -> impl FnOnce() + Send + 'static {
        let store = self.server().store.clone();
        let admin = self.admin.clone();
        let token = token.to_owned();
        move || {
            let admin = store.authenticate(&admin).unwrap();
            let credential = store.authenticate(&token).unwrap().credential_id;
            store.revoke(&admin, &credential).unwrap();
        }
    }

    /// Enrol another native device for `identity`, signed and verified.
    /// Returns its client config and endpoint ID.
    pub fn device(
        &self,
        identity: &str,
        name: &str,
        operations: &[&str],
    ) -> (CanonicalClientConfig, String) {
        self.device_for(identity, name, operations, 600)
    }

    /// The same device with a credential that is valid for `seconds`.
    pub fn device_for(
        &self,
        identity: &str,
        name: &str,
        operations: &[&str],
        seconds: i64,
    ) -> (CanonicalClientConfig, String) {
        self.device_that_can(identity, name, operations, seconds, &["audio"])
    }

    /// The same device, enrolled for the given media.
    pub fn device_that_can(
        &self,
        identity: &str,
        name: &str,
        operations: &[&str],
        seconds: i64,
        media: &[&str],
    ) -> (CanonicalClientConfig, String) {
        let anybody = vec!["*".into()];
        self.device_that_reaches(identity, name, operations, seconds, media, anybody)
    }

    /// The same device, whose credential reaches these people alone.
    pub fn device_that_reaches(
        &self,
        identity: &str,
        name: &str,
        operations: &[&str],
        seconds: i64,
        media: &[&str],
        recipients: Vec<String>,
    ) -> (CanonicalClientConfig, String) {
        let actor = self.server().store.authenticate(&self.admin).unwrap();
        let credential = self.issue_reaching(identity, operations, seconds, recipients);
        let mut config = self.owner.clone();
        config.identity_id = identity.into();
        config.credential = credential.token;
        config.device_id = format!("{name}-device");
        config.signing_key_id = format!("{name}-key");
        config.signing_private_key = self.temp.path().join(format!("{name}.der"));
        let public = signing(&config.signing_private_key, &config.signing_algorithm);
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = self
            .server()
            .store
            .execute_provisioning(
                &actor.credential_id,
                ProvisioningCommand::Endpoint {
                    operation_id: format!("{name}-endpoint"),
                    identity_id: identity.into(),
                    device: DeviceSpec {
                        id: config.device_id.clone(),
                        kind: config.device_kind.clone(),
                        platform: config.device_platform.clone(),
                    },
                    transport: EndpointTransport::Quic,
                    address: format!("quic://localhost:{}/{name}", self.server().address.port()),
                    capabilities: media.iter().map(|m| (*m).into()).collect(),
                    secret_ref: None,
                },
            )
            .unwrap()
        else {
            panic!("device endpoint")
        };
        self.server()
            .store
            .execute_provisioning(
                &actor.credential_id,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: format!("{name}-verified"),
                    endpoint_id: endpoint_id.clone(),
                    expected_revision: 0,
                    evidence_ref: "local-behaviour-test".into(),
                },
            )
            .unwrap();
        self.server()
            .store
            .execute_provisioning(
                &actor.credential_id,
                ProvisioningCommand::SigningKey {
                    operation_id: format!("{name}-signing"),
                    identity_id: identity.into(),
                    credential_id: credential.id,
                    device_id: config.device_id.clone(),
                    key_id: config.signing_key_id.clone(),
                    algorithm: if config.signing_algorithm == "ES256" {
                        SigningAlgorithm::ES256
                    } else {
                        SigningAlgorithm::EdDSA
                    },
                    public_key: URL_SAFE_NO_PAD.encode(public),
                    not_before: chrono::Utc::now().timestamp() - 1,
                    expires_at: chrono::Utc::now().timestamp() + 600,
                    expected_revision: None,
                },
            )
            .unwrap();
        (config, endpoint_id)
    }

    /// A device of the owner that enrolled itself: an operator approved the
    /// request and the device proved its key. The credential it got names one
    /// endpoint.
    pub fn enrolled_device(
        &self,
        name: &str,
        operations: &[&str],
    ) -> (CanonicalClientConfig, String) {
        use connect_protocol::enrollment::{
            EnrollmentClaim, EnrollmentRequest, EnrollmentTransport,
        };
        use ed25519_dalek::Signer;
        let store = &self.server().store;
        let actor = store.authenticate(&self.admin).unwrap();
        let now = chrono::Utc::now().timestamp();
        let mut scope = Scope::collaboration(vec![]).operations;
        scope.extend(operations.iter().map(|op| (*op).to_owned()));
        let mut config = self.owner.clone();
        config.device_id = format!("{name}-device");
        config.signing_key_id = format!("{name}-key");
        config.signing_algorithm = "EdDSA".into();
        config.signing_private_key = self.temp.path().join(format!("{name}.der"));
        signing(&config.signing_private_key, "EdDSA");
        // The seed follows the fixed 16-byte head of an Ed25519 PKCS#8 file.
        let file = std::fs::read(&config.signing_private_key).unwrap();
        let key = ed25519_dalek::SigningKey::from_bytes(file[16..48].try_into().unwrap());
        let approved = store
            .approve_enrollment(
                &actor.credential_id,
                EnrollmentRequest {
                    operation_id: format!("{name}-approve"),
                    completion_operation_id: format!("{name}-complete"),
                    identity_id: config.identity_id.clone(),
                    device: DeviceSpec {
                        id: config.device_id.clone(),
                        kind: config.device_kind.clone(),
                        platform: config.device_platform.clone(),
                    },
                    key_id: config.signing_key_id.clone(),
                    algorithm: SigningAlgorithm::EdDSA,
                    public_key: URL_SAFE_NO_PAD.encode(key.verifying_key().as_bytes()),
                    transport: EnrollmentTransport::Quic,
                    endpoint_address: format!(
                        "quic://localhost:{}/{name}",
                        self.server().address.port()
                    ),
                    capabilities: vec!["audio".into()],
                    browser_origin: None,
                    operations: scope.into_iter().collect(),
                    // Only the people in the call. The operator who provisioned
                    // the device has no part in moving to it.
                    recipients: vec![
                        self.peer.identity_id.clone(),
                        self.owner.identity_id.clone(),
                    ],
                    credential_expires_at: now + 600,
                    challenge_expires_at: now + 300,
                },
            )
            .unwrap();
        let offer = approved.outcome().unwrap().clone();
        drop(approved);
        let claimed = store
            .claim_enrollment(
                EnrollmentClaim {
                    operation_id: offer.request.completion_operation_id.clone(),
                    enrollment_id: offer.enrollment_id.clone(),
                    identity_id: offer.request.identity_id.clone(),
                    device_id: offer.request.device.id.clone(),
                    endpoint_id: offer.endpoint_id.clone(),
                    key_id: offer.request.key_id.clone(),
                    transport: offer.request.transport,
                    browser_origin: None,
                    challenge: offer.challenge.clone(),
                    signature: URL_SAFE_NO_PAD
                        .encode(key.sign(&offer.proof_message().unwrap()).to_bytes()),
                },
                None,
            )
            .unwrap();
        config.credential = claimed.outcome().unwrap().credential.credential.clone();
        (config, offer.endpoint_id)
    }
}

/// Wait for one control reply, skipping passive lifecycle facts and journal hints.
pub async fn receive_control(client: &mut CanonicalClient) -> connect_client::Result<Envelope> {
    control_or_wake(client, None, Instant::now() + Duration::from_secs(8)).await
}

/// The signed reader is the only consumer of this peer. Retain notices
/// for the active subscription even when they race its reply or ACK.
async fn control_or_wake(
    client: &mut CanonicalClient,
    watched: Option<&CommandScope>,
    until: Instant,
) -> connect_client::Result<Envelope> {
    use rvoip_uctp::v2::Scope;
    loop {
        if Instant::now() >= until {
            return Err(ClientError::Timeout);
        }
        let frame = tokio::time::timeout_at(until, client.receive())
            .await
            .map_err(|_| ClientError::Timeout)??;
        if frame.kind() == "operation.updated"
            && frame.scope(Scope::Reply).is_none()
            && frame.expected_revision().is_none()
        {
            if watched.is_some_and(|scope| {
                frame.scope(Scope::Operation).is_some_and(|id| {
                    scope.operation_id.as_deref() == Some(id)
                        && frame.original()["payload"]["operation_id"] == id
                }) && frame
                    .scope(Scope::Conversation)
                    .is_none_or(|id| scope.conversation_id.as_deref() == Some(id))
                    && frame
                        .scope(Scope::Session)
                        .is_none_or(|id| scope.session_id.as_deref() == Some(id))
                    && frame
                        .scope(Scope::Connection)
                        .is_none_or(|id| scope.connection_id.as_deref() == Some(id))
            }) {
                return Ok(frame);
            }
            continue;
        }
        let passive = matches!(
            frame.kind(),
            "session.started"
                | "recording.vcon-ready"
                | "session.ended"
                | "session.participant.joined"
                | "session.participant.left"
                | "connection.ready"
                | "stream.opened"
                | "stream.closed"
                | "connection.quality"
        );
        if !passive {
            return Ok(frame);
        }
    }
}

pub fn mirrored_answer(callback: &Envelope, capabilities: &Value) -> Value {
    let p = &callback.original()["payload"];
    let streams = p["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})
        })
        .collect::<Vec<_>>();
    json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":capabilities,"streams_answered":streams,"substrate_setup":p["substrate_setup"]})
}

fn first_handle(envelope: &Envelope) -> u16 {
    u16::try_from(
        envelope.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
            .as_u64()
            .unwrap(),
    )
    .unwrap()
}

/// Offer one sendrecv PCMU stream for `connection` and confirm the server's
/// parameter request. Returns the media handle of the new stream.
pub async fn join_audio(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
    stream: &str,
) -> u16 {
    join_audio_in(client, (cid, SESSION), operation, connection, stream).await
}

/// [`join_audio`] for a named Session of a conversation.
pub async fn join_audio_in(
    client: &mut CanonicalClient,
    (cid, session): (&str, &str),
    operation: &str,
    connection: &str,
    stream: &str,
) -> u16 {
    let can = pcmu_capabilities();
    join_audio_with(client, (cid, session), operation, connection, stream, &can).await
}

/// [`join_audio_in`] from a device that can do `capabilities`.
pub async fn join_audio_with(
    client: &mut CanonicalClient,
    (cid, session): (&str, &str),
    operation: &str,
    connection: &str,
    stream: &str,
    capabilities: &Value,
) -> u16 {
    let offer = json!({"substrate":"quic","capabilities":capabilities,"streams_offered":[{"id":stream,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    offer_audio_with(client, (cid, session), operation, connection, offer).await
}

/// Open an isolated audio connection that may later take a call over.
pub async fn prepare_audio(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
) -> u16 {
    let offer = json!({"substrate":"quic","capabilities":pcmu_capabilities(),"handoff_preparation":{"profile":"connect-handoff-preparation-v1"},"streams_offered":[{"id":format!("{connection}-voice"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    offer_audio_with(client, (cid, SESSION), operation, connection, offer).await
}

/// Make `offer`, whose first stream is audio. Returns the handle of that one.
pub async fn offer_audio_with(
    client: &mut CanonicalClient,
    (cid, session): (&str, &str),
    operation: &str,
    connection: &str,
    offer: Value,
) -> u16 {
    first_handle(&offer_media(client, (cid, session), operation, connection, offer).await)
}

/// Offer the streams of `offer` for `connection` and confirm the server's
/// parameter request. Returns the server's answer, which names each handle.
pub async fn offer_media(
    client: &mut CanonicalClient,
    (cid, session): (&str, &str),
    operation: &str,
    connection: &str,
    offer: Value,
) -> Envelope {
    let held = hold_offer(client, (cid, session), operation, connection, offer).await;
    let answer = held.answer.clone();
    held.confirm(client).await;
    answer
}

/// An offer that the server has answered and whose parameter request the client
/// has not confirmed yet, as on a slow line.
pub struct HeldOffer {
    answer: Envelope,
    callback: Envelope,
    capabilities: Value,
    scope: CommandScope,
}

impl HeldOffer {
    pub async fn confirm(self, client: &mut CanonicalClient) -> u16 {
        let mirrored = mirrored_answer(&self.callback, &self.capabilities);
        client
            .answer_connection_offer(
                &self.callback,
                serde_json::from_value(mirrored).unwrap(),
                &self.scope,
            )
            .await
            .unwrap();
        first_handle(&self.answer)
    }
}

/// The first half of [`offer_media`].
pub async fn hold_offer(
    client: &mut CanonicalClient,
    (cid, session): (&str, &str),
    operation: &str,
    connection: &str,
    offer: Value,
) -> HeldOffer {
    let capabilities = offer["capabilities"].clone();
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(session.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(0),
    };
    let request = client
        .send_value("connection.offer", offer, scope.clone())
        .await
        .unwrap();
    let answer = receive_control(client).await.unwrap();
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    assert_eq!(answer.original()["in_reply_to"], request);
    let callback = receive_control(client).await.unwrap();
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{:?}",
        callback.original()
    );
    HeldOffer {
        answer,
        callback,
        capabilities,
        scope,
    }
}

/// Both people's other devices get the refusal that any name in use gets.
pub async fn name_refused(host: &Host, cid: &str, name: &str, when: &str) {
    for (person, who) in [
        (&host.owner.identity_id, "same-person"),
        (&host.peer.identity_id, "other-person"),
    ] {
        let tag = format!("{who}-{when}");
        let (config, _) = host.device(person, &tag, &["stream.subscribe"]);
        let mut client = CanonicalClient::open(config).await.unwrap();
        let used = offer_audio(&mut client, cid, &format!("{tag}-used"), REMOTE).await;
        assert_eq!(used, Err("operation_conflict".into()), "{tag}");
        let reply = offer_audio(&mut client, cid, &tag, name).await;
        assert_eq!(reply, used, "{tag}");
        let _ = client.shutdown().await;
    }
}

/// The kind of the first answer to one ordinary audio offer, or the reason of
/// its refusal.
pub async fn offer_audio(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
) -> Result<String, String> {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(0),
    };
    let offer = json!({
        "substrate": "quic",
        "capabilities": pcmu_capabilities(),
        "streams_offered": [{
            "id": "other-voice", "kind": "audio", "direction": "sendrecv",
            "codec_preferences": ["g.711-mu"],
        }],
    });
    client
        .send_value("connection.offer", offer, scope)
        .await
        .map_err(|error| format!("{error:?}"))?;
    let reply = receive_control(client)
        .await
        .map_err(|error| format!("{error:?}"))?;
    if reply.kind() == "error" {
        let error = &reply.original()["payload"];
        return Err(error["reason"].as_str().unwrap().into());
    }
    Ok(reply.kind().into())
}

/// Subscribe `connection` to the audio of `stream` and wait for completion,
/// answering any parameter re-offer on the way.
pub async fn subscribe(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    revision: u64,
    stream: &str,
) {
    let one = json!([{"strm_id":stream}]);
    let can = pcmu_capabilities();
    subscribe_to(client, cid, connection, operation, revision, &one, &can).await;
}

/// [`subscribe`] to all of `subscriptions` from a device that can do
/// `capabilities`. Returns the last parameter offer, which names the handle of
/// every stream that this device now receives.
pub async fn subscribe_to(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    revision: u64,
    subscriptions: &Value,
    capabilities: &Value,
) -> Option<Envelope> {
    let selection = ("stream.subscribe", json!({"subscriptions":subscriptions}));
    select_streams(
        client,
        cid,
        connection,
        operation,
        revision,
        selection,
        capabilities,
    )
    .await
}

/// Send one `selection`, a command and its payload, and see it through.
pub async fn select_streams(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    revision: u64,
    selection: (&str, Value),
    capabilities: &Value,
) -> Option<Envelope> {
    let place = (cid, SESSION, connection);
    select_streams_in(client, place, operation, revision, selection, capabilities).await
}

/// [`select_streams`] in the Session with this ID.
pub async fn select_streams_in(
    client: &mut CanonicalClient,
    (cid, session, connection): (&str, &str, &str),
    operation: &str,
    revision: u64,
    (command, payload): (&str, Value),
    capabilities: &Value,
) -> Option<Envelope> {
    let mut negotiated = None;
    let until = Instant::now() + Duration::from_secs(8);
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(session.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(revision),
    };
    use rvoip_uctp::v2::{OperationState, Payload, Scope};
    tokio::time::timeout_at(until, async {
        let mut reply_to = Some(
            client
                .send_value(command, payload, scope.clone())
                .await
                .unwrap(),
        );
        let mut record = None;
        let mut last_revision = None;
        let mut state = None;
        // A pending submission gets one signed Get to arm the route.
        // A subsequent Get requires a matching notice from that route.
        let mut read_due = true;
        loop {
            assert!(Instant::now() < until, "subscription {operation} timed out");
            if reply_to.is_none() && read_due {
                read_due = false;
                let read = CommandScope {
                    operation_id: None,
                    expected_revision: None,
                    ..scope.clone()
                };
                reply_to = Some(
                    client
                        .send_value("operation.get", json!({"operation_id":operation}), read)
                        .await
                        .unwrap(),
                );
            }
            let frame = control_or_wake(client, Some(&scope), until).await.unwrap();
            match frame.payload() {
                Payload::ConnectionOffer(_) => {
                    client
                        .answer_connection_offer(
                            &frame,
                            serde_json::from_value(mirrored_answer(&frame, capabilities)).unwrap(),
                            &scope,
                        )
                        .await
                        .unwrap();
                    negotiated = Some(frame);
                }
                Payload::OperationUpdated(update) if frame.scope(Scope::Reply).is_none() => {
                    assert_eq!(frame.scope(Scope::Operation), Some(operation));
                    assert_eq!(update.operation_id.as_str(), operation);
                    read_due = true;
                }
                Payload::OperationUpdated(update) => {
                    let request = reply_to.as_deref().expect("unsolicited subscription reply");
                    assert_eq!(frame.scope(Scope::Reply), Some(request));
                    assert_eq!(update.operation_id.as_str(), operation);
                    assert_eq!(update.command_type.as_deref(), Some(command));
                    assert_eq!(update.expected_revision, Some(revision));
                    let id = update
                        .record_id
                        .as_ref()
                        .expect("missing subscription record");
                    assert_eq!(
                        record.get_or_insert_with(|| id.clone()).as_str(),
                        id.as_str()
                    );
                    assert!(last_revision.is_none_or(|last| update.revision >= last));
                    last_revision = Some(update.revision);
                    assert!(state.replace(update.state).is_none(), "duplicate receipt");
                    assert!(
                        matches!(
                            update.state,
                            OperationState::Accepted
                                | OperationState::Preparing
                                | OperationState::Ready
                                | OperationState::Committing
                                | OperationState::Completed
                        ),
                        "subscription failed: {:?}",
                        frame.original()
                    );
                }
                Payload::Ack(_) => {
                    let request = reply_to.take().expect("unsolicited ACK");
                    assert_eq!(frame.scope(Scope::Reply), Some(request.as_str()));
                    if state.take().expect("ACK without subscription receipt")
                        == OperationState::Completed
                    {
                        return negotiated;
                    }
                }
                _ => panic!(
                    "unexpected subscription reply {}: {:?}",
                    frame.kind(),
                    frame.original()
                ),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("subscription {operation} exceeded its deadline"))
}

/// An established native audio party.
pub struct Party {
    pub client: CanonicalClient,
    pub connection: String,
    pub handle: u16,
    pub sequence: u32,
    pub ssrc: u32,
    pub clock: Instant,
}
impl Party {
    pub fn new(client: CanonicalClient, connection: &str, handle: u16, ssrc: u32) -> Self {
        Self {
            client,
            connection: connection.into(),
            handle,
            sequence: 1,
            ssrc,
            clock: Instant::now(),
        }
    }
    /// Send one marked 20 ms PCMU frame (an audible square wave, never silence).
    pub fn speak(&mut self) -> connect_client::Result<()> {
        self.say(marked_frame())
    }
    /// Send one 20 ms PCMU frame with these samples.
    pub fn say(&mut self, samples: Vec<u8>) -> connect_client::Result<()> {
        self.sequence = self.sequence.wrapping_add(1);
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: self.handle,
            seq: self.sequence,
            rtp: RtpMediaPayload {
                payload: samples.into(),
                payload_type: 0,
                sequence_number: self.sequence as u16,
                timestamp: (self.clock.elapsed().as_micros() * 8 / 1000) as u32,
                ssrc: self.ssrc,
            },
        })
        .unwrap();
        self.client.send_native_media_datagram(&packet)
    }
}
pub fn marked_frame() -> Vec<u8> {
    (0..160)
        .map(|i| if i % 16 < 8 { 0x80 } else { 0x00 })
        .collect()
}
/// True when a received PCMU payload carries audible (non-silent) samples.
pub fn audible(payload: &[u8]) -> bool {
    payload.iter().any(|v| *v != 0xff && *v != 0x7f)
}
/// Read one RTP datagram's PCMU payload, if it is audio.
pub fn pcmu_payload(bytes: &[u8]) -> Option<(u16, Vec<u8>, u32)> {
    match observe_native_media_datagram(bytes).ok()? {
        ObservedNativeMediaDatagram::Rtp(packet) => {
            let stream = packet.stream_local_id;
            let p = packet.rtp.into_packet();
            (p.header.payload_type == 0).then(|| (stream, p.payload.to_vec(), p.header.timestamp))
        }
        _ => None,
    }
}

/// The three-party call every replace test starts from: the owner's first
/// device (OLD) and the remote party (REMOTE) in a two-way audio call.
pub struct Call {
    pub cid: String,
    pub owner_participant: String,
    pub remote_participant: String,
    pub old: Party,
    pub remote: Party,
    pub remote_config: CanonicalClientConfig,
}

pub async fn establish_call(host: &Host) -> Call {
    let mut call = negotiate_call(host).await;
    activate_call(&mut call).await;
    call
}

/// Signed offer and subscription receipts alone do not start a Session.
pub async fn negotiate_call(host: &Host) -> Call {
    negotiate_call_with(host, &[]).await
}

/// The same call with `extras` (identity IDs) who also accepted the
/// invitation. Their devices connect later, through [`join_audio`].
pub async fn negotiate_call_with(host: &Host, extras: &[&str]) -> Call {
    negotiate_call_for(host, extras, &[]).await
}

/// The same call; the remote party's device may also do `remote_may`.
pub async fn negotiate_call_for(host: &Host, extras: &[&str], remote_may: &[&str]) -> Call {
    negotiate_call_in(host, extras, remote_may, &["g.711-mu"]).await
}

/// The same call in a Session that allows the audio codecs `audio`.
pub async fn negotiate_call_in(
    host: &Host,
    extras: &[&str],
    remote_may: &[&str],
    audio: &[&str],
) -> Call {
    negotiate_call_with_media(host, extras, remote_may, json!({"audio":audio})).await
}

/// The same call in a Session that allows `media`.
pub async fn negotiate_call_with_media(
    host: &Host,
    extras: &[&str],
    remote_may: &[&str],
    media: Value,
) -> Call {
    let mut old = CanonicalClient::open(host.owner.clone()).await.unwrap();
    let (remote_config, _) = host.device(
        &host.peer.identity_id,
        "replace-remote",
        &[
            &["stream.subscribe", "stream.unsubscribe", "connection.end"],
            remote_may,
        ]
        .concat(),
    );
    let people = std::iter::once(host.peer.identity_id.clone())
        .chain(extras.iter().map(|id| (*id).to_owned()))
        .collect::<Vec<_>>();
    let mut input = connect_client::conversations::CreateRequest::persistent(people.clone());
    input.tenant_id = Some(TENANT.into());
    let room = old
        .create_conversation("replace-room", input)
        .await
        .unwrap();
    let remote_participant = room
        .participants
        .iter()
        .find(|p| p.identity_id == host.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let owner_participant = room
        .participants
        .iter()
        .find(|p| p.identity_id == host.owner.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let mut invited = room
        .participants
        .iter()
        .filter(|p| people.contains(&p.identity_id))
        .map(|p| p.participant_id.clone())
        .collect::<Vec<_>>();
    invited.sort();
    assert_eq!(invited.len(), people.len());
    old.session_command(Request {
        operation_id: "replace-invite".into(),
        conversation_id: room.id.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: invited,
            medium: if media["data"].is_null() {
                "voice"
            } else {
                "mixed"
            }
            .into(),
            intent: "conference".into(),
            capabilities: media.clone(),
        },
    })
    .await
    .unwrap();
    for (index, identity) in people.iter().enumerate() {
        let accept_key = host.issue(identity, &[]);
        let mut accept = CanonicalHttpClient::open(host.http_config(&accept_key.token))
            .await
            .unwrap();
        accept
            .session_command(Request {
                operation_id: match index {
                    0 => "replace-accept".into(),
                    _ => format!("replace-accept-{index}"),
                },
                conversation_id: room.id.clone(),
                session_id: SESSION.into(),
                by_participant: None,
                expected_revision: Some(index as u64),
                action: Action::Accept {
                    capabilities: media.clone(),
                },
            })
            .await
            .unwrap();
        // The inviting device hears every answer on its own connection.
        let told = receive_control(&mut old).await.unwrap();
        assert_eq!(told.kind(), "session.accept", "{:?}", told.original());
    }
    let cid = room.id;
    let mut remote = CanonicalClient::open(remote_config.clone()).await.unwrap();
    let old_handle = join_audio(&mut old, &cid, "replace-old-offer", OLD, "old-voice").await;
    let remote_handle = join_audio(
        &mut remote,
        &cid,
        "replace-remote-offer",
        REMOTE,
        "remote-voice",
    )
    .await;
    wait_completed(host, &host.owner.credential, &cid, "replace-old-offer").await;
    wait_completed(
        host,
        &remote_config.credential,
        &cid,
        "replace-remote-offer",
    )
    .await;
    subscribe(
        &mut old,
        &cid,
        OLD,
        "replace-old-hears-remote",
        1,
        "remote-voice",
    )
    .await;
    subscribe(
        &mut remote,
        &cid,
        REMOTE,
        "replace-remote-hears-old",
        1,
        "old-voice",
    )
    .await;
    Call {
        cid,
        owner_participant,
        remote_participant,
        old: Party::new(old, OLD, old_handle, 0x6f6c_6401),
        remote: Party::new(remote, REMOTE, remote_handle, 0x7265_6d01),
        remote_config,
    }
}

/// A call with a third person. They talk with the remote party on their own
/// device; the device that moves is not subscribed to them.
pub async fn three_person_call(host: &Host) -> (Call, Party, String) {
    three_person_call_in(host, &["g.711-mu"], &pcmu_capabilities()).await
}

/// The same call in a Session that allows the audio codecs `audio`, where the
/// third person's device can do `third_can`. Everybody still starts in PCMU.
pub async fn three_person_call_in(
    host: &Host,
    audio: &[&str],
    third_can: &Value,
) -> (Call, Party, String) {
    let identity = host
        .server()
        .store
        .create_identity("behaviour-third")
        .unwrap()
        .id;
    let mut call = negotiate_call_in(host, &[&identity], &[], audio).await;
    let (config, _) = host.device(
        &identity,
        "third",
        &["stream.subscribe", "stream.unsubscribe"],
    );
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let handle = join_audio_with(
        &mut client,
        (&call.cid, SESSION),
        "third-offer",
        THIRD,
        "third-voice",
        third_can,
    )
    .await;
    wait_completed(host, &config.credential, &call.cid, "third-offer").await;
    subscribe(
        &mut client,
        &call.cid,
        THIRD,
        "third-hears-remote",
        1,
        "remote-voice",
    )
    .await;
    let mut third = Party::new(client, THIRD, handle, 0x7468_6901);
    activate_call_with(&mut call, Some(&mut third)).await;
    assert!(
        hears(&mut call.remote, &mut third).await,
        "remote→third before the transfer"
    );
    (call, third, config.credential)
}

pub async fn signed_session(call: &mut Call) -> connect_protocol::events::SessionSnapshot {
    use connect_protocol::events::SnapshotItem;
    let page = call
        .old
        .client
        .conversation_snapshot(
            &call.cid,
            serde_json::from_value(json!({"limit":100})).unwrap(),
        )
        .await
        .unwrap();
    assert!(!page.has_more && page.next_page.is_none());
    let mut sessions = page.items.into_iter().filter_map(|item| {
        match serde_json::from_value::<SnapshotItem>(item).unwrap() {
            SnapshotItem::Session(s) if s.id == SESSION => Some(s),
            _ => None,
        }
    });
    let session = sessions.next().expect("missing signed Session view");
    assert!(sessions.next().is_none());
    assert_eq!(session.conversation_id, call.cid);
    session
}

/// ORCH-SESSION-START/commit-start must precede ORCH-REPLACE/begin.
/// Send actual public audio before measuring the switch. Both signed peers
/// are already connected and can queue the start while media is in flight.
pub async fn activate_call(call: &mut Call) {
    activate_call_with(call, None).await;
}

/// The same start with a third person, who accepted and is connected.
pub async fn activate_call_with(call: &mut Call, mut third: Option<&mut Party>) {
    let people = 2 + usize::from(third.is_some());
    use rvoip_uctp::v2::{Payload, Scope};
    let before = signed_session(call).await;
    assert!(
        matches!(before.state.as_str(), "accepted" | "ready"),
        "fresh Session must await public media before activation, got {}",
        before.state
    );
    tokio::time::timeout(Duration::from_secs(8), async {
        let mut old = call.old.client.claim_native_datagrams().unwrap();
        let mut remote = call.remote.client.claim_native_datagrams().unwrap();
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let (mut old_heard, mut remote_heard) = (false, false);
        while !old_heard || !remote_heard {
            tokio::select! {
                _ = tick.tick() => {
                    call.old.speak().unwrap();
                    call.remote.speak().unwrap();
                    if let Some(third) = third.as_mut() {
                        third.speak().unwrap();
                    }
                }
                bytes = old.receive() => {
                    old_heard |= pcmu_payload(&bytes.unwrap()).is_some_and(|(_, p, _)| audible(&p));
                }
                bytes = remote.receive() => {
                    remote_heard |= pcmu_payload(&bytes.unwrap()).is_some_and(|(_, p, _)| audible(&p));
                }
            }
        }
        drop((old, remote));
        loop {
            let frame = call.old.client.receive().await.unwrap();
            let Payload::SessionStarted(start) = frame.payload() else {
                assert!(
                    frame.scope(Scope::Reply).is_none()
                        && matches!(
                            frame.kind(),
                            "session.participant.joined"
                                | "connection.ready"
                                | "stream.opened"
                                | "connection.quality"
                                | "operation.updated"
                        ),
                    "unexpected frame before activation: {}",
                    frame.kind()
                );
                continue;
            };
            assert_eq!(frame.scope(Scope::Conversation), Some(call.cid.as_str()));
            assert_eq!(frame.scope(Scope::Session), Some(SESSION));
            for field in [Scope::Connection, Scope::Operation, Scope::Reply] {
                assert!(frame.scope(field).is_none());
            }
            assert_eq!(start.participants_present.len(), people);
            assert_eq!(start.active_connections.len(), people);
            for (id, pid) in [
                (OLD, call.owner_participant.as_str()),
                (REMOTE, call.remote_participant.as_str()),
            ] {
                assert!(start.participants_present.iter().any(|p| p.as_str() == pid));
                assert!(start.active_connections.iter().any(|c| {
                    c.connid.as_str() == id && c.participant_id.as_str() == pid && c.transport == "quic"
                }));
            }
            break;
        }
        let committed = signed_session(call).await;
        assert_eq!(committed.state, "active");
        assert_eq!(committed.topology_revision, before.topology_revision);
    })
    .await
    .expect("public audio and signed Session start deadline");
}

// A Store notification only schedules an HTTP read. Runtime offers omit
// conversation/session on the hint, so match the immutable public record
// before reading again, even if another actor used the same operation ID.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Preparation,
    Settlement,
}

struct OperationSignal {
    operation: String,
    cid: String,
    owner: Option<String>,
    phase: Phase,
    sender: tokio::sync::broadcast::Sender<(String, bool)>,
}
impl connect_store::StoreChangeSignal for OperationSignal {
    fn changed(&self, change: &connect_store::StoreChange) {
        use connect_store::StoreChange;
        let (row, lost) = match change {
            StoreChange::Operation(row)
                if (self.phase == Phase::Preparation
                    && row.state == "preparing"
                    && row.progress)
                    || matches!(
                        row.state.as_str(),
                        "completed" | "cancelled" | "failed" | "unknown" | "interrupted"
                    ) =>
            {
                (row, false)
            }
            StoreChange::OperationLost(row) => (row, true),
            _ => return,
        };
        if row.operation_id == self.operation
            && self.owner.as_ref().is_none_or(|id| id == &row.owner_id)
            && row
                .conversation_id
                .as_ref()
                .is_none_or(|id| id == &self.cid)
            && row.session_id.as_deref().is_none_or(|id| id == SESSION)
        {
            let _ = self.sender.send((row.record_id.clone(), lost));
        }
    }
}

struct OperationWake {
    _signal: Arc<dyn connect_store::StoreChangeSignal>,
    receiver: tokio::sync::broadcast::Receiver<(String, bool)>,
}
impl OperationWake {
    fn arm(
        store: &connect_store::Store,
        owner: Option<&str>,
        cid: &str,
        operation: &str,
        phase: Phase,
    ) -> Self {
        let (sender, receiver) = tokio::sync::broadcast::channel(8);
        let signal: Arc<dyn connect_store::StoreChangeSignal> = Arc::new(OperationSignal {
            operation: operation.into(),
            cid: cid.into(),
            owner: owner.map(str::to_owned),
            phase,
            sender,
        });
        store.register_store_changes(&signal).unwrap();
        Self {
            _signal: signal,
            receiver,
        }
    }

    async fn published(&mut self, original: &str) {
        loop {
            let (record, lost) = self
                .receiver
                .recv()
                .await
                .expect("operation wake lost or closed");
            if record == original {
                assert!(!lost, "unconfirmed publication of {original}");
                return;
            }
        }
    }
}

/// Confirm a setup offer through the public HTTP interface. Retain any
/// settlement during the first read and stop on loss or uncertainty.
pub async fn wait_completed(host: &Host, credential: &str, cid: &str, operation: &str) {
    wait_command_completed(host, credential, cid, operation, "connection.offer").await;
}

/// `wait_completed` for an operation of another command type.
pub async fn wait_command_completed(
    host: &Host,
    credential: &str,
    cid: &str,
    operation: &str,
    command_type: &str,
) {
    use rvoip_uctp::v2::payloads::OperationState;

    let until = Instant::now() + Duration::from_secs(8);
    let mut wake = OperationWake::arm(
        &host.server().store,
        None,
        cid,
        operation,
        Phase::Settlement,
    );
    tokio::time::timeout_at(until, async {
        let mut http = CanonicalHttpClient::open(host.http_config(credential))
            .await
            .unwrap();
        let first = http
            .operation_get(operation, conversation_scope(cid))
            .await
            .unwrap();
        assert_eq!(first.operation_id.as_str(), operation);
        assert_eq!(first.command_type.as_deref(), Some(command_type));
        let original = first.record_id.as_ref().expect("missing offer record");
        match first.state {
            OperationState::Completed => return,
            OperationState::Accepted
            | OperationState::Preparing
            | OperationState::Ready
            | OperationState::Committing => {}
            other => panic!("{command_type} {operation} did not complete: {other:?}"),
        }
        wake.published(original.as_str()).await;
        let final_read = http
            .operation_get(operation, conversation_scope(cid))
            .await
            .unwrap();
        assert_eq!(final_read.operation_id, first.operation_id);
        assert_eq!(final_read.record_id, first.record_id);
        assert_eq!(final_read.command_type, first.command_type);
        assert!(final_read.revision >= first.revision);
        assert_eq!(final_read.state, OperationState::Completed);
    })
    .await
    .unwrap_or_else(|_| panic!("{command_type} {operation} did not complete before its deadline"));
}

pub fn conversation_scope(cid: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        ..Default::default()
    }
}
pub fn source_scope(cid: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(OLD.into()),
        ..Default::default()
    }
}

/// Current topology revision of the call, read through the public SDK snapshot.
pub async fn topology_revision(reader: &CanonicalClientConfig, cid: &str) -> u64 {
    let client = connect_client::sdk::Client::connect(reader.clone(), TENANT.parse().unwrap())
        .await
        .unwrap();
    let snapshot = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap())
        .refresh(request_options())
        .await
        .unwrap();
    client.close(request_options()).await.unwrap();
    snapshot.topology_revision.get()
}

/// Current state and generation of one connection, through the SDK snapshot.
pub async fn connection_state(
    reader: &CanonicalClientConfig,
    cid: &str,
    connection: &str,
) -> Option<(String, u64)> {
    let client = connect_client::sdk::Client::connect(reader.clone(), TENANT.parse().unwrap())
        .await
        .unwrap();
    let snapshot = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap())
        .connection_by_id(connection.parse().unwrap())
        .refresh(request_options())
        .await;
    client.close(request_options()).await.unwrap();
    snapshot.ok().map(|s| (s.state, s.generation))
}

/// The revision a device's next choice of voices must name.
pub async fn listening_revision(reader: &CanonicalClientConfig, cid: &str, id: &str) -> u64 {
    let client = connect_client::sdk::Client::connect(reader.clone(), TENANT.parse().unwrap())
        .await
        .unwrap();
    let state = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap())
        .connection_by_id(id.parse().unwrap())
        .refresh(request_options())
        .await
        .unwrap();
    client.close(request_options()).await.unwrap();
    state.stream_revision.unwrap().get()
}

/// Two people in the call choose to hear each other's named voice.
pub async fn hear_each_other(
    reader: &CanonicalClientConfig,
    cid: &str,
    (one, voice): (&mut Party, &str),
    (other, other_voice): (&mut Party, &str),
) {
    for (listener, wanted) in [(one, other_voice), (other, voice)] {
        let revision = listening_revision(reader, cid, &listener.connection).await;
        let operation = format!("{}-hears-{wanted}", listener.connection);
        subscribe(
            &mut listener.client,
            cid,
            &listener.connection,
            &operation,
            revision,
            wanted,
        )
        .await;
    }
}

/// The owner joins the running call again on a device it has not seen before.
/// Their voice there is called `back-voice`.
pub async fn come_back(host: &Host, cid: &str) -> Party {
    let (config, _) = host.device(&host.owner.identity_id, "came-back", &["stream.subscribe"]);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let handle = join_audio(&mut client, cid, "back-offer", "came-back", "back-voice").await;
    wait_completed(host, &config.credential, cid, "back-offer").await;
    Party::new(client, "came-back", handle, 0x6261_636b)
}

pub fn request_options() -> connect_client::sdk::RequestOptions {
    connect_client::sdk::RequestOptions::new(Duration::from_secs(20)).unwrap()
}

pub fn replace_command(
    operation: &str,
    cid: &str,
    expected_revision: u64,
    endpoint: &str,
) -> TransitionCommand {
    TransitionCommand {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: SESSION.into(),
        connection_id: Some(OLD.into()),
        expected_revision,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint.into()),
            candidate_connid: None,
            retained_connid: REMOTE.into(),
            video: None,
        },
        payload_extensions: Default::default(),
    }
}

/// The public controller: an HTTP application client with its own credential.
pub struct Controller {
    pub http: CanonicalHttpClient,
    pub token: String,
    store: std::sync::Weak<connect_store::Store>,
    owner: String,
}
impl Controller {
    pub async fn open(host: &Host, operations: &[&str]) -> Self {
        let key = host.issue(&host.owner.identity_id, operations);
        Self::resume(host, key.token).await
    }
    /// Reopen the original credential against this installation incarnation.
    pub async fn resume(host: &Host, token: String) -> Self {
        Self::from_config(
            host.http_config(&token),
            &host.server().store,
            host.owner.identity_id.clone(),
        )
        .await
    }

    pub async fn from_config(
        config: ApplicationClientConfig,
        store: &Arc<connect_store::Store>,
        owner: String,
    ) -> Self {
        Self {
            token: config.credential.clone(),
            http: CanonicalHttpClient::open(config).await.unwrap(),
            store: Arc::downgrade(store),
            owner,
        }
    }
    /// One public read after a preparation wake. The typed status alone
    /// omits the extension that distinguishes an allocatable target.
    pub async fn prepared_status(&mut self, command: &TransitionCommand) -> OperationUpdated {
        let record = self.preparation_status(command).await;
        assert_eq!(state_of(&record), "preparing");
        record
    }
    async fn preparation_status(&mut self, command: &TransitionCommand) -> OperationUpdated {
        use rvoip_uctp::v2::Payload;
        let batch = self
            .http
            .request_value(
                "operation.get",
                json!({"operation_id":command.operation_id}),
                CommandScope {
                    connection_id: command.connection_id.clone(),
                    ..source_scope(&command.conversation_id)
                },
            )
            .await
            .unwrap();
        batch.ack().unwrap();
        let mut prepared = None;
        for frame in &batch.frames {
            match frame.payload() {
                Payload::OperationUpdated(record) if prepared.is_none() => {
                    assert_eq!(record.operation_id.as_str(), command.operation_id);
                    // A first Preparing without its marker must fail here.
                    // Waiting for a second Preparing would conceal a premature release.
                    if state_of(record) == "preparing" {
                        assert_eq!(
                            frame.original()["payload"]["native_replacement_prepared"],
                            true,
                            "target allocation is not yet authorized"
                        );
                    }
                    prepared = Some(record.clone());
                }
                Payload::Ack(_) => {}
                _ => panic!("unexpected replacement status reply"),
            }
        }
        prepared.expect("missing preparation status")
    }
    pub async fn status(
        &mut self,
        command: &TransitionCommand,
    ) -> connect_client::Result<OperationUpdated> {
        self.http
            .operation_get(
                &command.operation_id,
                CommandScope {
                    connection_id: command.connection_id.clone(),
                    ..source_scope(&command.conversation_id)
                },
            )
            .await
    }
}

pub fn state_of(update: &OperationUpdated) -> String {
    serde_json::to_value(update.state)
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}

/// Arm the phase before the first authorized read. A matching publication
/// during that read remains queued. Loss, refusal or an uncertain response
/// must never cause an implicit mutation or another allocation.
async fn wait_phase(
    controller: &mut Controller,
    command: &TransitionCommand,
    phase: Phase,
    within: Duration,
) -> OperationUpdated {
    let until = Instant::now() + within;
    let mut wake = OperationWake::arm(
        &controller
            .store
            .upgrade()
            .expect("controller installation stopped"),
        Some(&controller.owner),
        &command.conversation_id,
        &command.operation_id,
        phase,
    );
    let mut previous: Option<OperationUpdated> = None;
    let reached = tokio::time::timeout_at(until, async {
        loop {
            let current = match phase {
                Phase::Preparation => controller.preparation_status(command).await,
                Phase::Settlement => controller.status(command).await.unwrap(),
            };
            assert_eq!(current.operation_id.as_str(), command.operation_id);
            assert_eq!(current.command_type.as_deref(), Some("connection.replace"));
            let original = current
                .record_id
                .as_ref()
                .expect("missing replacement record");
            if let Some(first) = &previous {
                assert_eq!(current.record_id, first.record_id);
                assert!(current.revision >= first.revision);
            }
            let state = state_of(&current);
            match phase {
                Phase::Preparation => {
                    if state == "preparing" {
                        return current;
                    }
                    assert!(
                        matches!(state.as_str(), "accepted"),
                        "replace left preparation early in state {state}: {:?}",
                        serde_json::to_value(&current).unwrap()
                    );
                    assert!(Instant::now() < until, "replace never reached preparing");
                }
                Phase::Settlement => {
                    if matches!(
                        state.as_str(),
                        "completed" | "failed" | "cancelled" | "unknown" | "expired" | "rejected"
                    ) {
                        return current;
                    }
                    assert!(
                        Instant::now() < until,
                        "replace stayed in {state}: {:?}",
                        serde_json::to_value(&current).unwrap()
                    );
                }
            }
            wake.published(original.as_str()).await;
            previous = Some(current);
        }
    })
    .await;
    if let Ok(current) = reached {
        return current;
    }
    // Tell a move that hangs from a wake that never came.
    let now = tokio::time::timeout(Duration::from_secs(5), controller.status(command)).await;
    panic!(
        "replacement {} exceeded its deadline: last {previous:?}, now {now:?}",
        command.operation_id
    )
}

/// Wait until the original operation leaves accepted and is preparing.
pub async fn wait_preparing(
    controller: &mut Controller,
    command: &TransitionCommand,
) -> OperationUpdated {
    wait_phase(
        controller,
        command,
        Phase::Preparation,
        Duration::from_secs(10),
    )
    .await
}

/// Wait for a terminal state or an unresolved outcome through public status.
pub async fn wait_terminal(
    controller: &mut Controller,
    command: &TransitionCommand,
) -> OperationUpdated {
    wait_phase(
        controller,
        command,
        Phase::Settlement,
        Duration::from_secs(20),
    )
    .await
}

/// The new device as a public signed native client. It goes through the
/// documented target steps: allocate, begin media, answer the parameter
/// offer, decode real audio on the private preparation stream, then submit
/// decoded readiness.
pub struct Target {
    pub client: CanonicalClient,
    pub scope: Option<CommandScope>,
    pub handle: u16,
    readiness: Option<NativeReplacementReadiness>,
    pub ready: Option<NativeReplacementReady>,
    pub sequence: u32,
    pub clock: Instant,
}
fn target_offer() -> Value {
    json!({"substrate":"quic","capabilities":pcmu_capabilities(),"streams_offered":[{"id":"replacement-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]})
}
impl Target {
    pub async fn open(config: &CanonicalClientConfig) -> Self {
        Self {
            client: CanonicalClient::open(config.clone()).await.unwrap(),
            scope: None,
            handle: 0,
            readiness: None,
            ready: None,
            sequence: 1,
            clock: Instant::now(),
        }
    }
    /// wait_preparing verified the public marker on the first Preparing.
    /// Make one signed offer. Even an invalid-request refusal fails this test.
    pub async fn allocate_when_prepared(
        &mut self,
        _controller: &mut Controller,
        command: &TransitionCommand,
        root: &OperationUpdated,
    ) {
        assert_eq!(root.operation_id.as_str(), command.operation_id);
        assert!(root.record_id.is_some());
        assert_eq!(state_of(root), "preparing");
        let allocated = tokio::time::timeout(Duration::from_secs(5), self.allocate(command, root))
            .await
            .expect("target allocation deadline")
            .unwrap_or_else(|error| panic!("target allocation refused: {error:?}"));
        assert_eq!(allocated.operation_id, root.operation_id);
        assert_eq!(allocated.record_id, root.record_id);
        assert_eq!(state_of(&allocated), "preparing");
    }
    /// Consume the reserved candidate once against the original root.
    pub async fn allocate(
        &mut self,
        command: &TransitionCommand,
        root: &OperationUpdated,
    ) -> connect_client::Result<OperationUpdated> {
        self.client
            .allocate_native_replacement_target(
                command,
                root,
                serde_json::from_value(target_offer()).unwrap(),
            )
            .await
    }
    /// Only ask for the media phase, which may be refused.
    pub async fn try_begin_media(
        &mut self,
        command: &TransitionCommand,
        root: &OperationUpdated,
    ) -> connect_client::Result<()> {
        self.client
            .begin_native_replacement_media(
                command,
                root,
                serde_json::from_value(target_offer()).unwrap(),
            )
            .await
            .map(drop)
    }
    /// Begin the media phase and confirm the server's parameter offer.
    pub async fn begin_media(&mut self, command: &TransitionCommand, root: &OperationUpdated) {
        let (request, scope) = self
            .client
            .begin_native_replacement_media(
                command,
                root,
                serde_json::from_value(target_offer()).unwrap(),
            )
            .await
            .unwrap();
        let answer = receive_control(&mut self.client).await.unwrap();
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{:?}",
            answer.original()
        );
        assert_eq!(answer.original()["in_reply_to"], request);
        self.handle = first_handle(&answer);
        let callback = receive_control(&mut self.client).await.unwrap();
        assert_eq!(
            callback.kind(),
            "connection.offer",
            "{:?}",
            callback.original()
        );
        let reply = self.client.native_replacement_answer(&callback).unwrap();
        self.client
            .answer_connection_offer(&callback, reply, &scope)
            .await
            .unwrap();
        let readiness = self.client.native_replacement_readiness().unwrap();
        // This fixture has a single 8 kHz mono PCMU decoder. Bind it to the
        // verified callback rather than assuming any incoming audio is PCMU.
        let audio = readiness.audio();
        let stream = &callback.original()["payload"]["substrate_setup"]["streams"][0];
        assert_eq!(stream["strm_id"], audio.stream_id);
        assert_eq!(audio.stream_local_id, self.handle);
        assert_eq!(audio.payload_type, 0);
        let codec = &stream["codec"];
        assert!(matches!(codec["name"].as_str(), Some("pcmu" | "g.711-mu")));
        assert_eq!(codec["params"]["sample_rate"], 8000);
        assert_eq!(codec["params"]["channels"], 1);
        assert_eq!(codec["params"]["payload_type"], audio.payload_type);
        assert_eq!(
            readiness.target_generation(),
            readiness.source_generation() + 1
        );
        self.readiness = Some(readiness);
        self.scope = Some(scope);
    }
    fn speak(&mut self, payload_type: u8) -> connect_client::Result<()> {
        self.sequence = self.sequence.wrapping_add(1);
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: self.handle,
            seq: self.sequence,
            rtp: RtpMediaPayload {
                payload: marked_frame().into(),
                payload_type,
                sequence_number: self.sequence as u16,
                timestamp: (self.clock.elapsed().as_micros() * 8 / 1000) as u32,
                ssrc: 0x6e65_7701,
            },
        })
        .unwrap();
        self.client.send_native_media_datagram(&packet)
    }
    /// Decode real G.711 µ-law from the private preparation stream until at
    /// least 60 ms of PCM has come out, then freeze decoded readiness.
    pub async fn decode_private_audio(&mut self) -> NativeReplacementReady {
        let readiness = self.readiness.clone().expect("media phase begun");
        let audio_handle = readiness.audio().stream_local_id;
        let payload_type = readiness.audio().payload_type;
        let mut decoder = audio::Successor::default();
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        let until = Instant::now() + Duration::from_secs(8);
        let samples = loop {
            assert!(
                Instant::now() < until,
                "private preparation audio never decoded"
            );
            tokio::select! {
                _ = tick.tick() => { self.speak(payload_type).unwrap(); }
                received = self.client.receive_native_media_datagram() => {
                    let bytes = received.unwrap();
                    if let Some(samples) = decoder.receive(&bytes, audio_handle, payload_type) {
                        break samples;
                    }
                }
            }
        };
        let ready = readiness.with_decoded(samples, None).unwrap();
        self.ready = Some(ready.clone());
        ready
    }
    /// Submit decoded readiness. This is not completion.
    pub async fn confirm_ready(&mut self) -> connect_client::Result<OperationUpdated> {
        let ready = self.ready.clone().expect("decoded readiness frozen");
        self.client.confirm_native_replacement_ready(&ready).await
    }
    pub fn connection_id(&self) -> String {
        self.scope
            .as_ref()
            .and_then(|s| s.connection_id.clone())
            .expect("media phase begun")
    }
    pub fn party(self) -> Party {
        let connection = self.connection_id();
        let mut party = Party::new(self.client, &connection, self.handle, 0x6e65_7702);
        party.sequence = self.sequence;
        party
    }
}

/// ITU-T G.711 µ-law expansion.
pub fn mu_law(byte: u8) -> i16 {
    let u = !byte;
    let sign = u & 0x80;
    let exponent = (u >> 4) & 0x07;
    let mantissa = u & 0x0f;
    let magnitude = ((i32::from(mantissa) << 3) + 0x84) << exponent;
    let value = magnitude - 0x84;
    (if sign != 0 { -value } else { value }) as i16
}

/// Continuous two-way audio between the remote party and one listener while
/// signalling runs. Measures the largest gap between audible frames at the
/// listener. Stop it with the returned flag.
pub struct MediaWatch {
    pub heard: usize,
    pub sent: usize,
    pub max_gap: Duration,
    /// Largest gap between our own sends; if this matches max_gap the stall
    /// was in the test process, not the server.
    pub max_send_gap: Duration,
    pub first: Option<Instant>,
    pub last: Option<Instant>,
}
#[path = "replace_audio_probe/live.rs"]
pub mod audio;
#[path = "replace_timing.rs"]
mod replace_timing;

pub const AUDIO_FRAME_PERIOD: Duration = Duration::from_millis(20);

async fn watch_audio(
    speaker: &mut Party,
    listener: &mut Party,
    stop: Arc<AtomicBool>,
    window: Option<(Instant, &std::sync::OnceLock<Instant>)>,
) -> MediaWatch {
    let mut exchange = replace_timing::Audio::default();
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut watch = MediaWatch {
        heard: 0,
        sent: 0,
        max_gap: Duration::ZERO,
        max_send_gap: Duration::ZERO,
        first: None,
        last: None,
    };
    let mut last_send: Option<Instant> = None;
    while !stop.load(Ordering::Acquire) {
        tokio::select! {
            _ = tick.tick() => {
                let now = Instant::now();
                if let Some(last) = last_send {
                    watch.max_send_gap = watch.max_send_gap.max(now - last);
                }
                last_send = Some(now);
                if speaker.speak().is_ok() {
                    watch.sent += 1;
                    if window.is_some_and(|(_, end)| end.get().is_none()) {
                        exchange.sent += 1;
                    }
                }
            }
            received = listener.client.receive_native_media_datagram() => {
                let Ok(bytes) = received else { break };
                if let Some((_, payload, rtp)) = pcmu_payload(&bytes) {
                    if audible(&payload) {
                        let now = Instant::now();
                        if let Some(last) = watch.last {
                            watch.max_gap = watch.max_gap.max(now - last);
                        }
                        watch.first.get_or_insert(now);
                        watch.last = Some(now);
                        watch.heard += 1;
                        if window.is_some_and(|(_, end)| end.get().is_none()) {
                            exchange.observe(now, rtp, &payload);
                        }
                    }
                }
            }
        }
    }
    if let Some((start, completed)) = window {
        if let Some(end) = completed.get() {
            exchange.report(start, *end);
        }
    }
    watch
}

/// Run `work` while the remote party keeps talking to `listener`. Returns the
/// work's output and what the listener heard meanwhile.
pub async fn while_talking<T>(
    speaker: &mut Party,
    listener: &mut Party,
    work: impl std::future::Future<Output = T>,
) -> (T, MediaWatch) {
    while_talking_with_tail(speaker, listener, Duration::from_millis(200), work).await
}

/// Keep observing for a fixed time after signalling, regardless of how many
/// frames arrive. A silent route cannot extend its own observation window.
pub async fn while_talking_with_tail<T>(
    speaker: &mut Party,
    listener: &mut Party,
    tail_duration: Duration,
    work: impl std::future::Future<Output = T>,
) -> (T, MediaWatch) {
    let stop = Arc::new(AtomicBool::new(false));
    let completed = std::sync::OnceLock::new();
    let watching = watch_audio(
        speaker,
        listener,
        stop.clone(),
        Some((Instant::now(), &completed)),
    );
    tokio::pin!(watching);
    tokio::pin!(work);
    let mut output = None;
    let tail = tokio::time::sleep(Duration::from_secs(3600));
    tokio::pin!(tail);
    let watch = loop {
        tokio::select! {
            done = &mut work, if output.is_none() => {
                completed.set(Instant::now()).unwrap();
                output = Some(done);
                // Keep listening a little after the work to catch a late gap,
                // without ever pausing the watcher.
                tail.as_mut().reset(Instant::now() + tail_duration);
            }
            _ = &mut tail, if output.is_some() => {
                stop.store(true, Ordering::Release);
                tail.as_mut().reset(Instant::now() + Duration::from_secs(3600));
            }
            watch = &mut watching => break watch,
        }
    };
    eprintln!(
        "replace media watch: sent={} heard={} max_gap={:?} max_send_gap={:?}",
        watch.sent, watch.heard, watch.max_gap, watch.max_send_gap
    );
    (output.expect("work finished"), watch)
}

/// Send from `speaker` for about 1.2 s and report whether `listener` heard it.
pub async fn hears(speaker: &mut Party, listener: &mut Party) -> bool {
    let stop = Arc::new(AtomicBool::new(false));
    let flag = stop.clone();
    let stopper = async move {
        tokio::time::sleep(Duration::from_millis(1200)).await;
        flag.store(true, Ordering::Release);
    };
    let (watch, _) = tokio::join!(watch_audio(speaker, listener, stop, None), stopper);
    watch.heard >= 5
}

/// [`hears`] for a listener who has changed to PCMA on the stream `handle`.
pub async fn hears_pcma(speaker: &mut Party, listener: &mut Party, handle: u16) -> bool {
    let mut heard = 0;
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    let until = tokio::time::sleep(Duration::from_millis(1200));
    tokio::pin!(until);
    loop {
        tokio::select! {
            _ = &mut until => return heard >= 5,
            _ = tick.tick() => { let _ = speaker.speak(); }
            bytes = listener.client.receive_native_media_datagram() => {
                let Ok(ObservedNativeMediaDatagram::Rtp(packet)) =
                    observe_native_media_datagram(&bytes.unwrap())
                else {
                    continue;
                };
                let stream = packet.stream_local_id;
                let rtp = packet.rtp.into_packet();
                // A-law silence is 0xd5 or 0x55.
                let loud = rtp.payload.iter().any(|v| *v != 0xd5 && *v != 0x55);
                heard += usize::from(stream == handle && rtp.header.payload_type == 8 && loud);
            }
        }
    }
}

/// Drain queued media on a listener so a later probe only sees fresh packets.
pub async fn drain(party: &mut Party) {
    for _ in 0..4096 {
        match tokio::time::timeout(
            Duration::from_millis(5),
            party.client.receive_native_media_datagram(),
        )
        .await
        {
            Ok(Ok(_)) => {}
            _ => return,
        }
    }
}

/// Maximum silence the retained call may suffer while a replace is prepared.
/// Packets come every 20 ms; anything above this is an audible dropout.
/// Measured on f3caf222 (x86_64 Linux sandbox): worst gap ~41 ms.
pub const MAX_PRE_CUT_GAP: Duration = Duration::from_millis(100);
