//! Shared live scene for the handoff behaviour tests (B4: prepare, commit, return).
//!
//! The scene drives a real canonical server through public client interfaces:
//! signed native peers carry actual PCMU audio, and the typed Rust SDK submits
//! `session.consult`, `session.handoff` and `session.consult.return`. Nothing
//! here opens the database, names a table, installs a trigger or reads a row.
//! Observations come from audio delivery, typed operation results and public
//! snapshots only, so the tests stay valid when live state moves into the
//! in-memory Session runtime.
//!
//! Server-side setup uses the server's provisioning surface (identities,
//! credentials, endpoints, signing keys, credential revocation). One call is
//! not a public interface: a native human consultation leg can only be
//! registered by a trusted coordinator today. It is isolated in
//! [`Scene::register_consultation_leg`] and reported as a gap.

#[allow(unused_imports)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::{
        payloads::StreamSubscription, CanonicalClient, CanonicalClientConfig, CommandScope,
        PreparedHandoffNativeAudio, PrivateNativeAudio, PublicNativeAudio,
    },
    sdk::{self, Client, MutationOptions, RequestOptions},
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
use futures_util::future::select_all;
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use tokio::time::Instant;

#[path = "../support/canonical_listener_fixture.rs"]
mod listener;
use listener::signing;
use listener::Fixture;

pub(crate) const TENANT: &str = "tnt_default";
pub(crate) const SESSION: &str = "handoff-session";
pub(crate) const REMOTE_CONNECTION: &str = "handoff-remote-voice";
pub(crate) const OWNER_CONNECTION: &str = "handoff-owner-voice";
pub(crate) const CANDIDATE_CONNECTION: &str = "handoff-candidate-voice";
pub(crate) const CONSULT_CONNECTION: &str = "handoff-consult-voice";

pub(crate) fn options() -> RequestOptions {
    RequestOptions::new(Duration::from_secs(30)).unwrap()
}
pub(crate) fn mutation(id: &str) -> MutationOptions {
    MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}
fn audio_capabilities() -> Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],
        "max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}
fn session_capabilities() -> Value {
    json!({"audio":["g.711-mu"]})
}
pub(crate) fn audio_offer(stream: &str) -> Value {
    json!({"substrate":"quic","capabilities":audio_capabilities(),
        "streams_offered":[{"id":stream,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]})
}
pub(crate) fn handoff_preparation_offer(stream: &str) -> Value {
    let mut offer = audio_offer(stream);
    offer["handoff_preparation"] = json!({"profile":"connect-handoff-preparation-v1"});
    offer
}
pub(crate) fn private_consultation_offer(stream: &str, record: &str) -> Value {
    let mut offer = audio_offer(stream);
    offer["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":record});
    offer
}
fn payload(kind: &str, value: Value) -> connect_client::canonical::Payload {
    serde_json::from_value(json!({"type":kind,"payload":value})).unwrap()
}
pub(crate) fn scope(connection: &str, operation: &str, cid: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(0),
    }
}

/// Operations a controller credential may carry.
pub(crate) const CONTROL: &[&str] = &[
    "session.consult",
    "session.handoff",
    "session.consult.return",
    "operation.cancel",
];
pub(crate) fn grant(operations: &[&str]) -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    scope
        .operations
        .extend(operations.iter().map(|v| (*v).to_owned()));
    scope
}

/// A signed device for one identity, with its credential.
#[derive(Clone)]
pub(crate) struct Party {
    pub config: CanonicalClientConfig,
    pub credential_id: String,
    pub endpoint_id: Option<String>,
}

/// One owned physical audio peer.
pub(crate) enum Leg {
    Public(PublicNativeAudio),
    Prepared(PreparedHandoffNativeAudio),
    Private(PrivateNativeAudio),
}
impl Leg {
    pub(crate) fn connection_id(&self) -> String {
        match self {
            Leg::Public(l) => l.connection_id().into(),
            Leg::Prepared(l) => l.connection_id().into(),
            Leg::Private(l) => l.connection_id().into(),
        }
    }
    fn send(&mut self, bytes: &[u8]) -> connect_client::Result<()> {
        match self {
            Leg::Public(l) => l.send_pcmu(bytes),
            Leg::Prepared(l) => l.send_pcmu(bytes),
            Leg::Private(l) => l.send_pcmu(bytes),
        }
    }
    async fn receive(&mut self) -> connect_client::Result<Vec<u8>> {
        match self {
            Leg::Public(l) => l.receive_pcmu().await,
            Leg::Prepared(l) => l.receive_pcmu().await,
            Leg::Private(l) => l.receive_pcmu().await,
        }
    }
    pub(crate) fn close(&self) {
        match self {
            Leg::Public(l) => l.close(),
            Leg::Prepared(l) => l.close(),
            Leg::Private(l) => l.close(),
        }
    }
}

/// Distinct non-silent PCMU frames per source; silence is 0xff/0x7f.
fn marked(source: usize) -> Vec<u8> {
    let a = [0x80u8, 0x10, 0x20, 0x30][source % 4];
    (0..160)
        .map(|n| if n % 16 < 8 { a } else { 0x00 })
        .collect()
}
fn loud(bytes: &[u8]) -> bool {
    bytes.iter().any(|b| !matches!(*b, 0xff | 0x7f))
}

/// Delivery counts of one marked source at every peer.
#[derive(Debug, Clone)]
pub(crate) struct Delivery {
    pub label: String,
    pub counts: Vec<usize>,
    pub sent: usize,
    /// Largest gap between consecutive marked frames at any watched peer.
    pub max_gap_ms: Option<u128>,
    /// Peers whose physical peer ended during the probe.
    pub closed: Vec<usize>,
}

/// Drain queued audio for `quiet` so a later probe is attributed correctly.
async fn drain(legs: &mut [&mut Leg], quiet: Duration) {
    let until = Instant::now() + quiet;
    let mut alive = vec![true; legs.len()];
    while Instant::now() < until && alive.iter().any(|a| *a) {
        let futures = legs
            .iter_mut()
            .enumerate()
            .filter(|(i, _)| alive[*i])
            .map(|(i, leg)| Box::pin(async move { (i, leg.receive().await) }))
            .collect::<Vec<_>>();
        tokio::select! {
            _ = tokio::time::sleep_until(until) => break,
            ((i, result), _, _) = select_all(futures) => if result.is_err() { alive[i] = false },
        }
    }
}

/// Send marked audio from `source` for `duration` while running `work`, and
/// record delivery at every peer. Sending continues until `work` finishes and
/// for `duration` after it started, whichever is later, plus a short tail.
pub(crate) async fn flow_during<F: std::future::Future>(
    legs: &mut [&mut Leg],
    source: usize,
    watch: &[usize],
    duration: Duration,
    label: &str,
    work: F,
) -> (F::Output, Delivery) {
    drain(legs, Duration::from_millis(300)).await;
    let frame = marked(source);
    let started = Instant::now();
    let min_send_until = started + duration;
    let mut work = std::pin::pin!(work);
    let mut output = None;
    let mut work_done_at = None::<Instant>;
    let mut counts = vec![0usize; legs.len()];
    let mut alive = vec![true; legs.len()];
    let mut sent = 0usize;
    let mut last_watched = None::<Instant>;
    let mut max_gap = None::<u128>;
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let send_until = match work_done_at {
            Some(done) => min_send_until.max(done + Duration::from_millis(300)),
            None => Instant::now() + Duration::from_secs(3600),
        };
        let tail_until = send_until + Duration::from_millis(500);
        if work_done_at.is_some() && Instant::now() >= tail_until {
            break;
        }
        enum Event<O> {
            Tick,
            Done(O),
            Packet(usize, connect_client::Result<Vec<u8>>),
            Idle,
        }
        let event = {
            let futures = legs
                .iter_mut()
                .enumerate()
                .filter(|(i, _)| alive[*i])
                .map(|(i, leg)| Box::pin(async move { (i, leg.receive().await) }))
                .collect::<Vec<_>>();
            let any = !futures.is_empty();
            let receive = async move {
                if any {
                    select_all(futures).await.0
                } else {
                    std::future::pending().await
                }
            };
            tokio::select! { biased;
                out = &mut work, if output.is_none() && work_done_at.is_none() => Event::Done(out),
                _ = tick.tick() => Event::Tick,
                (i, result) = receive => Event::Packet(i, result),
                _ = tokio::time::sleep_until(tail_until) => Event::Idle,
            }
        };
        match event {
            Event::Done(out) => {
                output = Some(out);
                work_done_at = Some(Instant::now());
            }
            Event::Tick => {
                if Instant::now() < send_until && alive[source] {
                    if legs[source].send(&frame).is_err() {
                        alive[source] = false;
                    } else {
                        sent += 1;
                    }
                }
            }
            Event::Packet(i, Ok(bytes)) if loud(&bytes) => {
                counts[i] += 1;
                if watch.contains(&i) {
                    let now = Instant::now();
                    if let Some(last) = last_watched {
                        let gap = now.duration_since(last).as_millis();
                        max_gap = Some(max_gap.map_or(gap, |m| m.max(gap)));
                    }
                    last_watched = Some(now);
                }
            }
            Event::Packet(i, Err(_)) => alive[i] = false,
            Event::Packet(..) | Event::Idle => {}
        }
    }
    let closed = alive
        .iter()
        .enumerate()
        .filter(|(_, a)| !**a)
        .map(|(i, _)| i)
        .collect();
    let delivery = Delivery {
        label: label.into(),
        counts,
        sent,
        max_gap_ms: max_gap,
        closed,
    };
    eprintln!("handoff behaviour audio: {delivery:?}");
    (output.unwrap(), delivery)
}

/// One marked source for 1.5 s: `allowed` peers must hear it, nobody else may.
pub(crate) async fn probe(legs: &mut [&mut Leg], source: usize, allowed: &[usize], label: &str) {
    let ((), delivery) = flow_during(
        legs,
        source,
        &[],
        Duration::from_millis(1500),
        label,
        async {},
    )
    .await;
    assert_audience(&delivery, source, allowed);
}
pub(crate) fn assert_audience(delivery: &Delivery, source: usize, allowed: &[usize]) {
    for (peer, count) in delivery.counts.iter().enumerate() {
        if allowed.contains(&peer) {
            assert!(
                *count > 10,
                "{}: peer {peer} must hear source {source}: {delivery:?}",
                delivery.label
            );
        } else {
            assert_eq!(
                *count, 0,
                "{}: peer {peer} must not hear source {source}: {delivery:?}",
                delivery.label
            );
        }
    }
}

/// The live scene: a remote caller and an owner in one accepted voice
/// Session with real audio both ways, plus a third Participant (the handoff
/// target) who has accepted the Session but has no media yet.
pub(crate) struct Scene {
    f: Fixture,
    pub cid: String,
    pub owner_participant: String,
    pub remote_participant: String,
    pub target_participant: String,
    pub target_identity: String,
    pub owner_media: Party,
    pub remote_media: Party,
    pub target_media: Party,
    /// Owner controller with consult/handoff/return authority.
    pub controller: Party,
    next_index: usize,
}

impl Scene {
    /// Build the scene and return its two public legs: [remote, owner].
    pub(crate) async fn start() -> (Self, Vec<Leg>) {
        let (scene, legs) = Self::open(true).await;
        (scene, legs.unwrap())
    }
    /// The Conversation with the remote invited to the voice Session and
    /// nothing else: no acceptance, no target, no media.
    pub(crate) async fn invited() -> Self {
        Self::open(false).await.0
    }
    async fn open(accept: bool) -> (Self, Option<Vec<Leg>>) {
        let f = Fixture::with_native_handoff_profile(false).await;
        let owner_identity = f.client.identity_id.clone();
        let remote_identity = f.peer.identity_id.clone();
        let mut scene = Self {
            owner_media: Party {
                config: f.client.clone(),
                credential_id: String::new(),
                endpoint_id: None,
            },
            remote_media: Party {
                config: f.client.clone(),
                credential_id: String::new(),
                endpoint_id: None,
            },
            target_media: Party {
                config: f.client.clone(),
                credential_id: String::new(),
                endpoint_id: None,
            },
            controller: Party {
                config: f.client.clone(),
                credential_id: String::new(),
                endpoint_id: None,
            },
            f,
            cid: String::new(),
            owner_participant: String::new(),
            remote_participant: String::new(),
            target_participant: String::new(),
            target_identity: String::new(),
            next_index: 400,
        };
        scene.owner_media = scene.party(&owner_identity, grant(&[]), true);
        scene.remote_media = scene.party(&remote_identity, grant(&[]), true);
        scene.controller = scene.party(&owner_identity, grant(CONTROL), false);

        // Owner opens the Conversation and the voice Session; remote accepts.
        let mut owner = CanonicalClient::open(scene.owner_media.config.clone())
            .await
            .unwrap();
        let mut input =
            connect_client::conversations::CreateRequest::persistent(vec![remote_identity.clone()]);
        input.tenant_id = Some(TENANT.into());
        let room = owner
            .create_conversation("handoff-room", input)
            .await
            .unwrap();
        scene.cid = room.id.clone();
        let pid = |identity: &str| {
            room.participants
                .iter()
                .find(|p| p.identity_id == identity)
                .unwrap()
                .participant_id
                .clone()
        };
        scene.owner_participant = pid(&owner_identity);
        scene.remote_participant = pid(&remote_identity);
        let invited = owner
            .session_command(Request {
                operation_id: "handoff-invite-remote".into(),
                conversation_id: scene.cid.clone(),
                session_id: SESSION.into(),
                by_participant: None,
                expected_revision: None,
                action: Action::Invite {
                    participants: vec![scene.remote_participant.clone()],
                    medium: "voice".into(),
                    intent: "conference".into(),
                    capabilities: session_capabilities(),
                },
            })
            .await
            .unwrap();
        if !accept {
            let _ = owner.shutdown().await;
            return (scene, None);
        }
        let mut remote = CanonicalClient::open(scene.remote_media.config.clone())
            .await
            .unwrap();
        remote
            .session_command(Request {
                operation_id: "handoff-accept-remote".into(),
                conversation_id: scene.cid.clone(),
                session_id: SESSION.into(),
                by_participant: None,
                expected_revision: Some(topology(&invited)),
                action: Action::Accept {
                    capabilities: session_capabilities(),
                },
            })
            .await
            .unwrap();

        // The handoff target: a new identity, Participant and Session member.
        let admin = scene.admin();
        let ProvisioningOutcome::Identity { identity_id, .. } = scene
            .f
            .server
            .store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Identity {
                    operation_id: "handoff-target-identity".into(),
                    alias: "handoff-target".into(),
                    kind: IdentityKind::Human,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!("identity provisioning")
        };
        scene.target_identity = identity_id.clone();
        let added = owner
            .participant_change(
                &scene.cid,
                "handoff-add-target",
                Some(room.revision),
                payload(
                    "conversation.participant.add",
                    json!({"identity_id":identity_id,"kind":"human","role":"consultant"}),
                ),
            )
            .await
            .unwrap();
        let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
        else {
            panic!("participant add")
        };
        scene.target_participant = participant.participant_id;
        scene.target_media = scene.party(&identity_id, grant(&["session.handoff"]), true);
        let revision = scene.topology().await;
        let invited = owner
            .session_command(Request {
                operation_id: "handoff-invite-target".into(),
                conversation_id: scene.cid.clone(),
                session_id: SESSION.into(),
                by_participant: None,
                expected_revision: Some(revision),
                action: Action::Invite {
                    participants: vec![scene.target_participant.clone()],
                    medium: "voice".into(),
                    intent: "conference".into(),
                    capabilities: session_capabilities(),
                },
            })
            .await
            .unwrap();
        let mut target = CanonicalClient::open(scene.target_media.config.clone())
            .await
            .unwrap();
        target
            .session_command(Request {
                operation_id: "handoff-accept-target".into(),
                conversation_id: scene.cid.clone(),
                session_id: SESSION.into(),
                by_participant: None,
                expected_revision: Some(topology(&invited)),
                action: Action::Accept {
                    capabilities: session_capabilities(),
                },
            })
            .await
            .unwrap();
        let _ = target.shutdown().await;

        let legs = scene
            .join_pair(remote, REMOTE_CONNECTION, owner, OWNER_CONNECTION)
            .await;
        (scene, Some(legs))
    }

    /// Offer public audio on two fresh signed peers, select each other's
    /// stream, and prove two-way audio. Returns the legs in argument order.
    pub(crate) async fn join_pair(
        &self,
        a: CanonicalClient,
        a_id: &str,
        b: CanonicalClient,
        b_id: &str,
    ) -> Vec<Leg> {
        let a_stream = format!("{a_id}-stream");
        let b_stream = format!("{b_id}-stream");
        let (a, b) = tokio::join!(
            a.prepare_public_native_audio(
                scope(a_id, &format!("{a_id}-offer"), &self.cid),
                audio_offer(&a_stream),
            ),
            b.prepare_public_native_audio(
                scope(b_id, &format!("{b_id}-offer"), &self.cid),
                audio_offer(&b_stream),
            ),
        );
        let (mut a, mut b) = (a.unwrap(), b.unwrap());
        let select = |stream: &str| {
            vec![StreamSubscription {
                strm_id: Some(serde_json::from_value(json!(stream)).unwrap()),
                from_participant: None,
                kinds: None,
            }]
        };
        let r = a.stream_revision();
        a.subscribe_audio(&format!("{a_id}-select"), r, select(&b_stream))
            .await
            .unwrap();
        let r = b.stream_revision();
        b.subscribe_audio(&format!("{b_id}-select"), r, select(&a_stream))
            .await
            .unwrap();
        let mut legs = vec![Leg::Public(a), Leg::Public(b)];
        {
            let mut refs: Vec<&mut Leg> = legs.iter_mut().collect();
            probe(&mut refs, 0, &[1], &format!("join-{a_id}-to-{b_id}")).await;
            probe(&mut refs, 1, &[0], &format!("join-{b_id}-to-{a_id}")).await;
        }
        legs
    }

    pub(crate) fn owner_identity(&self) -> String {
        self.f.client.identity_id.clone()
    }
    pub(crate) fn address(&self) -> std::net::SocketAddr {
        self.f.server.address
    }
    /// An HTTP canonical client for `party`'s credential.
    pub(crate) async fn http(
        &self,
        party: &Party,
    ) -> connect_client::canonical::CanonicalHttpClient {
        connect_client::canonical::CanonicalHttpClient::open(
            connect_client::application::ApplicationClientConfig {
                endpoint: self.f.server.http_address.unwrap(),
                credential: party.config.credential.clone(),
                expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
                timeout_ms: 10_000,
            },
        )
        .await
        .unwrap()
    }
    /// Send `operation.cancel` for `target` and return the reply frames'
    /// payloads. The reply must only say the cancel was requested.
    pub(crate) async fn cancel_raw(
        &self,
        party: &Party,
        target: &str,
        connection: &str,
        cancel_operation: &str,
    ) -> connect_client::Result<Vec<Value>> {
        let mut http = self.http(party).await;
        let batch = http
            .request_value(
                "operation.cancel",
                json!({"operation_id":target,"reason":"behaviour test cancel"}),
                CommandScope {
                    conversation_id: Some(self.cid.clone()),
                    session_id: Some(SESSION.into()),
                    connection_id: Some(connection.into()),
                    operation_id: Some(cancel_operation.into()),
                    expected_revision: None,
                },
            )
            .await?;
        let frames = batch
            .frames
            .iter()
            .map(|f| f.original()["payload"].clone())
            .collect();
        let _ = batch.ack();
        Ok(frames)
    }

    pub(crate) async fn shutdown(self) {
        self.f.server.shutdown().await.unwrap();
    }

    pub(crate) fn admin(&self) -> String {
        self.f
            .server
            .store
            .authenticate(&self.f.admin)
            .unwrap()
            .credential_id
    }

    /// A new signed device for `identity` with a fresh credential.
    pub(crate) fn party(&mut self, identity: &str, scope: Scope, endpoint: bool) -> Party {
        let index = self.next_index;
        self.next_index += 1;
        let expires_at = chrono::Utc::now().timestamp() + 900;
        let admin = self.admin();
        let store = &self.f.server.store;
        let credential = store.issue(identity, scope, expires_at).unwrap();
        let mut config = self.f.client.clone();
        config.endpoint = self.f.server.address;
        config.identity_id = identity.into();
        config.credential = credential.token;
        config.device_id = format!("handoff-device-{index}");
        config.signing_key_id = format!("handoff-key-{index}");
        config.signing_private_key = self.f.temp.path().join(format!("handoff-{index}.der"));
        let public = signing(&config.signing_private_key, &config.signing_algorithm);
        let endpoint_id = Some({
            let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
                .execute_provisioning(
                    &admin,
                    ProvisioningCommand::Endpoint {
                        operation_id: format!("handoff-endpoint-{index}"),
                        identity_id: identity.into(),
                        device: DeviceSpec {
                            id: config.device_id.clone(),
                            kind: config.device_kind.clone(),
                            platform: config.device_platform.clone(),
                        },
                        transport: EndpointTransport::Quic,
                        address: format!(
                            "quic://localhost:{}/handoff-{index}",
                            self.f.server.address.port()
                        ),
                        capabilities: vec![if endpoint { "audio" } else { "data" }.into()],
                        secret_ref: None,
                    },
                )
                .unwrap()
            else {
                panic!("endpoint provisioning")
            };
            store
                .execute_provisioning(
                    &admin,
                    ProvisioningCommand::VerifyEndpoint {
                        operation_id: format!("handoff-verify-{index}"),
                        endpoint_id: endpoint_id.clone(),
                        expected_revision: 0,
                        evidence_ref: "handoff-behaviour-test".into(),
                    },
                )
                .unwrap();
            endpoint_id
        });
        store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::SigningKey {
                    operation_id: format!("handoff-key-enroll-{index}"),
                    identity_id: identity.into(),
                    credential_id: credential.id.clone(),
                    device_id: config.device_id.clone(),
                    key_id: config.signing_key_id.clone(),
                    algorithm: if config.signing_algorithm == "ES256" {
                        SigningAlgorithm::ES256
                    } else {
                        SigningAlgorithm::EdDSA
                    },
                    public_key: URL_SAFE_NO_PAD.encode(public),
                    not_before: chrono::Utc::now().timestamp() - 1,
                    expires_at,
                    expected_revision: None,
                },
            )
            .unwrap();
        Party {
            config,
            credential_id: credential.id,
            endpoint_id,
        }
    }

    /// Revoke a credential through provisioning. Terminal; no revision needed.
    pub(crate) fn revoke(&self, party: &Party, operation: &str) {
        self.f
            .server
            .store
            .execute_provisioning(
                &self.admin(),
                ProvisioningCommand::RevokeCredential {
                    operation_id: operation.into(),
                    credential_id: party.credential_id.clone(),
                },
            )
            .unwrap();
    }

    pub(crate) async fn client(&self, party: &Party) -> Client {
        let mut config = party.config.clone();
        config.endpoint = self.f.server.address;
        Client::connect(config, TENANT.parse().unwrap())
            .await
            .unwrap()
    }
    pub(crate) async fn canonical(&self, party: &Party) -> CanonicalClient {
        let mut config = party.config.clone();
        config.endpoint = self.f.server.address;
        CanonicalClient::open(config).await.unwrap()
    }
    pub(crate) fn session(&self, client: &Client) -> sdk::Session {
        client
            .conversation_by_id(self.cid.parse().unwrap())
            .session_by_id(SESSION.parse().unwrap())
    }

    /// Current Session topology revision, read through the public SDK.
    pub(crate) async fn topology(&self) -> u64 {
        let client = self.client(&self.controller).await;
        let snapshot = self.session(&client).refresh(options()).await.unwrap();
        let _ = client.close(options()).await;
        snapshot.topology_revision.get()
    }
    pub(crate) async fn session_state(&self) -> String {
        let client = self.client(&self.controller).await;
        let snapshot = self.session(&client).refresh(options()).await.unwrap();
        let _ = client.close(options()).await;
        snapshot.state
    }

    /// Connection items in the public Conversation snapshot, by connection ID.
    pub(crate) async fn connection_state(&self, connection: &str) -> Option<String> {
        let mut client = self.canonical(&self.controller).await;
        let snapshot = client
            .conversation_snapshot(&self.cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap();
        let _ = client.shutdown().await;
        let snapshot = serde_json::to_value(snapshot).unwrap();
        snapshot["items"].as_array().and_then(|items| {
            items
                .iter()
                .find(|item| {
                    item["kind"] == "connection" && item["data"]["connection_id"] == connection
                })
                .and_then(|item| item["data"]["state"].as_str().map(str::to_owned))
        })
    }

    /// Target-owned handoff preparation on a fresh signed peer.
    pub(crate) async fn prepare_target(
        &self,
        party: &Party,
        connection: &str,
        operation: &str,
    ) -> connect_client::Result<PreparedHandoffNativeAudio> {
        let client = self.canonical(party).await;
        tokio::time::timeout(
            Duration::from_secs(20),
            client.prepare_handoff_native_audio(
                scope(connection, operation, &self.cid),
                handoff_preparation_offer(&format!("{connection}-stream")),
            ),
        )
        .await
        .expect("handoff preparation must settle within 20 s")
    }

    /// The commit command for a prepared target.
    pub(crate) async fn handoff_input(
        &self,
        outgoing: sdk::Outgoing,
        candidate: Option<&str>,
        via: &str,
        retain: &str,
    ) -> sdk::HandoffInput {
        sdk::HandoffInput {
            via: via.parse().unwrap(),
            from_participant: self.owner_participant.parse().unwrap(),
            to: self.target_participant.parse().unwrap(),
            retain: retain.parse().unwrap(),
            outgoing,
            role: sdk::HandoffRole::Session,
            expected_topology_revision: sdk::TopologyRevision::try_from(self.topology().await)
                .unwrap(),
            candidate: candidate.map(|c| c.parse().unwrap()),
            consultation: None,
        }
    }
    pub(crate) fn commit_options(operation: &str, policy: &str) -> MutationOptions {
        let mut options = mutation(operation);
        options.extensions = Some(std::collections::BTreeMap::from([(
            "policy_ref".into(),
            json!(policy),
        )]));
        options
    }

    pub(crate) fn consult_input(
        &self,
        revision: u64,
        via: &str,
        retain: &str,
    ) -> sdk::ConsultInput {
        sdk::ConsultInput {
            via: via.parse().unwrap(),
            retain: retain.parse().unwrap(),
            with_participants: sdk::NonEmpty {
                first: self.owner_participant.parse().unwrap(),
                rest: vec![self.target_participant.parse().unwrap()],
            },
            hold: sdk::Hold::Silence,
            expected_topology_revision: sdk::TopologyRevision::try_from(revision).unwrap(),
        }
    }

    /// NOT A PUBLIC INTERFACE. A native human consultation leg is registered
    /// by a trusted coordinator; no client or server endpoint offers it today.
    /// This mirrors exactly the consultation command the SDK submitted.
    pub(crate) fn register_consultation_leg(
        &self,
        consult_operation: &str,
        revision: u64,
        via: &str,
        retain: &str,
        leg: &str,
    ) -> String {
        use connect_protocol::transitions::{HoldTreatment, TransitionCommand, TransitionIntent};
        let command = TransitionCommand {
            operation_id: consult_operation.into(),
            conversation_id: self.cid.clone(),
            session_id: SESSION.into(),
            connection_id: Some(via.into()),
            expected_revision: revision,
            intent: TransitionIntent::Consult {
                retained_connid: retain.into(),
                private_participants: vec![
                    self.owner_participant.clone(),
                    self.target_participant.clone(),
                ],
                hold_treatment: HoldTreatment::Silence,
            },
            payload_extensions: Default::default(),
        };
        let origin = self
            .f
            .server
            .store
            .native_consultation_origin(&self.controller.credential_id, command)
            .unwrap();
        let record = origin.record_id().to_owned();
        let offer = private_consultation_offer(&format!("{leg}-stream"), &record);
        self.f
            .server
            .store
            .register_native_consultation_leg(
                &origin,
                connect_protocol::connection_control::OfferIntent {
                    operation_id: format!("{leg}-offer"),
                    conversation_id: self.cid.clone(),
                    session_id: SESSION.into(),
                    connection_id: leg.into(),
                    by_participant: None,
                    expected_revision: Some(0),
                    offer,
                },
                self.target_media.endpoint_id.as_deref().unwrap(),
            )
            .unwrap();
        record
    }
    pub(crate) async fn join_consultation_leg(
        &self,
        leg: &str,
        record: &str,
    ) -> connect_client::Result<PrivateNativeAudio> {
        let client = self.canonical(&self.target_media).await;
        tokio::time::timeout(
            Duration::from_secs(20),
            client.prepare_private_native_audio(
                scope(leg, &format!("{leg}-offer"), &self.cid),
                record,
                private_consultation_offer(&format!("{leg}-stream"), record),
            ),
        )
        .await
        .expect("private consultation leg must settle within 20 s")
    }

    /// Stop and start the same server with the same durable state. Every live
    /// peer loses its transport; later clients are pointed at the new listener.
    pub(crate) async fn restart(mut self) -> Self {
        let Fixture {
            temp,
            config,
            server,
            client,
            peer,
            admin,
            key_revision,
        } = self.f;
        server.shutdown().await.unwrap();
        let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
        self.f = Fixture {
            temp,
            config,
            server,
            client,
            peer,
            admin,
            key_revision,
        };
        self
    }
}

fn topology(outcome: &connect_protocol::Outcome) -> u64 {
    match outcome {
        connect_protocol::Outcome::SessionControl(o) => o.session.topology_revision,
        other => panic!("unexpected session outcome: {other:?}"),
    }
}
