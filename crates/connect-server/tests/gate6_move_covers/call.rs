//! Helpers copied from the WebRTC tests of gate6_canonical_webtransport at b7a35efb: support/canonical_websocket_control.rs,
//! canonical_websocket_control/webrtc.rs, webrtc/subscriptions.rs, webrtc/av.rs, webrtc/replacement_av.rs,
//! webrtc/replacement_av/others.rs, and `operation_reaches` of support/canonical_webtransport_media/identities.rs.
//! They are private there, and those files must not change for this release. Nothing was changed in them except
//! that they stand in one module (so the call to `config` names its module in another way, and the picture has another relative path),
//! that `Room::open` is in two steps, so that a test can begin before anybody chose whom to receive,
//! that a test can give everybody but the first person more rights (`device_with`, `joined_with`, `choose`),
//! and that the tests and the functions nobody uses here were left out. Every check is the original one.
//!
//! A call of four people: each hears and sees the one before them. The first one moves to another device.
use super::*;
use connect_client::canonical::CanonicalHttpClient;
use connect_client::{
    canonical::CanonicalClient,
    session_control::{Action, Request},
};
use connect_protocol::transitions::{OperationAction, OperationState};
use connect_protocol::{
    replacement_video::{ReplacementVideo, ReplacementVideoStream},
    transitions::{EffectState, TransitionCommand, TransitionIntent},
};
use connect_server::canonical_webrtc::SignalingHost;
use connect_service::canonical_webrtc::Host;
use futures_util::{SinkExt, StreamExt};
use rvoip_core::capability::CodecInfo;
use rvoip_core::participant::ParticipantRole;
use rvoip_core::stream::MediaFrame;
use rvoip_core::{adapter::ConnectionAdapter, ids::StreamId, stream::MediaStream};
use rvoip_webrtc::media::{from_tracks, WebRtcMediaStream};
use rvoip_webrtc::{
    peer::{PeerRole, RvoipPeerConnection},
    WebRtcConfig,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::{collections::BTreeMap, sync::Mutex, time::Instant};
use tokio::sync::mpsc;
use tokio_tungstenite::{
    tungstenite::{client::IntoClientRequest, Message},
    WebSocketStream,
};
use tokio_util::sync::CancellationToken;
#[path = "opus.rs"]
mod opus;
#[path = "private_marker.rs"]
mod private_marker;
#[path = "release_retries.rs"]
#[allow(dead_code)]
mod release_retries;
use release_retries::Releases;
#[path = "busy.rs"]
mod busy;
#[path = "chosen_person_leaves.rs"]
mod chosen_person_leaves;
#[path = "target_lost.rs"]
mod target_lost;
#[path = "together.rs"]
mod together;

type Socket = WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;
async fn configured_end_scope(
    algorithm: &str,
    capacity: usize,
    expiry: Option<chrono::Duration>,
    end: bool,
) -> Fixture {
    let Fixture {
        temp,
        mut config,
        server,
        mut client,
        peer,
        admin,
        key_revision,
    } = fixture_with_end(algorithm, end).await;
    server.shutdown().await.unwrap();
    config.limits.connections = capacity;
    config.websocket = Some(
        connect_server::canonical_websocket::CanonicalWebSocketConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            mount_path: MOUNT.into(),
            allowed_origins: vec![ORIGIN.into()],
            advertised_url: None,
        },
    );
    if let Some(expiry) = expiry {
        let expiry = chrono::Utc::now() + expiry;
        config.signing_key_expires_at = expiry;
        client.server_key_expires_at = expiry;
    }
    let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
    client.endpoint = server.address;
    assert_eq!(
        server.websocket_url,
        Some(format!(
            "wss://{}{MOUNT}",
            server.websocket_address.unwrap()
        ))
    );
    Fixture {
        temp,
        config,
        server,
        client,
        peer,
        admin,
        key_revision,
    }
}
async fn socket_at(
    address: std::net::SocketAddr,
    trust: &Path,
    path: &str,
    origins: &[&str],
    trusted: bool,
) -> Result<Socket, String> {
    let mut roots = rustls::RootCertStore::empty();
    if trusted {
        roots
            .add(rustls::pki_types::CertificateDer::from(
                std::fs::read(trust).unwrap(),
            ))
            .unwrap();
    }
    let tls = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let work = async {
        let tcp = tokio::net::TcpStream::connect(address)
            .await
            .map_err(|_| "TCP refused".to_string())?;
        let tls = tokio_rustls::TlsConnector::from(Arc::new(tls))
            .connect(
                rustls::pki_types::ServerName::try_from("localhost").unwrap(),
                tcp,
            )
            .await
            .map_err(|_| "TLS refused".to_string())?;
        let mut request = format!("wss://{address}{path}")
            .into_client_request()
            .unwrap();
        for origin in origins {
            request
                .headers_mut()
                .append("origin", origin.parse().unwrap());
        }
        tokio_tungstenite::client_async(request, tls)
            .await
            .map(|(socket, _)| socket)
            .map_err(|_| "Upgrade refused".into())
    };
    tokio::time::timeout(Duration::from_secs(5), work)
        .await
        .map_err(|_| "TLS/upgrade deadline".to_string())?
}
struct Peer {
    /// Public Session notices pushed on this socket, in arrival order.
    notices: Vec<Value>,
    releases: Option<release_retries::Releases>,
    socket: Socket,
    signer: Sig9421Signer,
    verifier: Sig9421Verifier,
    context: SignatureVerificationContext,
}
impl Peer {
    async fn open(f: &Fixture) -> Self {
        Self::open_config(f, &f.client).await
    }
    async fn open_config(f: &Fixture, config: &CanonicalClientConfig) -> Self {
        Self::open_at(f.server.websocket_address.unwrap(), config).await
    }
    async fn open_at(address: std::net::SocketAddr, config: &CanonicalClientConfig) -> Self {
        let secret = std::fs::read(&config.signing_private_key).unwrap();
        let signer = if config.signing_algorithm == "ES256" {
            Sig9421Signer::es256(&config.signing_key_id, &secret)
        } else {
            Sig9421Signer::ed25519(&config.signing_key_id, &secret)
        }
        .unwrap();
        let context =
            SignatureVerificationContext::new("connect-server", config.server_key_id.clone())
                .unwrap();
        let mut resolver = StaticKeyResolver::new();
        resolver.insert_contextual(
            &context,
            &config.server_key_id,
            ResolvedVerificationKey {
                public_key: std::fs::read(&config.server_public_key).unwrap(),
                algorithm: config.server_algorithm.clone(),
                not_before: Some(config.server_key_not_before),
                expires_at: Some(config.server_key_expires_at),
                revoked: false,
            },
        );
        let mut peer = Self {
            notices: Vec::new(),
            releases: None,
            socket: socket_at(address, &config.trust_certificate, MOUNT, &[ORIGIN], true)
                .await
                .unwrap(),
            signer,
            verifier: Sig9421Verifier::new(Arc::new(resolver)),
            context,
        };
        let id=peer.send(envelope("auth.hello",json!({"device":{"id":config.device_id,"kind":config.device_kind,"platform":config.device_platform,"sdk_version":"independent-wss-fixture"},"auth_methods":["bearer"],"application_profiles":["connect/2"]})),false).await;
        let challenge = peer.read().await;
        assert_eq!(challenge.kind(), "auth.challenge");
        assert_eq!(challenge.original()["in_reply_to"], id);
        let mut response = envelope(
            "auth.response",
            json!({"method":"bearer","credential":config.credential}),
        );
        response["in_reply_to"] = json!(challenge.id());
        let id = peer.send(response, true).await;
        let accepted = peer.read().await;
        assert_eq!(accepted.kind(), "auth.session");
        assert_eq!(accepted.original()["in_reply_to"], id);
        assert_eq!(
            accepted.original()["payload"]["application_profile"],
            "connect/2"
        );
        assert_eq!(
            accepted.original()["payload"]["identity_id"],
            config.identity_id
        );
        peer
    }
    async fn send(&mut self, value: Value, signed: bool) -> String {
        let id = value["id"].as_str().unwrap().to_owned();
        let value = if signed {
            self.signer.sign(&value).unwrap()
        } else {
            value
        };
        tokio::time::timeout(
            Duration::from_secs(5),
            self.socket
                .send(Message::Text(serde_json::to_string(&value).unwrap().into())),
        )
        .await
        .unwrap()
        .unwrap();
        id
    }
    /// A Session starts by itself once every accepted participant's media
    /// flows, so its notices can arrive between any two command replies. So can
    /// the notice that another peer's operation on this connection changed.
    async fn read_verified(&mut self) -> Envelope {
        loop {
            let frame = self.read_frame().await;
            let notice = matches!(
                frame.kind(),
                "operation.updated"
                    | "session.started"
                    | "session.participant.joined"
                    | "session.participant.left"
            );
            if !notice || frame.original().get("in_reply_to").is_some() {
                return frame;
            }
            self.notices.push(frame.original().clone());
        }
    }
    async fn read_frame(&mut self) -> Envelope {
        let text = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match self.socket.next().await {
                    Some(Ok(Message::Text(text))) => return text,
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    other => panic!("unexpected WSS frame: {other:?}"),
                }
            }
        })
        .await
        .expect("WSS frame deadline");
        let frame = Envelope::parse(text.as_bytes()).unwrap();
        self.verifier
            .verify_with_context(frame.original(), &self.context)
            .await
            .unwrap();
        frame
    }
    async fn create(&mut self, f: &Fixture) -> String {
        let mut input = connect_client::conversations::CreateRequest::persistent(vec![f
            .peer
            .identity_id
            .clone()]);
        input.tenant_id = Some("tnt_default".into());
        let mut value = envelope("conversation.create", serde_json::to_value(input).unwrap());
        value["operation_id"] = json!("wss-original-create");
        let id = self.send(value, true).await;
        for _ in 0..128 {
            let frame = self.read().await;
            assert_eq!(frame.original()["in_reply_to"], id);
            assert_ne!(frame.kind(), "error", "{:?}", frame.original());
            if frame.kind() == "ack" {
                let conversation: connect_protocol::Conversation = serde_json::from_value(
                    frame.original()["payload"]["details"]["conversation"].clone(),
                )
                .unwrap();
                assert!(conversation
                    .receipt
                    .as_ref()
                    .unwrap()
                    .matches("wss-original-create", &conversation.id));
                return conversation.id;
            }
        }
        panic!("WSS reply batch exceeded bound")
    }
    async fn closed(&mut self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(frame) = self.socket.next().await {
                if frame.is_err() || matches!(frame, Ok(Message::Close(_))) {
                    return;
                }
            }
        })
        .await
        .expect("WSS physical retirement deadline");
    }
}

async fn provision_media_config(
    f: &Fixture,
    config: &CanonicalClientConfig,
    index: usize,
    kinds: &[&str],
) -> String {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Endpoint {
                operation_id: format!("wss-webrtc-endpoint-{index}"),
                identity_id: config.identity_id.clone(),
                device: DeviceSpec {
                    id: config.device_id.clone(),
                    kind: config.device_kind.clone(),
                    platform: config.device_platform.clone(),
                },
                transport: EndpointTransport::Webrtc,
                address: format!("https://localhost/webrtc/{index}"),
                capabilities: kinds.iter().map(|k| (*k).into()).collect(),
                secret_ref: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    f.server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("wss-webrtc-verify-{index}"),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "designated-loopback-wss".into(),
            },
        )
        .unwrap();
    endpoint_id
}
/// The Store answers "busy" while the Session publishes its next member list.
/// Reading again is what the answer asks for; every other refusal is final.
fn original_record(
    f: &Fixture,
    credential: &str,
    operation: &str,
) -> connect_protocol::transitions::OperationRecord {
    let owner = f.server.store.authenticate(credential).unwrap();
    let until = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let service = &f.server.service;
        let read = match service.session_operation_for_test(&owner.credential_id, operation) {
            Ok(Some(live)) => return live,
            Ok(None) => f.server.store.execute_operation_action(
                &owner.credential_id,
                OperationAction::Get {
                    operation_id: operation.into(),
                },
            ),
            Err(refused) => Err(refused),
        };
        match read {
            Err(busy) if busy.code == "authority-busy" && std::time::Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(5));
            }
            read => return read.unwrap(),
        }
    }
}

fn scoped(cid: &str, index: usize, kind: &str, op: &str, revision: u64, payload: Value) -> Value {
    let mut value = envelope(kind, payload);
    value["cid"] = json!(cid);
    value["sid"] = json!("http3-media-session");
    value["connid"] = json!(format!("rtc-connection-{index}"));
    value["operation_id"] = json!(op);
    value["expected_revision"] = json!(revision);
    value
}
fn record(
    f: &Fixture,
    c: &CanonicalClientConfig,
    op: &str,
) -> connect_protocol::transitions::OperationRecord {
    original_record(f, &c.credential, op)
}
async fn completed(
    f: &Fixture,
    c: &CanonicalClientConfig,
    op: &str,
) -> connect_protocol::transitions::OperationRecord {
    struct Wake {
        owner: String,
        operation: String,
        changed: tokio::sync::Notify,
    }
    impl connect_store::StoreChangeSignal for Wake {
        fn changed(&self, event: &connect_store::StoreChange) {
            use connect_store::StoreChange;
            if matches!(event, StoreChange::Operation(row) | StoreChange::OperationLost(row)
                if row.owner_id == self.owner && row.operation_id == self.operation)
            {
                self.changed.notify_one();
            }
        }
    }
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let wake = std::sync::Arc::new(Wake {
        owner: f
            .server
            .store
            .authenticate(&c.credential)
            .unwrap()
            .identity_id,
        operation: op.to_owned(),
        changed: Default::default(),
    });
    let listener: std::sync::Arc<dyn connect_store::StoreChangeSignal> = wake.clone();
    f.server.store.register_store_changes(&listener).unwrap();
    let mut last = false;
    let mut pinned = None;
    loop {
        let r = record(f, c, op);
        assert_eq!(
            r.record_id,
            *pinned.get_or_insert_with(|| r.record_id.clone())
        );
        if r.state == OperationState::Completed {
            return r;
        }
        if !matches!(
            r.state,
            OperationState::Accepted | OperationState::Preparing | OperationState::Committing
        ) {
            let checkpoint = match op {
                "rtc-ice-restart-0" => "restart-0",
                "rtc-ice-restart-1" => "restart-1",
                "rtc-offer-0" | "rtc-offer-1" => "initial-offer",
                _ => "other",
            };
            let code = r
                .problem
                .as_ref()
                .and_then(|p| p.get("code"))
                .and_then(Value::as_str);
            let code = match code {
                None => "none",
                Some(
                    code @ ("forbidden"
                    | "conflict"
                    | "reconciliation-required"
                    | "authority-busy"
                    | "storage"
                    | "unsupported-media-profile"
                    | "webrtc-failed"),
                ) => code,
                _ => "other",
            };
            let effects: Vec<_> = r
                .effects
                .iter()
                .take(4)
                .map(|effect| json!({"state":effect.state.as_str(),"attempt":effect.attempt}))
                .collect();
            eprintln!(
                "rtc-operation-failure {}",
                json!({"checkpoint":checkpoint,"state":r.state.as_str(),"problem_code":code,"result_present":r.result.is_some(),"cancel_requested":r.cancel_requested,"effects":effects})
            );
        }
        assert!(
            matches!(
                r.state,
                OperationState::Accepted | OperationState::Preparing | OperationState::Committing
            ),
            "{r:?}"
        );
        assert!(
            !last,
            "original WebRTC operation {op} still {:?} at deadline",
            r.state
        );
        // A matching change is a hint. Always do one final authorized
        // read at the original deadline in case notifications coalesced.
        last = tokio::time::Instant::now() >= until
            || tokio::time::timeout_at(until, wake.changed.notified())
                .await
                .is_err();
    }
}
async fn command(ws: &mut Peer, value: Value) {
    let id = ws.send(value, true).await;
    for _ in 0..128 {
        let e = ws.read().await;
        assert_eq!(e.original()["in_reply_to"], id);
        assert_ne!(e.kind(), "error", "{:?}", e.original());
        assert_ne!(
            e.kind(),
            "connection.offer",
            "routing cannot borrow native negotiation"
        );
        if e.kind() == "ack" {
            return;
        }
    }
    panic!("command did not acknowledge")
}
async fn session_role_snapshot(ws: &mut Peer, cid: &str, participant: &str) -> (u64, String) {
    use connect_client::events::SnapshotItem;
    let mut request = envelope("conversation.get", json!({"limit":100}));
    request["cid"] = json!(cid);
    let id = ws.send(request, true).await;
    let mut topology = None;
    let mut role = None;
    for _ in 0..128 {
        let e = ws.read().await;
        assert_eq!(e.original()["in_reply_to"], id);
        match e.payload() {
            rvoip_uctp::v2::Payload::ConversationSnapshot(snapshot) => {
                assert!(
                    !snapshot.has_more,
                    "bounded fixture must fit one snapshot page"
                );
                for item in &snapshot.items {
                    match serde_json::from_value::<SnapshotItem>(item.clone()).unwrap() {
                        SnapshotItem::Session(s) if s.id == "http3-media-session" => {
                            topology = Some(s.topology_revision)
                        }
                        SnapshotItem::SessionParticipant(p)
                            if p.session_id == "http3-media-session"
                                && p.participant_id == participant =>
                        {
                            assert_eq!(p.state, "present");
                            role = Some(p.role);
                        }
                        _ => (),
                    }
                }
            }
            rvoip_uctp::v2::Payload::Ack(_) => return (topology.unwrap(), role.unwrap()),
            _ => panic!("unexpected signed snapshot frame: {:?}", e.original()),
        }
    }
    panic!("snapshot did not finish")
}

pub(super) fn config() -> WebRtcConfig {
    let mut c = WebRtcConfig::loopback();
    c.require_vp8_audio_video_profile = true;
    c.capabilities.audio_codecs = vec![CodecInfo::from_name_with_defaults("opus")];
    c.capabilities.video_codecs = vec![CodecInfo::from_name_with_defaults("vp8")];
    c.opus_settings.max_average_bitrate_bps = 32000;
    c
}
pub(super) fn request(cid: &str, i: usize, sdp: &str) -> Value {
    scoped(
        &cid,
        i,
        "connection.offer",
        &format!("rtc-offer-{i}"),
        0,
        json!({
            "substrate":"websocket+webrtc",
            "capabilities":{"audio_codecs":[{"name":"opus","params":{"sample_rate":48000,"channels":1}}],"video_codecs":[{"name":"vp8","params":{"sample_rate":90000,"channels":0}}],"max_streams_per_connection":2,"identity_assurance_offered":"identified"},
            "streams_offered":[{"id":format!("rtc-audio-{i}"),"kind":"audio","direction":"sendrecv","codec_preferences":["opus"]},{"id":format!("rtc-video-{i}"),"kind":"video","direction":"sendrecv","codec_preferences":["vp8"]}],
            "substrate_setup":{"kind":"websocket+webrtc","sdp":sdp}
        }),
    )
}
pub(super) fn video_producer(
    peer: &Arc<RvoipPeerConnection>,
    frame: Vec<u8>,
) -> (CancellationToken, tokio::task::JoinHandle<u64>) {
    let track = peer.local_video_track().unwrap();
    let ssrc = peer.local_video_ssrc().unwrap();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let task = tokio::spawn(async move {
        let mut sent = 0u64;
        let mut tick = tokio::time::interval(Duration::from_millis(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {biased; _=cancel.cancelled()=>break, _=tick.tick()=>{}}
            let mut packet = rvoip_webrtc::media::vp8_rtp_packet_for_ssrc(
                ssrc,
                (sent as u16).wrapping_add(1),
                (sent as u32).wrapping_mul(5400),
            );
            packet.header.marker = true;
            let mut body = vec![0x10];
            body.extend_from_slice(&frame);
            packet.payload = body.into();
            let result = tokio::time::timeout(
                Duration::from_millis(500),
                track.write_rtp_with_extensions(packet, &[]),
            )
            .await;
            if !matches!(result, Ok(Ok(()))) {
                tracing::warn!(
                    ?result,
                    sent,
                    ssrc,
                    "Synthetic video source stopped on its original write result"
                );
                break;
            }
            sent += 1;
        }
        sent
    });
    (stop, task)
}
struct Received {
    streams: Vec<Arc<WebRtcMediaStream>>,
    audio: mpsc::Receiver<MediaFrame>,
    video: mpsc::Receiver<MediaFrame>,
}
async fn receive(peer: &Arc<RvoipPeerConnection>, i: usize) -> Received {
    let mut streams = vec![];
    let mut audio = None;
    let mut video = None;
    for _ in 0..2 {
        let remote = tokio::time::timeout(Duration::from_secs(5), peer.recv_remote_track())
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "RTC AV receiver {i}: remote-track wait failed: {error}; audio_present={}, video_present={}",
                    audio.is_some(),
                    video.is_some()
                )
            })
            .unwrap_or_else(|| panic!("RTC AV receiver {i}: remote-track owner closed"));
        let is_video = remote
            .kind()
            .await
            .to_string()
            .eq_ignore_ascii_case("video");
        tracing::debug!(
            target: "connect_server::gate6_rtc_receiver_trace",
            receiver_index = i,
            is_video,
            "Original RTC AV remote track discovered"
        );
        let stream = if is_video {
            assert!(video.is_none());
            from_tracks(
                StreamId::from_string(format!("av-video-{i}")),
                CodecInfo::from_name_with_defaults("vp8"),
                peer.local_video_track().unwrap(),
                peer.local_video_ssrc().unwrap(),
                96,
                Some(remote),
            )
        } else {
            assert!(audio.is_none());
            from_tracks(
                StreamId::from_string(format!("av-audio-{i}")),
                CodecInfo::from_name_with_defaults("opus"),
                peer.local_audio_track().unwrap(),
                peer.local_audio_ssrc().unwrap(),
                111,
                Some(remote),
            )
        };
        let rx = stream.try_frames_in().unwrap();
        if is_video {
            video = Some(rx);
        } else {
            audio = Some(rx);
        }
        streams.push(stream);
    }
    Received {
        streams,
        audio: audio.unwrap(),
        video: video.unwrap(),
    }
}

fn renew(mut offer: Value) -> Value {
    offer["id"] = json!(uuid::Uuid::new_v4().to_string());
    offer
}
fn public_problem(value: &Value) -> connect_protocol::canonical_http::Problem {
    assert_eq!(
        value.as_object().unwrap().len(),
        3,
        "closed canonical problem shape"
    );
    serde_json::from_value(value.clone()).unwrap()
}
fn ready_response_is_uncertain(problem: &connect_protocol::canonical_http::Problem) -> bool {
    same_problem(
        problem,
        &connect_protocol::canonical_http::Problem::from_error(&connect_protocol::Error::new(
            "authority-busy",
            "fixture class only",
        )),
    )
}
fn same_problem(
    actual: &connect_protocol::canonical_http::Problem,
    expected: &connect_protocol::canonical_http::Problem,
) -> bool {
    actual.code == expected.code
        && actual.category == expected.category
        && actual.reason == expected.reason
}

const SESSION: &str = "http3-media-session";
const PEOPLE: usize = 4;
/// One tone and one picture for each device: four people, two new devices.
const TONES: [f32; 6] = [440.0, 660.0, 880.0, 1100.0, 1320.0, 1540.0];
const PICTURE: &[u8] = include_bytes!("../fixtures/gate6-vp8-black-640x360.vp8");
const WINDOW: Duration = Duration::from_millis(1200);
/// A whole VP8 picture that names its sender in a byte no decoder reads.
fn picture_of(device: usize) -> Vec<u8> {
    [PICTURE, &[device as u8]].concat()
}
/// What one device received since the last look, by the device that sent it.
#[derive(Default, Clone, Debug)]
struct Got {
    sound: BTreeMap<usize, usize>,
    pictures: BTreeMap<usize, usize>,
    first: BTreeMap<usize, MediaFrame>,
    progress: Arc<tokio::sync::Notify>,
    last: Option<Instant>,
    gap: Duration,
    /// When the longest silence ended.
    gap_end: Option<Instant>,
    /// How far the sender's own clock went on in it. Much less than the silence
    /// means that its packets came late; as much, that they were lost.
    gap_clock: Duration,
    last_clock: u32,
}
/// Which of the tones one decoded packet holds. Counting its waves is not
/// enough: a packet that is partly silent has more of them than its tone.
fn tones_in(samples: &[i16]) -> Vec<usize> {
    let energy: f64 = samples.iter().map(|x| f64::from(*x).powi(2)).sum();
    let share = |hz: f32| {
        let step = f64::from(hz) * std::f64::consts::TAU / 48000.0;
        let (mut re, mut im) = (0.0, 0.0);
        for (n, x) in samples.iter().enumerate() {
            let (sin, cos) = (step * n as f64).sin_cos();
            re += f64::from(*x) * cos;
            im += f64::from(*x) * sin;
        }
        2.0 * (re * re + im * im) / samples.len() as f64 / energy
    };
    let shares = TONES.map(share);
    let held = |at: &usize| shares[*at] > 0.1;
    let tones: Vec<_> = (0..TONES.len()).filter(held).collect();
    let waves = samples.windows(2).filter(|p| p[0] <= 0 && p[1] > 0).count();
    let hz = waves as f32 * 48000.0 / samples.len() as f32;
    let counted = TONES.iter().position(|tone| (hz - tone).abs() < 75.0);
    if counted.is_some_and(|tone| tones != [tone]) {
        eprintln!("CONTRACT-OBSERVATION a packet of {hz} waves a second holds {shares:.2?}");
    }
    tones
}
/// How late this process itself runs: a thread of its own shows a computer
/// that is too busy, a task on the server's threads also shows a server that
/// blocks them. A silence that neither explains is the server's.
#[derive(Clone, Default)]
struct Late {
    thread: Arc<Mutex<Vec<(Instant, Duration)>>>,
    task: Arc<Mutex<Vec<(Instant, Duration)>>>,
}
impl Late {
    const STEP: Duration = Duration::from_millis(5);

    fn start() -> Self {
        let late = Self::default();
        let note = |seen: &Mutex<Vec<(Instant, Duration)>>, before: Instant| {
            let took = before.elapsed();
            if took > Duration::from_millis(40) {
                seen.lock().unwrap().push((before, took));
            }
        };
        let thread = Arc::downgrade(&late.thread);
        std::thread::spawn(move || {
            while let Some(seen) = thread.upgrade() {
                let before = Instant::now();
                std::thread::sleep(Self::STEP);
                note(&seen, before);
            }
        });
        let task = Arc::downgrade(&late.task);
        tokio::spawn(async move {
            while let Some(seen) = task.upgrade() {
                let before = Instant::now();
                tokio::time::sleep(Self::STEP).await;
                note(&seen, before);
            }
        });
        late
    }

    /// What was late during one silence, by when in it that began.
    fn during(&self, got: &Got) -> String {
        let Some(end) = got.gap_end else {
            return "no silence".into();
        };
        let start = end - got.gap;
        let within = |seen: &Mutex<Vec<(Instant, Duration)>>| {
            let seen = seen.lock().unwrap();
            let within = seen
                .iter()
                .filter(|(at, took)| *at < end && *at + *took > start);
            within
                .map(|(at, took)| (at.saturating_duration_since(start), *took))
                .collect::<Vec<_>>()
        };
        format!(
            "sender's clock {:?}, thread late {:?}, task late {:?}",
            got.gap_clock,
            within(&self.thread),
            within(&self.task)
        )
    }
}
struct Device {
    config: CanonicalClientConfig,
    ws: Peer,
    peer: Arc<RvoipPeerConnection>,
    senders: Vec<private_marker::Producer>,
    connection: String,
    sends: String,
    receives: String,
    got: Arc<Mutex<Got>>,
    streams: Vec<Arc<WebRtcMediaStream>>,
}
fn listen(received: Received, got: Arc<Mutex<Got>>) -> Vec<Arc<WebRtcMediaStream>> {
    let Received {
        streams,
        mut audio,
        video,
    } = received;
    let heard = got.clone();
    tokio::spawn(async move {
        let mut decoder = ::opus::Decoder::new(48000, ::opus::Channels::Mono).unwrap();
        let mut pcm = [0i16; 5760];
        while let Some(frame) = audio.recv().await {
            let count = decoder.decode(&frame.payload, &mut pcm, false).unwrap();
            let samples = &pcm[..count];
            let energy = samples.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>();
            if (energy / count as f64).sqrt() < 2000.0 {
                continue;
            }
            let tones = tones_in(samples);
            if tones.is_empty() {
                continue;
            }
            let mut got = heard.lock().unwrap();
            let now = Instant::now();
            let clock = std::mem::replace(&mut got.last_clock, frame.timestamp_rtp);
            if let Some(last) = got.last.replace(now) {
                if now - last > got.gap {
                    got.gap = now - last;
                    got.gap_end = Some(now);
                    let ticks = frame.timestamp_rtp.wrapping_sub(clock);
                    got.gap_clock = Duration::from_millis(u64::from(ticks / 48));
                }
            }
            for from in tones {
                *got.sound.entry(from).or_default() += 1;
                if got.sound[&from] == 3 {
                    got.progress.notify_one();
                }
            }
        }
    });
    watch(video, got);
    streams
}
fn watch(mut video: tokio::sync::mpsc::Receiver<MediaFrame>, got: Arc<Mutex<Got>>) {
    tokio::spawn(async move {
        while let Some(frame) = video.recv().await {
            let rtp = rvoip_rtp_core::packet::RtpPacket::parse(&frame.payload).unwrap();
            let (from, picture) = rtp.payload[1..].split_last().unwrap();
            assert_eq!(picture, PICTURE);
            let mut got = got.lock().unwrap();
            let sender = usize::from(*from);
            *got.pictures.entry(sender).or_default() += 1;
            if got.pictures[&sender] == 1 {
                assert!(rtp.header.marker);
                assert_eq!(rtp.payload[0], 0x10);
                got.first.insert(sender, frame);
                got.progress.notify_one();
            }
        }
    });
}
/// A signed browser device of `identity` with its own key.
async fn device(
    f: &Fixture,
    identity: &str,
    name: &str,
    index: usize,
) -> (CanonicalClientConfig, String) {
    device_with(f, identity, name, index, &[]).await
}
async fn device_with(
    f: &Fixture,
    identity: &str,
    name: &str,
    index: usize,
    also: &[&str],
) -> (CanonicalClientConfig, String) {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["connection.replace".into(), "stream.subscribe".into()]);
    scope.operations.extend(also.iter().map(|o| (*o).into()));
    let until = chrono::Utc::now().timestamp() + 600;
    let issued = f.server.store.issue(identity, scope, until).unwrap();
    let mut config = f.client.clone();
    config.identity_id = identity.into();
    config.credential = issued.token;
    config.device_id = format!("{name}-device");
    config.signing_key_id = format!("{name}-key");
    config.signing_private_key = f.temp.path().join(format!("{name}-key.der"));
    let public = signing(&config.signing_private_key, &config.signing_algorithm);
    let endpoint = provision_media_config(f, &config, index, &["audio", "video"]).await;
    let command = ProvisioningCommand::SigningKey {
        operation_id: format!("{name}-enrollment"),
        identity_id: identity.into(),
        credential_id: issued.id,
        device_id: config.device_id.clone(),
        key_id: config.signing_key_id.clone(),
        algorithm: match config.signing_algorithm.as_str() {
            "ES256" => SigningAlgorithm::ES256,
            _ => SigningAlgorithm::EdDSA,
        },
        public_key: URL_SAFE_NO_PAD.encode(public),
        not_before: chrono::Utc::now().timestamp() - 1,
        expires_at: until,
        expected_revision: None,
    };
    f.server
        .store
        .execute_provisioning(&admin, command)
        .unwrap();
    (config, endpoint)
}
/// What happens to a move between the new device's picture and the switch.
#[derive(Clone, Copy, PartialEq)]
enum Meanwhile {
    Nothing,
    /// The second person's credential is revoked.
    SecondRevoked,
    /// The new device's packet grows too old, and the next ones arrive.
    PacketTooOld,
    /// It grows too old, and the new device sends no other.
    NoFurtherPacket,
    /// It grows too old, no other comes, and the new device's credential is
    /// revoked while the move waits.
    RevokedWhileWaiting,
}
struct Room {
    f: Fixture,
    host: Arc<SignalingHost>,
    cid: String,
    mover: String,
    participants: Vec<String>,
    people: Vec<Device>,
    retired: Vec<Device>,
    /// Which tone and picture the first person sends at present.
    moved: usize,
    /// Their credential is revoked.
    gone: Option<usize>,
    late: Late,
}
impl Room {
    /// Everybody is in the call and nobody has chosen whom to receive.
    async fn joined() -> Self {
        Self::joined_with(&[]).await
    }

    async fn joined_with(also: &[&str]) -> Self {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "warn".into()),
            )
            .try_init();
        let f = configured_end_scope("EdDSA", 12, None, true).await;
        let host = SignalingHost::new(config(), PEOPLE + 1).unwrap();
        f.server
            .service
            .install_canonical_webrtc(host.clone())
            .unwrap();
        let mut configs = vec![f.client.clone()];
        provision_media_config(&f, &f.client, 0, &["audio", "video"]).await;
        let mut identities = vec![f.client.identity_id.clone(), f.peer.identity_id.clone()];
        for name in ["ring-three", "ring-four"] {
            identities.push(f.server.store.create_identity(name).unwrap().id);
        }
        for (index, identity) in identities.iter().enumerate().skip(1) {
            configs.push(
                device_with(&f, identity, &format!("ring-{index}"), index, also)
                    .await
                    .0,
            );
        }
        let (cid, participants) = Self::invite(&f, &identities, &configs).await;
        let mut people = Vec::new();
        for (index, config) in configs.into_iter().enumerate() {
            people.push(Self::join(&f, &cid, index, config).await);
        }
        let room = Self {
            f,
            host,
            cid,
            mover: participants[0].clone(),
            participants,
            people,
            retired: Vec::new(),
            moved: 0,
            gone: None,
            late: Late::start(),
        };
        room
    }

    async fn open() -> Self {
        let mut room = Self::joined().await;
        room.choose().await;
        room
    }

    /// Everybody chooses to receive the one before them.
    async fn choose(&mut self) {
        let room = self;
        for to in 0..PEOPLE {
            let from = Self::before(to);
            let choice = json!({"subscriptions":[
                {"from_participant":room.participants[from],"kinds":["audio"]},
                {"strm_id":room.people[from].sends}
            ]});
            let person = &mut room.people[to];
            let operation = format!("ring-select-{to}");
            let request = scoped(&room.cid, to, "stream.subscribe", &operation, 1, choice);
            command(&mut person.ws, request).await;
            completed(&room.f, &person.config, &operation).await;
            let received = receive(&person.peer, to).await;
            person.streams = listen(received, person.got.clone());
        }
        room.check("before the move").await;
    }

    fn before(person: usize) -> usize {
        (person + PEOPLE - 1) % PEOPLE
    }

    async fn invite(
        f: &Fixture,
        identities: &[String],
        configs: &[CanonicalClientConfig],
    ) -> (String, Vec<String>) {
        let media = json!({"audio":["opus"],"video":["vp8"]});
        let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
        let mut input =
            connect_client::conversations::CreateRequest::persistent(identities[1..].to_vec());
        input.tenant_id = Some("tnt_default".into());
        let room = client
            .create_conversation("ring-room", input)
            .await
            .unwrap();
        let participants: Vec<_> = identities
            .iter()
            .map(|identity| {
                let mut people = room.participants.iter();
                let person = people.find(|p| p.identity_id == *identity).unwrap();
                person.participant_id.clone()
            })
            .collect();
        let request = |operation: String, revision: Option<u64>, action: Action| Request {
            operation_id: operation,
            conversation_id: room.id.clone(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: revision,
            action,
        };
        let mut invited = participants[1..].to_vec();
        invited.sort();
        let action = Action::Invite {
            participants: invited,
            medium: "voice+video".into(),
            intent: "conference".into(),
            capabilities: media.clone(),
        };
        client
            .session_command(request("ring-invite".into(), None, action))
            .await
            .unwrap();
        for (index, config) in configs[1..].iter().enumerate() {
            let mut http = canonical_http_config(f);
            http.credential = config.credential.clone();
            let action = Action::Accept {
                capabilities: media.clone(),
            };
            CanonicalHttpClient::open(http)
                .await
                .unwrap()
                .session_command(request(
                    format!("ring-accept-{index}"),
                    Some(index as u64),
                    action,
                ))
                .await
                .unwrap();
        }
        client.shutdown().await.unwrap();
        (room.id, participants)
    }

    async fn join(
        f: &Fixture,
        cid: &str,
        index: usize,
        credential: CanonicalClientConfig,
    ) -> Device {
        let mut ws = Peer::open_config(f, &credential).await;
        let peer = RvoipPeerConnection::new(&config(), PeerRole::Offerer)
            .await
            .unwrap();
        peer.add_local_audio_track().await.unwrap();
        peer.add_local_video_track().await.unwrap();
        let sdp = peer.create_offer_and_gather().await.unwrap();
        let id = ws.send(request(cid, index, &sdp), true).await;
        let answer = ws.read().await;
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{:?}",
            answer.original()
        );
        assert_eq!(answer.original()["in_reply_to"], id);
        let sdp = answer.original()["payload"]["substrate_setup"]["sdp"].clone();
        peer.set_remote_answer(sdp.as_str().unwrap()).await.unwrap();
        peer.wait_connected(Duration::from_secs(5)).await.unwrap();
        // The offer completes with the first sound and picture.
        let senders = vec![
            opus::producer(&peer, TONES[index]),
            video_producer(&peer, picture_of(index)),
        ];
        completed(f, &credential, &format!("rtc-offer-{index}")).await;
        Device {
            senders,
            config: credential,
            ws,
            peer,
            connection: format!("rtc-connection-{index}"),
            sends: format!("rtc-video-{index}"),
            receives: format!("rtc-video-{index}"),
            got: Default::default(),
            streams: Vec::new(),
        }
    }

    /// Which tone and picture the person at `index` sends at present.
    fn sender(&self, index: usize) -> usize {
        match index {
            0 => self.moved,
            _ => index,
        }
    }

    fn clear(&self) {
        for device in self.people.iter().chain(&self.retired) {
            *device.got.lock().unwrap() = Got::default();
        }
    }

    /// Everybody sends at once, each their own tone and picture. Each person
    /// receives the one before them and nobody else, and a device that no
    /// longer holds the call receives nothing.
    async fn check(&self, when: &str) {
        tokio::time::sleep(Duration::from_millis(400)).await;
        self.clear();
        tokio::time::sleep(WINDOW).await;
        for (to, device) in self.people.iter().enumerate() {
            let got = device.got.lock().unwrap().clone();
            if [to, Self::before(to)].map(Some).contains(&self.gone) {
                assert!(
                    got.sound.is_empty() && got.pictures.is_empty(),
                    "{when}: {to} still receives: {got:?}"
                );
                continue;
            }
            let from = self.sender(Self::before(to));
            assert_eq!(
                (
                    got.sound.keys().copied().collect::<Vec<_>>(),
                    got.pictures.keys().copied().collect::<Vec<_>>()
                ),
                (vec![from], vec![from]),
                "{when}: {to} receives {from} and nobody else: {got:?}"
            );
            let (sound, pictures) = (got.sound[&from], got.pictures[&from]);
            let (least_sound, least_pictures) = least_received();
            if recording() {
                eprintln!(
                    "CONTRACT-OBSERVATION {when}: {to} received {sound} sound packets and {pictures} pictures of {from} in {WINDOW:?}"
                );
            }
            assert!(sound >= least_sound, "{when}: {to} hears: {got:?}");
            assert!(pictures >= least_pictures, "{when}: {to} sees: {got:?}");
        }
        for device in &self.retired {
            let got = device.got.lock().unwrap().clone();
            assert!(
                got.sound.is_empty() && got.pictures.is_empty(),
                "{when}: {got:?}"
            );
        }
    }

    async fn status(&self, target: &mut Peer, operation: &str) -> Value {
        let mut request = envelope("operation.get", json!({"operation_id":operation}));
        request["cid"] = json!(self.cid);
        request["sid"] = json!(SESSION);
        request["connid"] = json!(self.people[0].connection);
        let id = target.send(request, true).await;
        let mut status = None;
        loop {
            let frame = target.read().await;
            if frame.original()["in_reply_to"] != id {
                continue;
            }
            match frame.kind() {
                "operation.updated" => status = Some(frame.original()["payload"].clone()),
                "ack" => return status.expect("a status before its end"),
                _ => panic!("{:?}", frame.original()),
            }
        }
    }

    /// At the switch the new device is given its public picture on a stream of
    /// its own, and says so once it has one. `None` if the move ended before.
    async fn show_public(
        &self,
        ws: &mut Peer,
        peer: &Arc<RvoipPeerConnection>,
        step: &str,
        ready: Value,
        got: Arc<Mutex<Got>>,
    ) -> Option<Arc<WebRtcMediaStream>> {
        use connect_protocol::webrtc_public_video_phase::{Phase, DECODER_STARTUP, READY_PROFILE};
        let until = Instant::now() + Duration::from_secs(8);
        let (reservation, cut, nonce, binding) = loop {
            assert!(Instant::now() < until, "{step}: no public picture");
            let status = self.status(ws, step).await;
            if !matches!(status["state"].as_str(), Some("preparing" | "committing")) {
                return None;
            }
            let phase = status["webrtc_public_video_phase"].clone();
            if let Ok(Phase::CutBoundPostF {
                reservation_id,
                source_cut_id,
                public_readiness,
                binding,
                ..
            }) = serde_json::from_value(phase)
            {
                break (
                    reservation_id,
                    source_cut_id,
                    public_readiness.nonce,
                    binding,
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let track = 'found: loop {
            assert!(Instant::now() < until, "{step}: no public stream");
            for port in peer.peer_connection().unwrap().get_transceivers().await {
                if port.mid().await.unwrap().as_deref() == Some(binding.mid.as_str()) {
                    if let Some(receiver) = port.receiver().await.unwrap() {
                        break 'found receiver.track().clone();
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let stream = from_tracks(
            StreamId::from_string(&binding.stream_id),
            CodecInfo::from_name_with_defaults("vp8"),
            peer.local_video_track().unwrap(),
            peer.local_video_ssrc().unwrap(),
            binding.payload_type,
            Some(track),
        );
        let mut video = stream.try_frames_in().unwrap();
        let cutoff = tokio::time::Instant::from_std(until)
            .min(tokio::time::Instant::now() + Duration::from_secs(5));
        let first = tokio::time::timeout_at(cutoff, video.recv())
            .await
            .unwrap_or_else(|_| panic!("{step}: the public stream is dark"))
            .expect("public video ended before its first picture");
        assert_eq!(first.payload_type, Some(binding.payload_type));
        let packet = rvoip_rtp_core::packet::RtpPacket::parse(&first.payload).unwrap();
        assert_eq!(packet.header.ssrc, binding.primary_ssrc);
        assert!(packet.header.marker);
        assert_eq!(packet.payload[0], 0x10);
        let from = self.sender(3);
        let expected = picture_of(from);
        assert_eq!(&packet.payload[1..], expected.as_slice());
        *got.lock().unwrap().pictures.entry(from).or_default() += 1;
        watch(video, got);
        let painted = private_marker::decode(
            first,
            &expected,
            &format!("{step}-public"),
            self.f.temp.path(),
            private_marker::MarkerColor::Black,
            cutoff,
        )
        .await;
        let mut seen = renew(ready);
        seen["payload"]["replacement_preparation"] = json!({
            "profile":READY_PROFILE,
            "operation_record_id":
                seen["payload"]["replacement_preparation"]["operation_record_id"],
            "public_video_readiness":{"reservation_id":reservation,"source_cut_id":cut,
                "nonce":nonce,"binding":binding,"decoded_frames":1,"painted_frames":painted,"decoded_keyframes":1,
                "decoder_startup":DECODER_STARTUP}
        });
        ws.send(seen, true).await;
        Some(stream)
    }

    /// The first person moves to a new device. The fourth, whom they hear and
    /// see, is the one the command names; the second comes along, unless their
    /// credential is revoked as soon as the new device decoded its preview.
    /// Returns whether the call moved.
    async fn move_to(&mut self, step: &str, meanwhile: Meanwhile) -> bool {
        let revoke_second = meanwhile == Meanwhile::SecondRevoked;
        let waits = ![Meanwhile::Nothing, Meanwhile::SecondRevoked].contains(&meanwhile);
        let faults = self.f.server.service.switch_faults_for_test().unwrap();
        let hold = waits.then(|| faults.delay_next_cut());
        let index = PEOPLE + self.retired.len();
        let identity = self.f.client.identity_id.clone();
        let (config, endpoint) = device(&self.f, &identity, step, index).await;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("connection.replace".into());
        let until = chrono::Utc::now().timestamp() + 600;
        let key = self.f.server.store.issue(&identity, scope, until).unwrap();
        let mut http = canonical_http_config(&self.f);
        http.credential = key.token;
        let mut controller = CanonicalHttpClient::open(http).await.unwrap();
        let mover = self.mover.clone();
        let (revision, _) = session_role_snapshot(&mut self.people[1].ws, &self.cid, &mover).await;
        let (sends, receives) = (format!("{step}-send"), format!("{step}-receive"));
        let old = &self.people[0];
        self.clear();
        let submitted = TransitionCommand {
            operation_id: step.into(),
            conversation_id: self.cid.clone(),
            session_id: SESSION.into(),
            connection_id: Some(old.connection.clone()),
            expected_revision: revision,
            intent: TransitionIntent::Replace {
                endpoint_id: Some(endpoint),
                candidate_connid: None,
                retained_connid: self.people[3].connection.clone(),
                video: Some(ReplacementVideo {
                    publications: vec![ReplacementVideoStream {
                        previous: old.sends.clone(),
                        replacement: sends.clone(),
                    }],
                    receivers: vec![ReplacementVideoStream {
                        previous: old.receives.clone(),
                        replacement: receives.clone(),
                    }],
                }),
            },
            payload_extensions: Default::default(),
        };
        controller.transition(submitted).await.unwrap();
        let cid = self.cid.clone();
        let (_, record) = operation_reaches(&mut controller, &cid, step, &["preparing"]).await;
        let candidate = format!("replacement_{record}");

        let peer = RvoipPeerConnection::new(&self::config(), PeerRole::Offerer)
            .await
            .unwrap();
        peer.add_local_audio_track().await.unwrap();
        peer.add_local_video_track().await.unwrap();
        use rtc::rtp_transceiver::{
            rtp_sender::RtpCodecKind, RTCRtpTransceiverDirection, RTCRtpTransceiverInit,
        };
        let receive_only = RTCRtpTransceiverInit {
            direction: RTCRtpTransceiverDirection::Recvonly,
            ..Default::default()
        };
        peer.peer_connection()
            .unwrap()
            .add_transceiver_from_kind(RtpCodecKind::Video, Some(receive_only))
            .await
            .unwrap();
        let sdp = peer.create_offer_and_gather().await.unwrap();
        let mut ws = Peer::open_config(&self.f, &config).await;
        let status = self.status(&mut ws, step).await;
        assert_eq!(status["state"], "preparing");
        let reservation = status["webrtc_video_receive_reservation"].clone();
        let mut offer = scoped(
            &self.cid,
            index,
            "connection.offer",
            step,
            0,
            json!({"substrate":"websocket+webrtc",
                "capabilities":{"audio_codecs":[{"name":"opus","params":{"sample_rate":48000,"channels":1}}],"video_codecs":[{"name":"vp8","params":{"sample_rate":90000,"channels":0}}],"max_streams_per_connection":3,"identity_assurance_offered":"identified"},
                "streams_offered":[
                    {"id":format!("{step}-audio"),"kind":"audio","direction":"sendrecv","codec_preferences":["opus"]},
                    {"id":sends,"kind":"video","direction":"sendrecv","codec_preferences":["vp8"]},
                    {"id":receives,"kind":"video","direction":"recvonly","codec_preferences":["vp8"]}],
                "substrate_setup":{"kind":"websocket+webrtc","sdp":sdp},
                "replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":record},
                "webrtc_video_receive_reservation":reservation}),
        );
        offer["connid"] = json!(candidate);
        command(&mut ws, offer.clone()).await;
        let mut media = renew(offer);
        media["payload"]["replacement_preparation"]["profile"] =
            json!("connect-replacement-media-v1");
        let id = ws.send(media.clone(), true).await;
        let answer = ws.read().await;
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{:?}",
            answer.original()
        );
        assert_eq!(answer.original()["in_reply_to"], id);
        let payload = answer.original()["payload"].clone();
        peer.set_remote_answer(payload["substrate_setup"]["sdp"].as_str().unwrap())
            .await
            .unwrap();
        peer.wait_connected(Duration::from_secs(5)).await.unwrap();
        let senders = vec![
            opus::producer(&peer, TONES[index]),
            video_producer(&peer, picture_of(index)),
        ];
        let got = Arc::new(Mutex::new(Got::default()));
        let streams = listen(receive(&peer, index).await, got.clone());
        let retained = self.sender(3);
        let until = Instant::now() + Duration::from_secs(5);
        let (samples, first) = loop {
            let seen = got.lock().unwrap().clone();
            let sound = seen.sound.get(&retained).copied().unwrap_or(0);
            let pictures = seen.pictures.get(&retained).copied().unwrap_or(0);
            if sound >= 3 && pictures >= 1 {
                break (sound * 960, seen.first[&retained].clone());
            }
            tokio::time::timeout_at(until.into(), seen.progress.notified())
                .await
                .unwrap_or_else(|_| panic!("{step}: private preview {seen:?}"));
        };
        let painted = private_marker::decode(
            first,
            &picture_of(retained),
            &format!("{step}-private"),
            self.f.temp.path(),
            private_marker::MarkerColor::Black,
            until.into(),
        )
        .await;
        // Until the switch nobody receives the new device.
        for (to, device) in self.people.iter().enumerate() {
            let seen = device.got.lock().unwrap().clone();
            assert!(
                !seen.sound.contains_key(&index) && !seen.pictures.contains_key(&index),
                "{step}: {to} already receives the new device: {seen:?}"
            );
        }
        let mut observation = payload["replacement_preparation"]["readiness"].clone();
        observation["audio"] =
            json!({"stream_id":format!("{step}-audio"),"decoded_samples":samples});
        observation["video"] = json!({"stream_id":reservation["preview_stream_id"],"decoded_frames":1,"painted_frames":painted,"decoded_keyframes":1,"decoder_startup":"fresh-peer-first-decoded-frame"});
        let mut ready = renew(media);
        ready["payload"]["replacement_preparation"]["profile"] =
            json!("connect-replacement-ready-v1");
        ready["payload"]["replacement_preparation"]["readiness"] = observation;
        if revoke_second {
            let store = &self.f.server.store;
            let admin = store.authenticate(&self.f.admin).unwrap();
            let token = &self.people[1].config.credential;
            let credential = store.authenticate(token).unwrap().credential_id;
            store.revoke(&admin, &credential).unwrap();
            self.gone = Some(1);
        }
        ws.send(ready.clone(), true).await;
        let shown = self
            .show_public(&mut ws, &peer, step, ready, got.clone())
            .await;
        assert!(shown.is_some() || revoke_second, "{step} ended early");
        let mut streams = streams;
        streams.extend(shown);
        let mut revoked = None;
        if let Some(hold) = hold {
            let limit = Duration::from_secs(10);
            tokio::time::timeout(limit, hold.found_too_old())
                .await
                .unwrap_or_else(|_| panic!("{step}: the packet was not found too old"));
            if meanwhile != Meanwhile::PacketTooOld {
                senders[0].0.cancel();
                // What is still on its way arrives before the move goes on.
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            hold.release();
            match meanwhile {
                Meanwhile::RevokedWhileWaiting => {
                    let store = &self.f.server.store;
                    let admin = store.authenticate(&self.f.admin).unwrap();
                    let credential = store.authenticate(&config.credential).unwrap();
                    store.revoke(&admin, &credential.credential_id).unwrap();
                    revoked = Some(Instant::now());
                }
                // The move has 30 seconds in all, and uses them.
                Meanwhile::NoFurtherPacket => {
                    tokio::time::sleep(Duration::from_secs(12)).await;
                    let (state, _) = operation_reaches(
                        &mut controller,
                        &cid,
                        step,
                        &["preparing", "committing", "failed", "cancelled"],
                    )
                    .await;
                    assert!(
                        ["preparing", "committing"].contains(&state.as_str()),
                        "{step}: {state} before its time is over"
                    );
                }
                _ => {}
            }
        }
        let ends: &[&str] = match meanwhile {
            Meanwhile::Nothing | Meanwhile::PacketTooOld => &["completed"],
            Meanwhile::SecondRevoked => &["completed", "failed", "cancelled"],
            _ => &["failed", "cancelled"],
        };
        let (end, _) = operation_reaches(&mut controller, &cid, step, ends).await;
        let completed = end == "completed";
        if let Some(revoked) = revoked {
            let took = revoked.elapsed();
            eprintln!("CONTRACT-OBSERVATION {step}: ended {took:?} after the revocation");
            assert!(took < Duration::from_secs(3), "{step}: {took:?}");
        }
        // The third hears the second, who may be gone.
        let whole = match meanwhile {
            Meanwhile::SecondRevoked => 3..4,
            Meanwhile::Nothing | Meanwhile::PacketTooOld => 2..4,
            // Nothing moved, so the second heard the old device throughout.
            _ => 1..4,
        };
        for uninvolved in whole {
            let got = self.people[uninvolved].got.lock().unwrap().clone();
            let (gap, late) = (got.gap, self.late.during(&got));
            eprintln!(
                "CONTRACT-OBSERVATION {step}: longest silence for {uninvolved}: {gap:?}, {late}"
            );
            assert!(
                gap <= silence_limit(),
                "{step}: {uninvolved} heard nothing for {gap:?}, {late}"
            );
        }
        let new = Device {
            config,
            ws,
            peer,
            senders,
            connection: candidate,
            sends,
            receives,
            got,
            streams,
        };
        self.retired.push(if completed {
            self.moved = index;
            std::mem::replace(&mut self.people[0], new)
        } else {
            new
        });
        completed
    }

    async fn close(self) {
        for device in self.people.into_iter().chain(self.retired) {
            for (stop, sender) in device.senders {
                stop.cancel();
                let _ = sender.await;
            }
            for stream in device.streams {
                let _ = stream.close().await;
            }
            let _ = device.peer.close().await;
            drop(device.ws);
        }
        self.f.server.shutdown().await.unwrap();
        assert_eq!(self.host.adapter().route_count(), 0);
    }
}
/// A run that sets `CONNECT_TEST_RECORDS_SILENCE` measures a machine too busy
/// to send in time: there the silence and the number of packets are written
/// down and not judged, and the run shows only that every move still ends as
/// it should and that the right device, and nobody else, is still heard and
/// seen. Such a run proves nothing about the sound, and no gate sets the
/// variable.
fn recording() -> bool {
    std::env::var_os("CONNECT_TEST_RECORDS_SILENCE").is_some()
}
/// The longest silence a person who is not part of a move may hear.
fn silence_limit() -> Duration {
    if recording() {
        Duration::MAX
    } else {
        Duration::from_millis(200)
    }
}
/// The fewest sound packets and pictures of the one sender in a window.
fn least_received() -> (usize, usize) {
    if recording() {
        (1, 1)
    } else {
        (30, 8)
    }
}

/// Follow one operation by its public status until it is in one of `wanted`.
/// Returns that state and the record that the server keeps of it.
pub(crate) async fn operation_reaches(
    http: &mut CanonicalHttpClient,
    cid: &str,
    operation: &str,
    wanted: &[&str],
) -> (String, String) {
    let until = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let scope = connect_client::canonical::CommandScope {
            conversation_id: Some(cid.into()),
            ..Default::default()
        };
        let now = http.operation_get(operation, scope).await.unwrap();
        let state = json!(now.state).as_str().unwrap().to_owned();
        if wanted.contains(&state.as_str()) {
            return (state, now.record_id.unwrap().as_str().to_owned());
        }
        assert!(
            ["accepted", "preparing", "committing"].contains(&state.as_str()),
            "{operation} is {state}: {:?}",
            now.problem
        );
        assert!(
            tokio::time::Instant::now() < until,
            "{operation} stays {state}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
