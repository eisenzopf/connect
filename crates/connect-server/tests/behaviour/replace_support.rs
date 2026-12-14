//! Shared native call set-up for the `connection.replace` behaviour tests.
//!
//! Everything here goes through the public client interfaces and the server's
//! provisioning/administration entry points. No SQL, table names or fault
//! triggers: these tests must keep passing unchanged when the replace path
//! moves from the Store into the Session runtime.
use super::*;
use connect_client::canonical::{CanonicalClient, CanonicalHttpClient, CommandScope};
use connect_client::session_control::{Action, Request};
use connect_client::ClientError;
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};
use rvoip_uctp::substrate::{
    observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
    RtpMediaPayload,
};
use rvoip_uctp::v2::Envelope;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

#[path = "../support/canonical_native_connections/consultation/groups/replacement/decoded_readiness/audio.rs"]
#[allow(dead_code)]
mod audio;

pub(crate) const SESSION: &str = "native-session";
/// Decoded-media clean-gap limit used by the existing local media suites.
pub(crate) const CLEAN_GAP: Duration = Duration::from_millis(220);
/// The one transition in the retained listener's sequence has its own limit.
pub(crate) const CUT_GAP: Duration = Duration::from_millis(1020);
/// SSRCs that tell the retained listener which device it is hearing.
pub(crate) const OLD_SSRC: u32 = 0x0100_0001;
pub(crate) const NEW_SSRC: u32 = 0x0200_0002;
pub(crate) const RETAINED_SSRC: u32 = 0x0300_0003;

pub(crate) fn pcmu_capabilities() -> Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}

/// Skip asynchronous hints and lifecycle notices; return the next reply.
pub(crate) async fn control(client: &mut CanonicalClient) -> connect_client::Result<Envelope> {
    let until = Instant::now() + Duration::from_secs(8);
    for _ in 0..256 {
        // Never cancel a receive: the client's reader is not cancel-safe.
        let frame = client.receive().await?;
        if std::env::var_os("REPLACE_BEHAVIOUR_FRAMES").is_some() {
            eprintln!("frame {}", frame.original());
        }
        let hint = frame.kind() == "operation.updated"
            && frame.scope(rvoip_uctp::v2::Scope::Reply).is_none()
            && frame.expected_revision().is_none();
        if !hint
            && !matches!(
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
            )
        {
            return Ok(frame);
        }
        if Instant::now() >= until {
            return Err(ClientError::Timeout);
        }
    }
    Err(ClientError::Protocol)
}

fn answer_for(callback: &Envelope, capabilities: &Value) -> Value {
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

fn handle_of(answer: &Envelope, id: &str) -> u16 {
    answer.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["strm_id"] == id)
        .unwrap()["stream_local_id"]
        .as_u64()
        .unwrap() as u16
}

pub(crate) fn scope(cid: &str, connection: Option<&str>, operation: Option<&str>) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: connection.map(str::to_owned),
        operation_id: operation.map(str::to_owned),
        ..Default::default()
    }
}

/// One native PCMU connection negotiated by its own device.
pub(crate) async fn offer_audio(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
    stream: &str,
) -> u16 {
    let mut s = scope(cid, Some(connection), Some(operation));
    s.expected_revision = Some(0);
    let offer = json!({"substrate":"quic","capabilities":pcmu_capabilities(),"streams_offered":[{"id":stream,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    let request = client
        .send_value("connection.offer", offer, s.clone())
        .await
        .unwrap();
    let answer = control(client).await.unwrap();
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    assert_eq!(answer.original()["in_reply_to"], request);
    let callback = control(client).await.unwrap();
    assert_eq!(callback.kind(), "connection.offer");
    client
        .answer_connection_offer(
            &callback,
            serde_json::from_value(answer_for(&callback, &pcmu_capabilities())).unwrap(),
            &s,
        )
        .await
        .unwrap();
    handle_of(&answer, stream)
}

/// Wait for an operation to reach `state` through the public status read.
pub(crate) async fn wait_state(
    http: &mut CanonicalHttpClient,
    cid: &str,
    connection: Option<&str>,
    operation: &str,
    accept: &[&str],
    within: Duration,
) -> Value {
    let until = Instant::now() + within;
    loop {
        let record = http
            .operation_get(operation, scope(cid, connection, None))
            .await;
        if let Ok(record) = record {
            let value = serde_json::to_value(record).unwrap();
            if accept.contains(&value["state"].as_str().unwrap_or_default()) {
                return value;
            }
            assert!(
                Instant::now() < until,
                "{operation} did not reach {accept:?}: {value}"
            );
        } else {
            assert!(Instant::now() < until, "{operation}: {record:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Subscribe one connection to one remote stream, answering any re-offer
/// and following the original operation until it completes.
async fn subscribe(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    remote: &str,
) {
    select_remote(client, cid, connection, operation, remote, 1, true).await;
}

pub(crate) async fn select_remote(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    remote: &str,
    revision: u64,
    subscribe: bool,
) {
    let mut s = scope(cid, Some(connection), Some(operation));
    s.expected_revision = Some(revision);
    let (method, body) = if subscribe {
        (
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":remote}]}),
        )
    } else {
        ("stream.unsubscribe", json!({"strm_ids":[remote]}))
    };
    let mut reply_to = client.send_value(method, body, s.clone()).await.unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    let mut completed = false;
    loop {
        assert!(Instant::now() < until, "{operation} did not complete");
        let frame = control(client).await.unwrap();
        match frame.kind() {
            "connection.offer" => {
                client
                    .answer_connection_offer(
                        &frame,
                        serde_json::from_value(answer_for(&frame, &pcmu_capabilities())).unwrap(),
                        &s,
                    )
                    .await
                    .unwrap();
            }
            "operation.updated" => {
                assert_eq!(frame.original()["in_reply_to"], reply_to);
                let state = frame.original()["payload"]["state"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                assert!(
                    matches!(
                        state.as_str(),
                        "accepted" | "preparing" | "ready" | "committing" | "completed"
                    ),
                    "{operation}: {:?}",
                    frame.original()
                );
                completed = state == "completed";
            }
            "ack" => {
                assert_eq!(frame.original()["in_reply_to"], reply_to);
                if completed {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
                let read = CommandScope {
                    operation_id: None,
                    expected_revision: None,
                    ..s.clone()
                };
                reply_to = client
                    .send_value("operation.get", json!({"operation_id":operation}), read)
                    .await
                    .unwrap();
            }
            _ => panic!("{operation}: unexpected {:?}", frame.original()),
        }
    }
}

pub(crate) async fn http_as(f: &Fixture, credential: &str) -> CanonicalHttpClient {
    let mut config = canonical_http_config(f);
    config.credential = credential.into();
    CanonicalHttpClient::open(config).await.unwrap()
}

/// A two-party native PCMU call. The client identity speaks on `codec-target`
/// (the device that will be replaced); the peer identity is the retained
/// listener on `codec-source`.
pub(crate) struct Call {
    pub(crate) f: Fixture,
    pub(crate) cid: String,
    pub(crate) retained: CanonicalClient,
    pub(crate) retained_config: CanonicalClientConfig,
    pub(crate) retained_handle: u16,
    pub(crate) old: CanonicalClient,
    pub(crate) old_handle: u16,
    /// A separate SDK device of the retained identity for public reads.
    pub(crate) observer: CanonicalClientConfig,
}

pub(crate) async fn call() -> Call {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    super::canonical_native_connections::ready_endpoint_with_capabilities(&f, vec!["audio".into()])
        .await;
    let mut scope_all = Scope::collaboration(vec!["*".into()]);
    scope_all
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    let retained_config = super::canonical_native_connections::party_with_scope(
        &f,
        &f.peer.identity_id,
        99,
        vec!["audio".into()],
        scope_all,
    );
    let mut old = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut retained = CanonicalClient::open(retained_config.clone())
        .await
        .unwrap();
    let cid = session(&f, &mut old).await;
    let old_handle = offer_audio(
        &mut old,
        &cid,
        "codec-target-offer",
        "codec-target",
        "codec-monitor",
    )
    .await;
    let retained_handle = offer_audio(
        &mut retained,
        &cid,
        "codec-source-offer",
        "codec-source",
        "codec-voice",
    )
    .await;
    let mut http = http_as(&f, &f.client.credential).await;
    wait_state(
        &mut http,
        &cid,
        None,
        "codec-target-offer",
        &["completed"],
        Duration::from_secs(5),
    )
    .await;
    let mut http = http_as(&f, &retained_config.credential).await;
    wait_state(
        &mut http,
        &cid,
        None,
        "codec-source-offer",
        &["completed"],
        Duration::from_secs(5),
    )
    .await;
    subscribe(
        &mut old,
        &cid,
        "codec-target",
        "codec-select-voice",
        "codec-voice",
    )
    .await;
    subscribe(
        &mut retained,
        &cid,
        "codec-source",
        "codec-select-return",
        "codec-monitor",
    )
    .await;
    let observer = super::canonical_native_connections::party_with_scope(
        &f,
        &f.peer.identity_id,
        98,
        vec!["audio".into()],
        Scope::collaboration(vec!["*".into()]),
    );
    Call {
        f,
        cid,
        retained,
        retained_config,
        retained_handle,
        old,
        old_handle,
        observer,
    }
}

async fn session(f: &Fixture, client: &mut CanonicalClient) -> String {
    let caps = json!({"audio":["g.711-mu"]});
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation("replace-behaviour-room", input)
        .await
        .unwrap();
    let peer = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    client
        .session_command(Request {
            operation_id: "replace-behaviour-invite".into(),
            conversation_id: room.id.clone(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![peer],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: caps.clone(),
            },
        })
        .await
        .unwrap();
    let key = f
        .server
        .store
        .issue(
            &f.peer.identity_id,
            Scope::collaboration(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut peer = http_as(f, &key.token).await;
    peer.session_command(Request {
        operation_id: "replace-behaviour-accept".into(),
        conversation_id: room.id.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(0),
        action: Action::Accept { capabilities: caps },
    })
    .await
    .unwrap();
    room.id
}

/// The Session's current topology revision, read through the public SDK.
pub(crate) async fn topology_revision(call: &Call) -> u64 {
    let cid = &call.cid;
    let client =
        connect_client::sdk::Client::connect(call.observer.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
    let options = connect_client::sdk::RequestOptions::new(Duration::from_secs(10)).unwrap();
    let revision = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap())
        .refresh(options.clone())
        .await
        .unwrap()
        .topology_revision
        .get();
    let _ = client.close(options).await;
    revision
}

/// A controller credential for the replaced identity. `replace` controls
/// whether it carries the `connection.replace` operation.
pub(crate) async fn controller(
    f: &Fixture,
    replace: bool,
) -> (CanonicalHttpClient, connect_store::IssuedCredential) {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("operation.cancel".into());
    if replace {
        scope.operations.push("connection.replace".into());
    }
    let key = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    (http_as(f, &key.token).await, key)
}

/// The replacement device: same identity, its own endpoint and credential.
pub(crate) fn replacement_device(f: &Fixture, index: usize) -> (CanonicalClientConfig, String) {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    super::canonical_native_connections::provision_native_party(
        f,
        &f.client.identity_id,
        index,
        vec!["audio".into()],
        scope,
        chrono::Utc::now().timestamp() + 600,
    )
}

pub(crate) fn command(
    call: &Call,
    operation: &str,
    endpoint: &str,
    revision: u64,
) -> TransitionCommand {
    TransitionCommand {
        operation_id: operation.into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some("codec-target".into()),
        expected_revision: revision,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint.into()),
            candidate_connid: None,
            retained_connid: "codec-source".into(),
            video: None,
        },
        payload_extensions: Default::default(),
    }
}

pub(crate) fn pcmu(handle: u16, sequence: u32, ssrc: u32, started: Instant) -> Vec<u8> {
    pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: handle,
        seq: sequence,
        rtp: RtpMediaPayload {
            payload: vec![tag(ssrc); 160].into(),
            payload_type: 0,
            sequence_number: sequence as u16,
            timestamp: (started.elapsed().as_micros() * 8 / 1000) as u32,
            ssrc,
        },
    })
    .unwrap()
    .to_vec()
}

/// The server rewrites SSRCs, so each device marks its payload instead.
fn tag(ssrc: u32) -> u8 {
    match ssrc {
        OLD_SSRC => 0x11,
        NEW_SSRC => 0x22,
        RETAINED_SSRC => 0x33,
        _ => 0x7f,
    }
}
fn untag(payload: &[u8]) -> u32 {
    match payload.first() {
        Some(0x11) => OLD_SSRC,
        Some(0x22) => NEW_SSRC,
        Some(0x33) => RETAINED_SSRC,
        _ => 0,
    }
}

/// Arrival times per marked device at one listener.
#[derive(Clone, Default)]
pub(crate) struct Heard(pub(crate) Arc<Mutex<Vec<(Instant, u32)>>>);
impl Heard {
    pub(crate) fn of(&self, ssrc: u32) -> Vec<Instant> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| *s == ssrc)
            .map(|(t, _)| *t)
            .collect()
    }
    pub(crate) fn counts(&self) -> std::collections::BTreeMap<String, usize> {
        let mut counts = std::collections::BTreeMap::new();
        for (_, ssrc) in self.0.lock().unwrap().iter() {
            *counts.entry(format!("{ssrc:#x}")).or_insert(0) += 1;
        }
        counts
    }
    pub(crate) fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
    /// Gap between the last packet of `from` heard before the first packet of
    /// `to`, and that first packet.
    pub(crate) fn transition(&self, from: u32, to: u32) -> Option<Duration> {
        let all = self.0.lock().unwrap().clone();
        let first = all.iter().find(|(_, s)| *s == to)?.0;
        let last = all
            .iter()
            .filter(|(t, s)| *s == from && *t <= first)
            .map(|(t, _)| *t)
            .max()?;
        Some(first.saturating_duration_since(last))
    }
    pub(crate) fn max_gap(&self, ssrc: u32) -> Duration {
        self.of(ssrc)
            .windows(2)
            .map(|w| w[1].saturating_duration_since(w[0]))
            .max()
            .unwrap_or_default()
    }
}

/// Record every RTP arrival on this device's raw reader until dropped.
pub(crate) fn listen(client: &CanonicalClient) -> (Heard, tokio::task::JoinHandle<()>) {
    let heard = Heard::default();
    let mut reader = client.claim_native_datagrams().unwrap();
    let sink = heard.clone();
    let task = tokio::spawn(async move {
        loop {
            let bytes = match reader.receive().await {
                Ok(bytes) => bytes,
                Err(ClientError::Timeout) => continue,
                Err(_) => return,
            };
            if let Ok(ObservedNativeMediaDatagram::Rtp(packet)) =
                observe_native_media_datagram(&bytes)
            {
                let p = packet.rtp.into_packet();
                sink.0
                    .lock()
                    .unwrap()
                    .push((Instant::now(), untag(&p.payload)));
            }
        }
    });
    (heard, task)
}

/// Send 20 ms PCMU from each `(client, handle, ssrc)` until `stop` resolves.
pub(crate) async fn speak<T>(
    speakers: &[(&CanonicalClient, u16, u32)],
    stop: impl std::future::Future<Output = T>,
) -> T {
    let started = Instant::now();
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sequence = 1u32;
    tokio::pin!(stop);
    loop {
        tokio::select! {
            value = &mut stop => return value,
            _ = tick.tick() => {
                sequence = sequence.wrapping_add(1);
                for (client, handle, ssrc) in speakers {
                    // A fenced or retired sender may refuse; the listener decides.
                    let _ = client.send_native_media_datagram(&pcmu(*handle, sequence, *ssrc, started));
                }
            }
        }
    }
}

/// Where a live replace stands for the replacement device.
pub(crate) struct Prepared {
    pub(crate) device: CanonicalClient,
    pub(crate) handle: u16,
    pub(crate) connection: String,
    pub(crate) readiness: connect_client::canonical::NativeReplacementReadiness,
    decoder: audio::Decoder,
}

/// Submit the replace and drive the replacement device through allocation
/// and media negotiation. The replace is still preparing on return.
pub(crate) async fn prepare(
    controller: &mut CanonicalHttpClient,
    device: CanonicalClientConfig,
    command: &TransitionCommand,
) -> (rvoip_uctp::v2::payloads::OperationUpdated, Prepared) {
    let root = controller.transition(command.clone()).await.unwrap();
    let mut device = CanonicalClient::open(device).await.unwrap();
    let offer = json!({"substrate":"quic","capabilities":pcmu_capabilities(),"streams_offered":[{"id":"replacement-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    // The replace reserves its target asynchronously; allocation is refused
    // until it has, and is safe to retry under the same original.
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        match device
            .allocate_native_replacement_target(
                command,
                &root,
                serde_json::from_value(offer.clone()).unwrap(),
            )
            .await
        {
            Ok(_) => break,
            Err(error) => {
                assert!(Instant::now() < until, "allocation refused: {error:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    let (request, s) = device
        .begin_native_replacement_media(command, &root, serde_json::from_value(offer).unwrap())
        .await
        .unwrap();
    let answer = control(&mut device).await.unwrap();
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    assert_eq!(answer.original()["in_reply_to"], request);
    let handle = handle_of(&answer, "replacement-voice");
    let callback = control(&mut device).await.unwrap();
    assert_eq!(callback.kind(), "connection.offer");
    let response = device.native_replacement_answer(&callback).unwrap();
    device
        .answer_connection_offer(&callback, response, &s)
        .await
        .unwrap();
    let readiness = device.native_replacement_readiness().unwrap();
    let selected = callback.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["strm_id"] == readiness.audio().stream_id)
        .unwrap()["codec"]
        .clone();
    let decoder = audio::Decoder::selected(&selected).unwrap();
    (
        root,
        Prepared {
            device,
            handle,
            connection: s.connection_id.clone().unwrap(),
            readiness,
            decoder,
        },
    )
}

/// The replacement device decodes the retained speaker's private audio (the
/// retained device must be speaking) and submits its decoded readiness.
pub(crate) async fn confirm(prepared: &mut Prepared) {
    let until = Instant::now() + Duration::from_secs(10);
    let input = prepared.decoder.encoded_silence().unwrap();
    let started = Instant::now();
    let mut sequence = 1u32;
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    while !prepared.decoder.usable() {
        assert!(Instant::now() < until, "no private audio before readiness");
        tokio::select! {
            _ = tick.tick() => {
                sequence += 1;
                let packet = pack_rtp_datagram(&RtpDatagram {
                    flags: 0, stream_local_id: prepared.handle, seq: sequence,
                    rtp: RtpMediaPayload { payload: input.clone().into(),
                        payload_type: prepared.readiness.audio().payload_type,
                        sequence_number: sequence as u16,
                        timestamp: (started.elapsed().as_micros() * 8 / 1000) as u32,
                        ssrc: NEW_SSRC },
                }).unwrap();
                let _ = prepared.device.send_native_media_datagram(&packet);
            }
            received = prepared.device.receive_native_media_datagram() => {
                let Ok(bytes) = received else { continue };
                let Ok(ObservedNativeMediaDatagram::Rtp(packet)) = observe_native_media_datagram(&bytes) else { continue };
                if packet.stream_local_id != prepared.readiness.audio().stream_local_id { continue; }
                let p = packet.rtp.into_packet();
                let _ = prepared.decoder.decode(p.header.ssrc, p.header.sequence_number, p.header.timestamp, &p.payload);
            }
        }
    }
    let ready = prepared
        .readiness
        .with_decoded(prepared.decoder.samples(), None)
        .unwrap();
    for _ in 0..8 {
        match prepared
            .device
            .confirm_native_replacement_ready(&ready)
            .await
        {
            Ok(_) => return,
            Err(ClientError::Application(problem))
                if matches!(
                    problem.code.as_str(),
                    "authority-busy" | "storage-unavailable"
                ) =>
            {
                tokio::time::sleep(Duration::from_millis(50)).await
            }
            Err(error) => panic!("decoded readiness refused: {error:?}"),
        }
    }
    panic!("decoded readiness stayed busy");
}
