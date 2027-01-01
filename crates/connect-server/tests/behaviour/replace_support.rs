//! Shared native call set-up for the `connection.replace` behaviour tests.
//!
//! Public clients submit every command and read every result. Installation
//! notifications only wake scoped HTTP reads. The tests keep the original
//! media and replay assertions independent of the underlying storage.
use super::*;
use connect_client::canonical::{CanonicalClient, CanonicalHttpClient, CommandScope};
use connect_client::session_control::{Action, Request};
use connect_client::ClientError;
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};
use connect_store::{StoreChange, StoreChangeSignal};
use rvoip_uctp::substrate::{
    observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
    RtpMediaPayload,
};
use rvoip_uctp::v2::Envelope;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio::time::{timeout_at, Instant};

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

/// The same, for a device with a camera.
fn camera_capabilities() -> Value {
    let mut all = pcmu_capabilities();
    all["video_codecs"] = json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
    all
}

/// Skip asynchronous hints and lifecycle notices; return the next reply.
pub(crate) async fn control(client: &mut CanonicalClient) -> connect_client::Result<Envelope> {
    control_or_wake(client, None).await
}

async fn control_or_wake(
    client: &mut CanonicalClient,
    operation: Option<&str>,
) -> connect_client::Result<Envelope> {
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
        if hint
            && operation.is_some_and(|id| {
                frame.scope(rvoip_uctp::v2::Scope::Operation) == Some(id)
                    && frame.original()["payload"]["operation_id"] == id
            })
        {
            return Ok(frame);
        }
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

pub(crate) fn answer_for(callback: &Envelope, capabilities: &Value) -> Value {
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
    offer_streams(client, cid, operation, connection, stream, None)
        .await
        .0
}

/// Offers the voice and, when named, a camera. Answers with both handles.
async fn offer_streams(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
    stream: &str,
    camera: Option<&str>,
) -> (u16, Option<u16>) {
    let mut s = scope(cid, Some(connection), Some(operation));
    s.expected_revision = Some(0);
    let mut streams = vec![
        json!({"id":stream,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}),
    ];
    let capabilities = match camera {
        Some(camera) => {
            streams.push(json!({"id":camera,"kind":"video","direction":"sendonly","codec_preferences":["vp8"]}));
            camera_capabilities()
        }
        None => pcmu_capabilities(),
    };
    let offer = json!({"substrate":"quic","capabilities":capabilities,"streams_offered":streams});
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
            serde_json::from_value(answer_for(&callback, &capabilities)).unwrap(),
            &s,
        )
        .await
        .unwrap();
    let seen = camera.map(|camera| handle_of(&answer, camera));
    (handle_of(&answer, stream), seen)
}

// The HTTP endpoint has no push stream. Retain one installation wake for
// the addressed operation. Only an authorized HTTP reply proves its state.
struct Signal {
    owner: String,
    operation: String,
    preparation: bool,
    sender: mpsc::Sender<String>,
}

impl StoreChangeSignal for Signal {
    fn changed(&self, change: &StoreChange) {
        let StoreChange::Operation(row) = change else {
            return;
        };
        if row.owner_id == self.owner
            && row.operation_id == self.operation
            && ((self.preparation && row.state == "preparing" && row.progress)
                || matches!(
                    row.state.as_str(),
                    "completed" | "failed" | "cancelled" | "unknown"
                ))
        {
            let _ = self.sender.try_send(row.record_id.clone());
        }
    }
}

struct Wake {
    _signal: Arc<dyn StoreChangeSignal>,
    receiver: mpsc::Receiver<String>,
}

impl Wake {
    fn arm(f: &Fixture, owner: &str, operation: &str, preparation: bool) -> Self {
        let (sender, receiver) = mpsc::channel(1);
        let signal: Arc<dyn StoreChangeSignal> = Arc::new(Signal {
            owner: owner.to_owned(),
            operation: operation.to_owned(),
            preparation,
            sender,
        });
        f.server.store.register_store_changes(&signal).unwrap();
        Self {
            _signal: signal,
            receiver,
        }
    }

    async fn before(&mut self, until: Instant) -> Option<String> {
        timeout_at(until, self.receiver.recv())
            .await
            .ok()
            .map(|value| value.expect("operation wake channel closed"))
    }
}

/// Read once after arming, on the matching wake, and at the actual deadline
/// if a wake was lost or the first observation was inconclusive.
pub(crate) async fn wait_state(
    source: (&Fixture, &str),
    http: &mut CanonicalHttpClient,
    cid: &str,
    connection: Option<&str>,
    operation: &str,
    accept: &[&str],
    within: Duration,
) -> Value {
    let until = Instant::now() + within;
    let mut wake = Wake::arm(source.0, source.1, operation, false);
    let mut notified = None;
    let mut final_read = false;
    loop {
        let result = http
            .operation_get(operation, scope(cid, connection, None))
            .await;
        match result {
            Ok(record) => {
                let value = serde_json::to_value(record).unwrap();
                if let Some(id) = &notified {
                    assert_eq!(value["record_id"].as_str(), Some(String::as_str(id)));
                }
                if accept.contains(&value["state"].as_str().unwrap_or_default()) {
                    return value;
                }
                assert!(!final_read, "{operation} did not reach {accept:?}: {value}");
            }
            Err(error) => assert!(!final_read, "{operation}: {error:?}"),
        }
        if notified.is_some() {
            tokio::time::sleep_until(until).await;
            final_read = true;
        } else {
            notified = wake.before(until).await;
            final_read = notified.is_none();
        }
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
    let capabilities = pcmu_capabilities();
    select_with(
        client,
        cid,
        (connection, operation, remote),
        revision,
        subscribe,
        &capabilities,
    )
    .await;
}

async fn select_with(
    client: &mut CanonicalClient,
    cid: &str,
    (connection, operation, remote): (&str, &str, &str),
    revision: u64,
    subscribe: bool,
    capabilities: &Value,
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
    let mut reply_to = Some(client.send_value(method, body, s.clone()).await.unwrap());
    let until = Instant::now() + Duration::from_secs(10);
    let mut completed = false;
    // The first signed Get arms this route. Retain a wake racing its ACK.
    // Keep answering parameter offers while the operation is outstanding.
    let mut read_due = true;
    loop {
        assert!(Instant::now() < until, "{operation} did not complete");
        if reply_to.is_none() && read_due {
            read_due = false;
            let read = scope(cid, Some(connection), None);
            reply_to = Some(
                client
                    .send_value("operation.get", json!({"operation_id":operation}), read)
                    .await
                    .unwrap(),
            );
        }
        // A deadline ends the test. Never resume a partially read stream.
        let frame = timeout_at(until, control_or_wake(client, Some(operation)))
            .await
            .expect("stream selection deadline")
            .unwrap();
        match frame.kind() {
            "connection.offer" => {
                client
                    .answer_connection_offer(
                        &frame,
                        serde_json::from_value(answer_for(&frame, capabilities)).unwrap(),
                        &s,
                    )
                    .await
                    .unwrap();
            }
            "operation.updated" if frame.scope(rvoip_uctp::v2::Scope::Reply).is_none() => {
                assert_eq!(frame.original()["operation_id"], operation);
                assert_eq!(frame.original()["payload"]["operation_id"], operation);
                read_due = true;
            }
            "operation.updated" => {
                assert_eq!(
                    frame.original()["in_reply_to"],
                    reply_to.as_deref().unwrap()
                );
                assert_eq!(frame.original()["payload"]["operation_id"], operation);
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
                assert_eq!(frame.original()["in_reply_to"], reply_to.take().unwrap());
                if completed {
                    return;
                }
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
    pub(crate) audio_epoch: Instant,
    pub(crate) f: Fixture,
    pub(crate) cid: String,
    pub(crate) retained: CanonicalClient,
    pub(crate) retained_config: CanonicalClientConfig,
    pub(crate) retained_handle: u16,
    pub(crate) old: CanonicalClient,
    pub(crate) old_handle: u16,
    /// A separate SDK device of the retained identity for public reads.
    pub(crate) observer: CanonicalClientConfig,
    /// The Participant IDs of the client identity and of the peer identity.
    #[allow(dead_code)]
    pub(crate) owner_participant: String,
    #[allow(dead_code)]
    pub(crate) peer_participant: String,
}

pub(crate) async fn call() -> Call {
    call_with(&[]).await
}

/// The same call, in which both people have these permissions as well.
pub(crate) async fn call_with(extra: &[&str]) -> Call {
    call_of(extra, false).await.0
}

/// The picture handles of the two people of a call with cameras.
#[allow(dead_code)]
pub(crate) struct Cameras {
    pub(crate) old: u16,
    pub(crate) retained: u16,
}

/// The same call, in which both people also show and see a picture.
#[allow(dead_code)]
pub(crate) async fn call_with_cameras() -> (Call, Cameras) {
    let (call, cameras) = call_of(&[], true).await;
    (call, cameras.unwrap())
}

/// One VP8 picture packet on `handle`. Its payload starts with [`PICTURE`].
#[allow(dead_code)]
pub(crate) fn picture(handle: u16, sequence: u16) -> Vec<u8> {
    const FRAME: &[u8] = include_bytes!("../fixtures/gate6-vp8-black-640x360.vp8");
    let mut rtp = vec![0x80, 0x80 | 96];
    rtp.extend_from_slice(&sequence.to_be_bytes());
    rtp.extend_from_slice(&(u32::from(sequence) * 9000).to_be_bytes());
    rtp.extend_from_slice(&0x6476_7001u32.to_be_bytes());
    rtp.push(PICTURE);
    rtp.extend_from_slice(FRAME);
    rvoip_uctp::substrate::pack(&rvoip_uctp::substrate::MediaDatagram {
        flags: 0,
        stream_local_id: handle,
        seq: u32::from(sequence),
        payload: rtp.into(),
    })
    .to_vec()
}
/// The first payload byte of every picture packet.
#[allow(dead_code)]
pub(crate) const PICTURE: u8 = 0x10;

/// Sends a picture from each `(client, handle)` every 40 ms, for ever. A
/// refused send is no failure: whether a picture arrives is what tests ask.
#[allow(dead_code)]
pub(crate) async fn show(cameras: &[(&CanonicalClient, u16)]) {
    let mut sequence = 0u16;
    loop {
        for (client, handle) in cameras {
            let _ = client.send_native_media_datagram(&picture(*handle, sequence));
        }
        sequence = sequence.wrapping_add(1);
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

async fn call_of(extra: &[&str], cameras: bool) -> (Call, Option<Cameras>) {
    call_watched(extra, cameras, |_, _| {}).await
}

/// The call of `call_of`. `created` is told the conversation and the sign-in
/// of one of its two people as soon as the Session exists, before anybody
/// has offered media.
pub(crate) async fn call_watched(
    extra: &[&str],
    cameras: bool,
    created: impl FnOnce(&str, &CanonicalClientConfig),
) -> (Call, Option<Cameras>) {
    let media = || -> Vec<String> {
        let video = cameras.then(|| "video".to_owned());
        std::iter::once("audio".to_owned()).chain(video).collect()
    };
    let f = Fixture::with_extra_scopes("EdDSA", 16, true, true, true, extra).await;
    super::canonical_native_connections::ready_endpoint_with_capabilities(&f, media()).await;
    let mut scope_all = Scope::collaboration(vec!["*".into()]);
    scope_all
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    scope_all
        .operations
        .extend(extra.iter().map(|name| (*name).to_owned()));
    let retained_config = super::canonical_native_connections::party_with_scope(
        &f,
        &f.peer.identity_id,
        99,
        media(),
        scope_all,
    );
    let mut old = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut retained = CanonicalClient::open(retained_config.clone())
        .await
        .unwrap();
    let (cid, owner_id, peer_id) = session(&f, &mut old, &mut retained, cameras).await;
    created(&cid, &retained_config);
    let (old_handle, old_camera) = offer_streams(
        &mut old,
        &cid,
        "codec-target-offer",
        "codec-target",
        "codec-monitor",
        cameras.then_some("codec-monitor-picture"),
    )
    .await;
    let (retained_handle, retained_camera) = offer_streams(
        &mut retained,
        &cid,
        "codec-source-offer",
        "codec-source",
        "codec-voice",
        cameras.then_some("codec-voice-picture"),
    )
    .await;
    let mut http = http_as(&f, &f.client.credential).await;
    wait_state(
        (&f, &f.client.identity_id),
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
        (&f, &f.peer.identity_id),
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
    if cameras {
        let all = camera_capabilities();
        let see = ("codec-target", "codec-see-picture", "codec-voice-picture");
        select_with(&mut old, &cid, see, 2, true, &all).await;
        let see = ("codec-source", "codec-see-return", "codec-monitor-picture");
        select_with(&mut retained, &cid, see, 2, true, &all).await;
    }
    let shown = [old_camera, retained_camera];
    // ORCH-REPLACE/begin requires a started Session. Negotiation and
    // subscription receipts alone do not establish public media flow.
    let audio_epoch = Instant::now();
    let until = audio_epoch + Duration::from_secs(5);
    timeout_at(until, async {
        speak(
            audio_epoch,
            &[
                (&old, old_handle, OLD_SSRC),
                (&retained, retained_handle, RETAINED_SSRC),
            ],
            async {
                let heard = async {
                    tokio::join!(
                        marked_audio(&old, RETAINED_SSRC),
                        marked_audio(&retained, OLD_SSRC),
                    );
                };
                // With cameras, both pictures flow for a while as well.
                let [Some(one), Some(other)] = shown else {
                    return heard.await;
                };
                let seen = async {
                    tokio::join!(heard, tokio::time::sleep(Duration::from_millis(600)));
                };
                let cameras = [(&old, one), (&retained, other)];
                tokio::select! {
                    () = seen => {}
                    () = show(&cameras) => {}
                }
            },
        )
        .await;
        loop {
            let frame = old.receive().await.unwrap();
            if frame.kind() == "session.started" {
                let wire = frame.original();
                assert_eq!(wire["cid"], cid);
                assert_eq!(wire["sid"], SESSION);
                for field in ["in_reply_to", "operation_id", "connid"] {
                    assert!(wire.get(field).is_none());
                }
                let active = wire["payload"]["active_connections"].as_array().unwrap();
                let present = wire["payload"]["participants_present"].as_array().unwrap();
                assert_eq!(active.len(), 2);
                assert_eq!(present.len(), 2);
                for (id, participant) in [("codec-target", &owner_id), ("codec-source", &peer_id)] {
                    assert!(present
                        .iter()
                        .any(|p| p.as_str() == Some(participant.as_str())));
                    assert!(active.iter().any(|c| c["connid"] == id
                        && c["participant_id"] == participant.as_str()
                        && c["transport"] == "quic"));
                }
                break;
            }
            assert!(
                matches!(
                    frame.kind(),
                    "session.participant.joined"
                        | "connection.ready"
                        | "stream.opened"
                        | "connection.quality"
                        | "operation.updated"
                ),
                "unexpected control before Session start: {}",
                frame.kind()
            );
        }
    })
    .await
    .expect("the two public senders must establish a signed Session before replacement");
    let observer = super::canonical_native_connections::party_with_scope(
        &f,
        &f.peer.identity_id,
        98,
        vec!["audio".into()],
        Scope::collaboration(vec!["*".into()]),
    );
    let call = Call {
        audio_epoch,
        f,
        cid,
        retained,
        retained_config,
        retained_handle,
        old,
        old_handle,
        observer,
        owner_participant: owner_id.clone(),
        peer_participant: peer_id.clone(),
    };
    let cameras = old_camera.zip(retained_camera);
    (
        call,
        cameras.map(|(old, retained)| Cameras { old, retained }),
    )
}

async fn session(
    f: &Fixture,
    client: &mut CanonicalClient,
    retained: &mut CanonicalClient,
    cameras: bool,
) -> (String, String, String) {
    const INVITE: &str = "replace-behaviour-invite";
    let (caps, medium) = if cameras {
        (json!({"audio":["g.711-mu"],"video":["vp8"]}), "voice+video")
    } else {
        (json!({"audio":["g.711-mu"]}), "voice")
    };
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
    let owner = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.client.identity_id)
        .unwrap();
    // Provision the HTTP identity before the signed invitation holds its
    // delivery grant. The retained device must actually see this invitation.
    let key = f
        .server
        .store
        .issue(
            &f.peer.identity_id,
            Scope::collaboration(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut http = http_as(f, &key.token).await;
    // Keep the signed envelope ID as well as its logical ID. The HTTP
    // decision is relayed to this exact caller on its existing stream.
    let sent = client
        .request_value(
            "session.invite",
            json!({"to":[peer],"medium":medium,"intent":"conference","capabilities_offer":caps}),
            scope(&room.id, None, Some(INVITE)),
        )
        .await
        .unwrap();
    sent.ack().unwrap();
    assert_eq!(sent.frames.len(), 2);
    let rvoip_uctp::v2::Payload::OperationUpdated(update) = sent.frames[0].payload() else {
        panic!("expected the signed invitation receipt");
    };
    assert_eq!(update.operation_id.as_str(), INVITE);
    assert_eq!(update.command_type.as_deref(), Some("session.invite"));
    assert_eq!(serde_json::to_value(update.state).unwrap(), "completed");
    assert!(update.problem.is_none());
    let connect_protocol::Outcome::SessionControl(receipt) =
        serde_json::from_value(update.result.clone().unwrap()).unwrap()
    else {
        panic!("expected the invitation's Session receipt");
    };
    assert_eq!(receipt.operation_id, INVITE);
    assert_eq!(receipt.action, "session.invite");
    assert_eq!(receipt.session.id, SESSION);
    assert_eq!(receipt.session.conversation_id, room.id);
    assert_eq!(receipt.session.topology_revision, 0);

    let incoming = retained.receive_session_invitation().await.unwrap();
    assert_eq!(incoming.original()["cid"], room.id);
    assert_eq!(incoming.original()["sid"], SESSION);
    assert_eq!(incoming.original()["payload"]["from"], owner.participant_id);
    assert_eq!(incoming.original()["payload"]["to"], json!([peer]));
    assert_eq!(incoming.original()["payload"]["capabilities_offer"], caps);
    http.session_command(Request {
        operation_id: "replace-behaviour-accept".into(),
        conversation_id: room.id.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(0),
        action: Action::Accept {
            capabilities: caps.clone(),
        },
    })
    .await
    .unwrap();
    let relay = control(client).await.unwrap();
    assert_eq!(relay.kind(), "session.accept");
    let frame = relay.original();
    assert_eq!(frame["in_reply_to"], sent.request_id);
    assert_eq!(frame["operation_id"], INVITE);
    assert_eq!(frame["cid"], room.id);
    assert_eq!(frame["sid"], SESSION);
    assert_eq!(frame["payload"]["by"], peer);
    assert_eq!(frame["payload"]["capabilities_answer"], caps);
    (room.id, owner.participant_id.clone(), peer)
}

/// The Session's current topology revision, read through the public SDK.
pub(crate) async fn topology_revision(call: &Call) -> u64 {
    session_now(call).await.topology_revision.get()
}

/// The Session as an observer reads it now.
pub(crate) async fn session_now(call: &Call) -> connect_client::sdk::SessionSnapshot {
    let cid = &call.cid;
    let client =
        connect_client::sdk::Client::connect(call.observer.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
    let options = connect_client::sdk::RequestOptions::new(Duration::from_secs(10)).unwrap();
    let snapshot = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap())
        .refresh(options.clone())
        .await
        .unwrap();
    let _ = client.close(options).await;
    snapshot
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

const AUDIO_FRAME: Duration = Duration::from_millis(20);
const PCMU_FRAME_SAMPLES: u32 = 160;

/// Every sender uses the same 20 ms grid across preparation and cutover.
/// A late tick emits only the current slot. Scheduler jitter inside a slot
/// cannot change its RTP timestamp, and missed slots remain visible gaps.
struct AudioClock {
    epoch: Instant,
    next: Instant,
}
impl AudioClock {
    fn slot(epoch: Instant, at: Instant) -> u32 {
        (at.duration_since(epoch).as_millis() / AUDIO_FRAME.as_millis()) as u32
    }

    fn new(epoch: Instant) -> Self {
        let current = Self::slot(epoch, Instant::now());
        Self {
            epoch,
            next: epoch + AUDIO_FRAME * (current + 1),
        }
    }

    async fn tick(&mut self) -> u32 {
        tokio::time::sleep_until(self.next).await;
        let current = Self::slot(self.epoch, Instant::now());
        self.next = self.epoch + AUDIO_FRAME * (current + 1);
        current
    }
}

fn pcmu(handle: u16, sequence: u32, ssrc: u32) -> Vec<u8> {
    pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: handle,
        seq: sequence,
        rtp: RtpMediaPayload {
            payload: vec![tag(ssrc); PCMU_FRAME_SAMPLES as usize].into(),
            payload_type: 0,
            sequence_number: sequence as u16,
            timestamp: sequence.wrapping_mul(PCMU_FRAME_SAMPLES),
            ssrc,
        },
    })
    .unwrap()
    .to_vec()
}

#[test]
fn pcmu_jitter_preserves_decode_continuity_but_a_missed_slot_resets_it() {
    let epoch = Instant::now();
    let mut decoder = audio::Decoder::selected(&json!({
        "name": "pcmu",
        "params": {"sample_rate": 8000, "channels": 1, "payload_type": 0}
    }))
    .unwrap();
    for (millis, samples) in [(21, 160), (48, 320), (62, 480), (103, 160)] {
        let slot = AudioClock::slot(epoch, epoch + Duration::from_millis(millis));
        let bytes = pcmu(1, slot, RETAINED_SSRC);
        let ObservedNativeMediaDatagram::Rtp(packet) =
            observe_native_media_datagram(&bytes).unwrap()
        else {
            panic!("expected PCMU packet");
        };
        let frame = packet.rtp.into_packet();
        let header = &frame.header;
        assert_eq!(header.timestamp, slot * 160);
        assert!(decoder
            .decode(
                header.ssrc,
                header.sequence_number,
                header.timestamp,
                &frame.payload
            )
            .unwrap());
        assert_eq!(decoder.samples(), samples);
        assert_eq!(decoder.usable(), samples == 480);
    }
    assert!(decoder.continuity().unwrap().reset.timestamp_discontinuity);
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

async fn marked_audio(client: &CanonicalClient, expected: u32) {
    let mut reader = client.claim_native_datagrams().unwrap();
    let mut packets = 0;
    while packets < 3 {
        let bytes = reader.receive().await.unwrap();
        if let Ok(ObservedNativeMediaDatagram::Rtp(packet)) = observe_native_media_datagram(&bytes)
        {
            if untag(&packet.rtp.into_packet().payload) == expected {
                packets += 1;
            }
        }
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
    epoch: Instant,
    speakers: &[(&CanonicalClient, u16, u32)],
    stop: impl std::future::Future<Output = T>,
) -> T {
    let mut clock = AudioClock::new(epoch);
    tokio::pin!(stop);
    loop {
        tokio::select! {
            value = &mut stop => return value,
            sequence = clock.tick() => {
                for (client, handle, ssrc) in speakers {
                    match client.send_native_media_datagram(&pcmu(*handle, sequence, *ssrc)) {
                        Ok(()) => {}
                        // Only the replaced sender may be fenced after the cut.
                        Err(ClientError::Transport | ClientError::Authentication |
                            ClientError::Cancelled | ClientError::MediaEnded) if *ssrc == OLD_SSRC => {}
                        Err(error) => panic!("public PCMU send failed for {ssrc:#x} at slot {sequence}: {error:?}"),
                    }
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
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    device: CanonicalClientConfig,
    command: &TransitionCommand,
) -> (rvoip_uctp::v2::payloads::OperationUpdated, Prepared) {
    let mut prepared = Wake::arm(f, &f.client.identity_id, &command.operation_id, true);
    let root = controller.transition(command.clone()).await.unwrap();
    let mut device = CanonicalClient::open(device).await.unwrap();
    let offer = json!({"substrate":"quic","capabilities":pcmu_capabilities(),"streams_offered":[{"id":"replacement-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    // Arm before submission. Require the exact public preparation marker
    // before the single target allocation, even after a lost notification.
    let until = Instant::now() + Duration::from_secs(10);
    if let Some(id) = prepared.before(until).await {
        assert_eq!(root.record_id.as_ref().unwrap().as_str(), id);
    }
    let observation = controller
        .request_value(
            "operation.get",
            json!({"operation_id":command.operation_id}),
            scope(
                &command.conversation_id,
                command.connection_id.as_deref(),
                None,
            ),
        )
        .await
        .unwrap();
    observation.ack().unwrap();
    assert_eq!(observation.frames.len(), 2);
    let update = &observation.frames[0];
    assert_eq!(update.kind(), "operation.updated");
    let value = &update.original()["payload"];
    assert_eq!(value["operation_id"], command.operation_id);
    assert_eq!(
        value["record_id"],
        root.record_id.as_ref().unwrap().as_str()
    );
    assert_eq!(value["state"], "preparing");
    assert_eq!(value["native_replacement_prepared"], true);
    device
        .allocate_native_replacement_target(
            command,
            &root,
            serde_json::from_value(offer.clone()).unwrap(),
        )
        .await
        .unwrap();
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

/// Decode the isolated PCMU probe and return its largest outer sequence
/// for comparison with the original's signed activation floor.
pub(crate) async fn confirm(prepared: &mut Prepared, epoch: Instant) -> u32 {
    let (ready, highest) = decode_until_ready(prepared, epoch).await;
    // No public wake signals the release of a busy authority reader. Keep
    // one last submission at the previous retry horizon, using the identical
    // readiness proof. Transport uncertainty must never trigger a retry.
    let retry_at = Instant::now() + Duration::from_millis(350);
    match prepared
        .device
        .confirm_native_replacement_ready(&ready)
        .await
    {
        Ok(_) => {}
        Err(ClientError::Application(problem))
            if matches!(
                problem.code.as_str(),
                "authority-busy" | "storage-unavailable"
            ) =>
        {
            tokio::time::sleep_until(retry_at).await;
            prepared
                .device
                .confirm_native_replacement_ready(&ready)
                .await
                .unwrap();
        }
        Err(error) => panic!("decoded readiness refused: {error:?}"),
    }
    highest
}

/// The first half of `confirm`: decode the isolated probe until the new
/// device can say it is ready, and return what it would say. Nothing is sent
/// to the server about readiness here.
pub(crate) async fn decode_until_ready(
    prepared: &mut Prepared,
    epoch: Instant,
) -> (connect_client::canonical::NativeReplacementReady, u32) {
    let until = Instant::now() + Duration::from_secs(10);
    let input = prepared.decoder.encoded_silence().unwrap();
    let mut clock = AudioClock::new(epoch);
    let samples_per_frame = prepared.decoder.rate() / 50;
    let audio = prepared.readiness.audio();
    assert_eq!(audio.stream_local_id, prepared.handle);
    assert_eq!(audio.payload_type, 0);
    let mut highest = None::<u32>;
    let (mut sent, mut received, mut matching, mut decoded, mut resets) = (0, 0, 0, 0, 0);
    while !prepared.decoder.usable() {
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(until) => {
                panic!(
                    "private audio readiness deadline: sent={sent} datagrams={received} matching_rtp={matching} decoded={decoded} resets={resets} samples={} last={:?}",
                    prepared.decoder.samples(), prepared.decoder.continuity()
                );
            }
            sequence = clock.tick() => {
                let packet = pack_rtp_datagram(&RtpDatagram {
                    flags: 0, stream_local_id: prepared.handle, seq: sequence,
                    rtp: RtpMediaPayload { payload: input.clone().into(),
                        payload_type: audio.payload_type,
                        sequence_number: sequence as u16,
                        timestamp: sequence.wrapping_mul(samples_per_frame),
                        ssrc: NEW_SSRC },
                }).unwrap();
                prepared.device.send_native_media_datagram(&packet)
                    .expect("private preparation audio submission");
                sent += 1;
            }
            datagram = prepared.device.receive_native_media_datagram() => {
                let bytes = datagram.expect("private preparation datagram reception");
                received += 1;
                let ObservedNativeMediaDatagram::Rtp(packet) =
                    observe_native_media_datagram(&bytes).expect("malformed private media datagram")
                else { continue };
                if packet.stream_local_id != audio.stream_local_id { continue; }
                matching += 1;
                let p = packet.rtp.into_packet();
                assert_eq!(p.header.payload_type, audio.payload_type);
                assert!(
                    p.payload.iter().all(|byte| matches!(*byte, 0xff | 0x7f)),
                    "non-neutral audio in isolated PCMU preparation"
                );
                if prepared.decoder.decode(p.header.ssrc, p.header.sequence_number, p.header.timestamp, &p.payload)
                    .expect("private preparation audio decode")
                {
                    highest = Some(highest.map_or(packet.seq, |previous| previous.max(packet.seq)));
                    decoded += 1;
                    if prepared.decoder.continuity().is_some_and(|frame| frame.reset.any()) {
                        resets += 1;
                    }
                }
            }
        }
    }
    let ready = prepared
        .readiness
        .with_decoded(prepared.decoder.samples(), None)
        .unwrap();
    (
        ready,
        highest.expect("readiness without decoded private audio"),
    )
}
