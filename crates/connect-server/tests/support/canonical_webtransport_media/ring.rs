//! A WebTransport call with four people moves to another device twice. Each
//! person hears and sees the one before them, as in the release gate: the
//! person whom the move names has never heard or seen the one who moves.
//! Some rooms use video feedback, as the browser and Node SDKs do. Their
//! devices hold a picture back until the server's signed notice says where it
//! begins, and drop it after 200 ms.
use super::*;
#[path = "../canonical_native_connections/consultation/groups/replacement/decoded_readiness/video.rs"]
mod paint;
use connect_client::{
    canonical::CanonicalHttpClient,
    session_control::{Action, Request},
};
use connect_protocol::{
    replacement_video::{ReplacementVideo, ReplacementVideoStream},
    transitions::{
        EffectState, OperationRecord, OperationState, TransitionCommand, TransitionIntent,
    },
};
use rvoip_uctp::substrate::{
    observe_rtp_datagram, observe_video_epoch_datagram, observe_video_feedback_datagram, pack,
    pack_video_feedback_datagram, MediaDatagram, VideoEpochDatagram, VideoFeedbackDatagram,
    VIDEO_FEEDBACK_PROFILE,
};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicU32, Ordering},
        Mutex,
    },
    time::Instant,
};

const SESSION: &str = "http3-media-session";
const PICTURE: &[u8] = include_bytes!("../../fixtures/gate6-vp8-black-640x360.vp8");
/// Loud PCMU. Each device adds its own number.
const SOUND: u8 = 0x10;

/// What one device received since the last look, by the device that sent it.
#[derive(Default, Clone, Debug)]
struct Got {
    sound: BTreeMap<usize, usize>,
    pictures: BTreeMap<usize, usize>,
    first: BTreeMap<(u16, usize), connect_client::NativeVideoFrame>,
    progress: Arc<tokio::sync::Notify>,
    /// The silence and the black picture that the server plays to a new device
    /// until it holds the call.
    silence: BTreeMap<u16, usize>,
    black: usize,
    last: Option<Instant>,
    gap: Duration,
    /// The same for the pictures that this device could decode.
    last_picture: Option<Instant>,
    picture_gap: Duration,
}

/// A signed notice of where a picture begins.
#[derive(Clone, Debug, PartialEq)]
struct Epoch {
    stream: String,
    handle: u16,
    publisher: bool,
    revision: u64,
    epoch: u128,
    ssrc: u32,
    first: u32,
}

/// What a device with video feedback knows about its pictures.
#[derive(Default)]
struct Sight {
    notices: Vec<Epoch>,
    held: Vec<(Instant, VideoEpochDatagram)>,
    late: usize,
    /// The requests for a whole picture that reached this device's camera.
    asked: usize,
}

impl Sight {
    /// For a failure: the notices, the pictures that still wait for one, and how
    /// many waited in vain.
    fn summary(&self) -> String {
        let held = self.held.iter();
        let held: Vec<_> = held
            .map(|(_, p)| (p.stream_local_id, p.epoch, p.seq))
            .collect();
        format!("{:?}, waiting {held:?}, late {}", self.notices, self.late)
    }
    fn latest(&self, handle: u16, publisher: bool) -> Option<&Epoch> {
        let mut notices = self.notices.iter().rev();
        notices.find(|n| n.handle == handle && n.publisher == publisher)
    }
    /// The pictures that the notices so far allow this device to decode.
    fn shown(&mut self) -> Vec<VideoEpochDatagram> {
        let (mut shown, mut held) = (Vec::new(), Vec::new());
        for (arrived, packet) in std::mem::take(&mut self.held) {
            let begun = self.latest(packet.stream_local_id, false).is_some_and(|n| {
                n.epoch == packet.epoch
                    && n.ssrc == packet.rtp.packet().header.ssrc
                    && packet.seq.wrapping_sub(n.first) < 1 << 31
            });
            if arrived.elapsed() >= Duration::from_millis(200) {
                self.late += 1;
            } else if begun {
                shown.push(packet);
            } else {
                held.push((arrived, packet));
            }
        }
        self.held = held;
        shown
    }
}

struct Device {
    /// Only a device that uses video feedback has one.
    sight: Option<Arc<Mutex<Sight>>>,
    /// A device that holds two calls is read by the first of them alone.
    peer: Option<Http3Peer>,
    session: web_transport_quinn::Session,
    credential: String,
    connection: String,
    camera: String,
    /// The stream on which this device watches the person before.
    watches: String,
    /// How often its camera began anew.
    take: Arc<AtomicU32>,
    got: Arc<Mutex<Got>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

fn can(feedback: bool) -> Value {
    let mut can = caps();
    if feedback {
        can["video_feedback"] = json!(VIDEO_FEEDBACK_PROFILE);
    }
    can["video_codecs"] = json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
    can
}

fn handle(frame: &Envelope, id: &str) -> u16 {
    let streams = &frame.original()["payload"]["substrate_setup"]["streams"];
    let mut streams = streams.as_array().unwrap().iter();
    let stream = streams.find(|s| s["strm_id"] == id);
    stream.unwrap()["stream_local_id"].as_u64().unwrap() as u16
}

/// Send this device's own sound and picture until the call is over. Its camera
/// begins anew, as a source of its own, whenever `take` changes.
fn talk(
    peer: &Http3Peer,
    device: usize,
    (voice, camera): (u16, u16),
    take: Arc<AtomicU32>,
) -> tokio::task::JoinHandle<()> {
    let session = peer._session.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for sequence in 1u32.. {
            tick.tick().await;
            let packet = |kind: u8, clock: u32, stream: u32, body: &[u8]| {
                let mut rtp = vec![0x80, kind];
                rtp.extend_from_slice(&(sequence as u16).to_be_bytes());
                rtp.extend_from_slice(&sequence.wrapping_mul(clock).to_be_bytes());
                rtp.extend_from_slice(&(0x5700 + device as u32 * 2 + stream).to_be_bytes());
                rtp.extend_from_slice(body);
                rtp
            };
            let mut streams = vec![(voice, packet(0, 160, 0, &[SOUND + device as u8; 160]))];
            if sequence % 2 == 0 {
                let source = 1 + (take.load(Ordering::Relaxed) << 16);
                // The last byte names the sender; no decoder reads it.
                let picture = [&[0x10], PICTURE, &[device as u8]].concat();
                streams.push((camera, packet(0x80 | 96, 1800, source, &picture)));
            }
            for (stream_local_id, payload) in streams {
                let bytes = pack(&MediaDatagram {
                    flags: 0,
                    stream_local_id,
                    seq: sequence,
                    payload: payload.into(),
                });
                if session.send_datagram(bytes).is_err() {
                    return;
                }
            }
        }
    })
}

/// Count the pictures that a device can decode.
fn see(got: &mut Got, stream: u16, raw: &[u8]) {
    let body = &raw[12..];
    match body[1..].strip_prefix(PICTURE).expect("a whole picture") {
        [] => got.black += 1,
        [from] => {
            let now = Instant::now();
            if let Some(last) = got.last_picture.replace(now) {
                got.picture_gap = got.picture_gap.max(now - last);
            }
            *got.pictures.entry(usize::from(*from)).or_default() += 1;
            let key = (stream, usize::from(*from));
            if !got.first.contains_key(&key) {
                assert_eq!(body[0], 0x10);
                let encoded = body[1..body.len() - 1].to_vec();
                got.first.insert(
                    key,
                    connect_client::NativeVideoFrame {
                        timestamp_rtp: u32::from_be_bytes(raw[4..8].try_into().unwrap()),
                        keyframe: encoded[0] & 1 == 0,
                        encoded,
                    },
                );
                got.progress.notify_one();
            }
        }
        other => panic!("{other:?}"),
    }
}

/// Take in what a device receives. A device with video feedback gets a tagged
/// picture and waits for its notice, which its control stream brings.
fn listen(
    peer: &mut Http3Peer,
    got: Arc<Mutex<Got>>,
    feedback: bool,
) -> (Option<Arc<Mutex<Sight>>>, tokio::task::JoinHandle<()>) {
    let sight = feedback.then(|| Arc::new(Mutex::new(Sight::default())));
    let count = |got: &Mutex<Got>, sight: &mut Sight| {
        for picture in sight.shown() {
            see(
                &mut got.lock().unwrap(),
                picture.stream_local_id,
                &picture.rtp.packet().serialize().unwrap(),
            );
        }
    };
    if let Some(sight) = sight.clone() {
        let got = got.clone();
        peer.on_epochs(Box::new(move |frame| {
            let p = &frame["payload"];
            let number = |name: &str| p[name].as_u64().unwrap();
            assert_eq!(p["profile"], VIDEO_FEEDBACK_PROFILE);
            let mut sight = sight.lock().unwrap();
            sight.notices.push(Epoch {
                stream: p["strm_id"].as_str().unwrap().into(),
                handle: number("stream_local_id") as u16,
                publisher: p["direction"] == "publisher",
                revision: number("revision"),
                epoch: u128::from_str_radix(p["epoch"].as_str().unwrap(), 16).unwrap(),
                ssrc: number("ssrc") as u32,
                first: number("first_sequence") as u32,
            });
            count(&got, &mut sight);
        }));
    }
    let (session, seen) = (peer._session.clone(), sight.clone());
    let task = tokio::spawn(async move {
        while let Ok(bytes) = session.read_datagram().await {
            if let Some(sight) = &seen {
                let mut sight = sight.lock().unwrap();
                if let Ok(packet) = observe_video_epoch_datagram(&bytes) {
                    sight.held.push((Instant::now(), packet));
                    count(&got, &mut sight);
                    continue;
                }
                if let Ok(ask) = observe_video_feedback_datagram(&bytes) {
                    let camera = sight.latest(ask.stream_local_id, true);
                    if camera.is_some_and(|n| {
                        (n.epoch, n.ssrc) == (ask.activation_epoch, ask.media_ssrc)
                    }) {
                        sight.asked += 1;
                    }
                    continue;
                }
            }
            let Ok(datagram) = observe_rtp_datagram(&bytes) else {
                continue;
            };
            let raw = datagram.rtp.packet().serialize().unwrap();
            let (kind, body) = (raw[1] & 0x7f, &raw[12..]);
            let mut got = got.lock().unwrap();
            if kind == 96 {
                assert!(seen.is_none(), "a picture without its epoch");
                see(&mut got, datagram.stream_local_id, &raw);
            } else if body[0] == 0xff {
                let count = got.silence.entry(datagram.stream_local_id).or_default();
                *count += 1;
                if *count == 3 {
                    got.progress.notify_one();
                }
            } else if (SOUND..SOUND + 16).contains(&body[0]) {
                let now = Instant::now();
                if let Some(last) = got.last.replace(now) {
                    got.gap = got.gap.max(now - last);
                }
                *got.sound.entry(usize::from(body[0] - SOUND)).or_default() += 1;
            }
        }
    });
    (sight, task)
}

/// A signed device of `identity` with its own key.
pub(super) fn device(
    f: &Fixture,
    identity: &str,
    name: &str,
    index: usize,
) -> (CanonicalClientConfig, String) {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend(
        [
            "connection.end",
            "connection.replace",
            "connection.update",
            "stream.subscribe",
        ]
        .map(String::from),
    );
    let until = chrono::Utc::now().timestamp() + 600;
    let issued = f.server.store.issue(identity, scope, until).unwrap();
    let mut config = f.client.clone();
    config.identity_id = identity.into();
    config.credential = issued.token;
    config.device_id = format!("{name}-device");
    config.signing_key_id = format!("{name}-key");
    config.signing_private_key = f.temp.path().join(format!("{name}-key.der"));
    let public = signing(&config.signing_private_key, &config.signing_algorithm);
    let endpoint = endpoint_caps(f, &config, index, vec!["audio".into(), "video".into()]);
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

struct Room {
    f: Arc<Fixture>,
    /// The Session of this call, and what the names in it begin with.
    sid: &'static str,
    tag: &'static str,
    /// The number of its first device.
    base: usize,
    /// The number of the device that the first person uses at present.
    first: usize,
    /// Its devices use video feedback, as the browser and Node SDKs do.
    feedback: bool,
    /// How many people are in the call.
    size: usize,
    cid: String,
    participants: Vec<String>,
    people: Vec<Device>,
    retired: Vec<Device>,
}

impl Room {
    async fn open(size: usize, feedback: bool) -> Self {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "warn".into()),
            )
            .with_test_writer()
            .try_init();
        let f = Arc::new(fixture_for("EdDSA", true, 24).await);
        let mut identities = vec![f.client.identity_id.clone(), f.peer.identity_id.clone()];
        for name in ["wt-three", "wt-four"].into_iter().take(size - 2) {
            identities.push(f.server.store.create_identity(name).unwrap().id);
        }
        endpoint_caps(&f, &f.client, 0, vec!["audio".into(), "video".into()]);
        let mut configs = vec![f.client.clone()];
        for (index, identity) in identities.iter().enumerate().skip(1) {
            configs.push(device(&f, identity, &format!("wt-{index}"), index).0);
        }
        let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
        let mut input =
            connect_client::conversations::CreateRequest::persistent(identities[1..].to_vec());
        input.tenant_id = Some("tnt_default".into());
        let shared = client.create_conversation("wt-ring", input).await.unwrap();
        client.shutdown().await.unwrap();
        let participants = identities.iter().map(|identity| {
            let mut people = shared.participants.iter();
            let person = people.find(|p| p.identity_id == *identity).unwrap();
            person.participant_id.clone()
        });
        let room = Self {
            f,
            sid: SESSION,
            tag: "wt",
            base: 0,
            first: 0,
            feedback,
            size,
            cid: shared.id.clone(),
            participants: participants.collect(),
            people: Vec::new(),
            retired: Vec::new(),
        };
        room.begin(&configs).await
    }

    /// The first two people hold a second call in the same Conversation, each
    /// on one more device.
    async fn beside(&self) -> Self {
        let mut configs = Vec::new();
        let people = [&self.f.client.identity_id, &self.f.peer.identity_id];
        for (index, identity) in people.into_iter().enumerate() {
            let name = format!("pair-{index}");
            configs.push(device(&self.f, identity, &name, 8 + index).0);
        }
        let room = Self {
            f: self.f.clone(),
            sid: "http3-pair-session",
            tag: "pair",
            base: 8,
            first: 8,
            feedback: self.feedback,
            size: 2,
            cid: self.cid.clone(),
            participants: self.participants[..2].to_vec(),
            people: Vec::new(),
            retired: Vec::new(),
        };
        room.begin(&configs).await
    }

    /// Invite everybody, join with one device each, and let each person hear
    /// and see the one before them.
    async fn begin(self, configs: &[CanonicalClientConfig]) -> Self {
        let mut room = self;
        room.invite(configs).await;
        for (index, config) in configs.iter().enumerate() {
            let joined = room.join(index, config).await;
            room.people.push(joined);
        }
        let (size, participants, tag) = (room.size, room.participants.clone(), room.tag);
        for to in 0..size {
            let from = room.before(to);
            let camera = room.people[from].camera.clone();
            room.people[to].watches = camera.clone();
            let choice = json!({"subscriptions":[
                {"from_participant":participants[from],"kinds":["audio"]},
                {"strm_id":camera}
            ]});
            room.command(
                to,
                "stream.subscribe",
                &format!("{tag}-select-{to}"),
                Some(1),
                choice,
            )
            .await;
        }
        check(&mut [&mut room], "before the move").await;
        room
    }

    /// Its Conversation and Session.
    fn place(&self) -> (&str, &'static str) {
        (&self.cid, self.sid)
    }

    fn before(&self, person: usize) -> usize {
        (person + self.size - 1) % self.size
    }

    async fn invite(&self, configs: &[CanonicalClientConfig]) {
        let media = json!({"audio":["g.711-mu"],"video":["vp8"]});
        let request = |operation: String, revision: Option<u64>, action: Action| Request {
            operation_id: operation,
            conversation_id: self.cid.clone(),
            session_id: self.sid.into(),
            by_participant: None,
            expected_revision: revision,
            action,
        };
        let mut invited = self.participants[1..].to_vec();
        invited.sort();
        let action = Action::Invite {
            participants: invited,
            medium: "voice+video".into(),
            intent: "conference".into(),
            capabilities: media.clone(),
        };
        let mut client = CanonicalClient::open(configs[0].clone()).await.unwrap();
        client
            .session_command(request(format!("{}-invite", self.tag), None, action))
            .await
            .unwrap();
        client.shutdown().await.unwrap();
        for (index, config) in configs[1..].iter().enumerate() {
            let mut http = canonical_http_config(&self.f);
            http.credential = config.credential.clone();
            let action = Action::Accept {
                capabilities: media.clone(),
            };
            let operation = format!("{}-accept-{index}", self.tag);
            CanonicalHttpClient::open(http)
                .await
                .unwrap()
                .session_command(request(operation, Some(index as u64), action))
                .await
                .unwrap();
        }
    }

    async fn join(&self, index: usize, config: &CanonicalClientConfig) -> Device {
        let (tag, feedback) = (self.tag, self.feedback);
        let mut peer = Http3Peer::open_config(&self.f, config).await;
        let (voice, camera) = (
            format!("{tag}-voice-{index}"),
            format!("{tag}-camera-{index}"),
        );
        let (connection, operation) = (
            format!("{tag}-connection-{index}"),
            format!("{tag}-offer-{index}"),
        );
        let offer = json!({"substrate":"webtransport","capabilities":can(feedback),"streams_offered":[
            {"id":voice,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
            {"id":camera,"kind":"video","direction":"sendonly","codec_preferences":["vp8"]}]});
        let answer = negotiate(&mut peer, self.place(), &connection, &operation, offer).await;
        peer.completed(&self.cid, &operation).await;
        let got = Arc::new(Mutex::new(Got::default()));
        let (sight, task) = listen(&mut peer, got.clone(), feedback);
        let take = Arc::new(AtomicU32::new(0));
        Device {
            sight,
            tasks: vec![
                talk(
                    &peer,
                    self.base + index,
                    (handle(&answer, &voice), handle(&answer, &camera)),
                    take.clone(),
                ),
                task,
            ],
            session: peer._session.clone(),
            peer: Some(peer),
            credential: config.credential.clone(),
            connection,
            camera,
            watches: String::new(),
            take,
            got,
        }
    }

    /// Submit one command for a person and confirm the parameters that the
    /// server asks for.
    async fn command(
        &mut self,
        person: usize,
        kind: &str,
        operation: &str,
        revision: Option<u64>,
        payload: Value,
    ) {
        let (place, feedback) = ((self.cid.as_str(), self.sid), self.feedback);
        let Device {
            peer, connection, ..
        } = &mut self.people[person];
        let peer = peer.as_mut().unwrap();
        let mut request = envelope(kind, payload);
        locate(&mut request, place, operation, connection);
        if let Some(revision) = revision {
            request["expected_revision"] = json!(revision);
        }
        let id = peer.send(request, true).await;
        loop {
            let frame = peer.read().await;
            assert_ne!(frame.kind(), "error", "{:?}", frame.original());
            if frame.kind() == "connection.offer" {
                confirm(peer, place, connection, operation, &frame, feedback).await;
                break;
            }
            // An end is not negotiated: nothing follows its acknowledgement.
            if kind == "connection.end"
                && frame.kind() == "ack"
                && frame.original()["in_reply_to"] == id
            {
                break;
            }
        }
        peer.completed(&self.cid, operation).await;
    }

    /// The number of the device that the person at `index` uses at present.
    fn sender(&self, index: usize) -> usize {
        match index {
            0 => self.first,
            _ => self.base + index,
        }
    }

    fn clear(&self) {
        for device in self.people.iter().chain(&self.retired) {
            *device.got.lock().unwrap() = Got::default();
        }
    }

    async fn revision(&mut self) -> u64 {
        use connect_client::events::SnapshotItem;
        let sid = self.sid;
        let peer = self.people[1].peer.as_mut().unwrap();
        let mut request = envelope("conversation.get", json!({"limit":100}));
        request["cid"] = json!(self.cid);
        let id = peer.send(request, true).await;
        let mut found = None;
        loop {
            let frame = peer.read().await;
            if frame.original()["in_reply_to"] != id {
                continue;
            }
            assert_ne!(frame.kind(), "error", "{:?}", frame.original());
            if frame.kind() == "ack" {
                return found.expect("the call in its Conversation");
            }
            let items = frame.original()["payload"]["items"].as_array().cloned();
            for item in items.into_iter().flatten() {
                match serde_json::from_value(item) {
                    Ok(SnapshotItem::Session(session)) if session.id == sid => {
                        found = Some(session.topology_revision);
                    }
                    _ => {}
                }
            }
        }
    }

    async fn close(self) {
        for mut device in self.people.into_iter().chain(self.retired) {
            for task in device.tasks.drain(..) {
                task.abort();
            }
            drop(device.peer);
        }
        // The last call ends the server.
        if let Ok(f) = Arc::try_unwrap(self.f) {
            f.server.shutdown().await.unwrap();
        }
    }
}

/// Read what the server tells everybody, for as long as `time`.
async fn attend(calls: &mut [&mut Room], time: Duration) {
    attend_until(calls, tokio::time::Instant::now() + time).await;
}

async fn attend_until(calls: &mut [&mut Room], until: tokio::time::Instant) {
    let everybody = calls
        .iter_mut()
        .flat_map(|call| call.people.iter_mut().chain(&mut call.retired));
    let peers = everybody.filter_map(|device| device.peer.as_mut());
    futures_util::future::join_all(peers.map(|peer| async move {
        hear_out_until(peer, until).await;
    }))
    .await;
}

/// Everybody sends at once. In each call a person receives the one before them
/// and nobody else, and a device that no longer holds a call receives nothing.
async fn check(calls: &mut [&mut Room], when: &str) {
    attend(calls, Duration::from_millis(400)).await;
    calls.iter().for_each(|call| call.clear());
    attend(calls, Duration::from_millis(1200)).await;
    // A device in two calls receives one person in each.
    let expected = |device: &Device| {
        let all = calls.iter().flat_map(|call| {
            let held = call.people.iter().enumerate();
            held.filter(|(_, d)| Arc::ptr_eq(&d.got, &device.got))
                .map(|(to, _)| call.sender(call.before(to)))
        });
        let mut all: Vec<_> = all.collect();
        all.sort_unstable();
        all
    };
    for (to, device) in calls.iter().flat_map(|c| c.people.iter().enumerate()) {
        let (got, from) = (device.got.lock().unwrap().clone(), expected(device));
        let sound: Vec<_> = got.sound.keys().copied().collect();
        let pictures: Vec<_> = got.pictures.keys().copied().collect();
        assert_eq!(
            (&sound, &pictures),
            (&from, &from),
            "{when}: {to} receives {from:?} and nobody else: {got:?}"
        );
        for from in from {
            assert!(got.sound[&from] >= 30, "{when}: {to} hears: {got:?}");
            assert!(got.pictures[&from] >= 10, "{when}: {to} sees: {got:?}");
        }
    }
    for device in calls.iter().flat_map(|call| &call.retired) {
        let got = device.got.lock().unwrap().clone();
        assert!(
            got.sound.is_empty() && got.pictures.is_empty(),
            "{when}: {got:?}"
        );
    }
}

/// One move that waits for the new device.
struct Moving {
    controller: CanonicalHttpClient,
    credential: String,
    step: String,
    record: String,
    connection: String,
    voice: String,
    camera: String,
    incoming: String,
    incoming_handle: Option<u16>,
    answer: Option<Envelope>,
}

impl Moving {
    /// The first person of `call` asks to move to `endpoint`. The last, whom
    /// they hear and see, is the one the command names; everybody else comes
    /// along.
    async fn ask(call: &mut Room, step: &str, endpoint: String) -> Self {
        let step = format!("{}-{step}", call.tag);
        let identity = call.f.client.identity_id.clone();
        let mut scope = Scope::collaboration(vec!["*".into()]);
        for operation in ["connection.replace", "operation.cancel"] {
            scope.operations.push(operation.into());
        }
        let until = chrono::Utc::now().timestamp() + 600;
        let key = call.f.server.store.issue(&identity, scope, until).unwrap();
        let mut http = canonical_http_config(&call.f);
        http.credential = key.token.clone();
        let mut controller = CanonicalHttpClient::open(http).await.unwrap();
        let revision = call.revision().await;
        let (voice, camera, incoming) = (
            format!("{step}-voice"),
            format!("{step}-camera"),
            format!("{step}-incoming"),
        );
        let old = &call.people[0];
        let command = TransitionCommand {
            operation_id: step.clone(),
            conversation_id: call.cid.clone(),
            session_id: call.sid.into(),
            connection_id: Some(old.connection.clone()),
            expected_revision: revision,
            intent: TransitionIntent::Replace {
                endpoint_id: Some(endpoint),
                candidate_connid: None,
                retained_connid: call.people[call.size - 1].connection.clone(),
                video: Some(ReplacementVideo {
                    publications: vec![ReplacementVideoStream {
                        previous: old.camera.clone(),
                        replacement: camera.clone(),
                    }],
                    receivers: vec![ReplacementVideoStream {
                        previous: old.watches.clone(),
                        replacement: incoming.clone(),
                    }],
                }),
            },
            payload_extensions: Default::default(),
        };
        controller.transition(command).await.unwrap();
        let (_, record) =
            operation_reaches(&mut controller, &call.cid, &step, &["preparing"]).await;
        Self {
            controller,
            credential: key.token,
            step,
            connection: format!("replacement_{record}"),
            record,
            voice,
            camera,
            incoming,
            incoming_handle: None,
            answer: None,
        }
    }

    fn offer(&self, profile: &str, feedback: bool) -> Value {
        json!({"substrate":"webtransport","capabilities":can(feedback),"streams_offered":[
            {"id":self.voice,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
            {"id":self.camera,"kind":"video","direction":"sendonly","codec_preferences":["vp8"]},
            {"id":self.incoming,"kind":"video","direction":"recvonly","codec_preferences":["vp8"]}],
            "replacement_preparation":{"profile":profile,"operation_record_id":self.record}})
    }

    async fn send(&self, call: &Room, peer: &mut Http3Peer, payload: Value) -> String {
        let mut offer = envelope("connection.offer", payload);
        locate(&mut offer, call.place(), &self.step, &self.connection);
        offer["expected_revision"] = json!(0);
        peer.send(offer, true).await
    }

    fn handle(&self, stream: &str) -> u16 {
        handle(self.answer.as_ref().unwrap(), stream)
    }
}

/// The new device of the first person, from its first offer until it holds
/// their calls.
struct Coming {
    step: String,
    index: usize,
    credential: String,
    peer: Http3Peer,
    moves: Vec<Moving>,
    take: Arc<AtomicU32>,
    got: Arc<Mutex<Got>>,
    sight: Option<Arc<Mutex<Sight>>>,
    tasks: Vec<Vec<tokio::task::JoinHandle<()>>>,
}

/// The first person of each call moves to one new device, in all calls at
/// once. Nobody receives it before its move is done.
async fn move_to(calls: &mut [&mut Room], step: &str) {
    let mut coming = Coming::begin(calls, step, None).await;
    let decoded = coming.decode(calls).await;
    coming.finish(calls, decoded).await;
}

/// Somebody else writes to the database of the call for the time `time`.
/// Returns when it has begun, and says when it ends.
async fn hold_database(call: &Room, time: Duration) -> Instant {
    let path = call.f.server.store.path().to_owned();
    let (holds, held) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let database = rusqlite::Connection::open(path).unwrap();
        database.busy_timeout(Duration::from_secs(2)).unwrap();
        database.execute_batch("BEGIN IMMEDIATE").unwrap();
        holds.send(Instant::now() + time).unwrap();
        std::thread::sleep(time);
        database.execute_batch("ROLLBACK").unwrap();
    });
    held.await.unwrap()
}

impl Coming {
    /// Up to the point where the private media of the new device begins. The
    /// database is held for the time `held` from there on.
    async fn begin(calls: &mut [&mut Room], step: &str, held: Option<Duration>) -> Self {
        let feedback = calls[0].feedback;
        let index = calls[0].size + calls[0].retired.len();
        let identity = calls[0].f.client.identity_id.clone();
        let name = format!("{}-{step}", calls[0].tag);
        let (config, endpoint) = device(&calls[0].f, &identity, &name, index);
        let asked = calls.iter_mut().map(|call| {
            call.clear();
            Moving::ask(call, step, endpoint.clone())
        });
        let mut moves = futures_util::future::join_all(asked).await;
        let mut peer = Http3Peer::open_config(&calls[0].f, &config).await;
        let mut waiting = Vec::new();
        for (call, part) in calls.iter().zip(&moves) {
            let payload = part.offer("connect-replacement-preparation-v1", feedback);
            waiting.push(part.send(call, &mut peer, payload).await);
        }
        while !waiting.is_empty() {
            let frame = peer.read().await;
            assert_ne!(frame.kind(), "error", "{:?}", frame.original());
            if frame.kind() == "ack" {
                waiting.retain(|id| frame.original()["in_reply_to"] != *id);
            }
        }
        for (call, part) in calls.iter().zip(&moves) {
            let payload = part.offer("connect-replacement-media-v1", feedback);
            waiting.push(part.send(call, &mut peer, payload).await);
        }
        if let Some(time) = held {
            hold_database(calls[0], time).await;
        }
        let mut confirmed = 0;
        while confirmed < moves.len() {
            let frame = peer.read().await;
            assert_ne!(frame.kind(), "error", "{:?}", frame.original());
            let mine = |part: &Moving| frame.original()["connid"] == part.connection;
            let Some(at) = moves.iter().position(mine) else {
                continue;
            };
            if frame.kind() == "connection.answer" && frame.original()["in_reply_to"] == waiting[at]
            {
                moves[at].answer = Some(frame);
            } else if frame.kind() == "connection.offer" {
                let incoming = handle(&frame, &moves[at].incoming);
                moves[at].incoming_handle = Some(incoming);
                let (part, place) = (&moves[at], calls[at].place());
                assert!(part.answer.is_some(), "the answer comes first");
                confirm(
                    &mut peer,
                    place,
                    &part.connection,
                    &part.step,
                    &frame,
                    feedback,
                )
                .await;
                confirmed += 1;
            }
        }
        let got = Arc::new(Mutex::new(Got::default()));
        let (sight, task) = listen(&mut peer, got.clone(), feedback);
        let take = Arc::new(AtomicU32::new(0));
        let mut tasks = vec![vec![task]];
        tasks.resize_with(calls.len(), Vec::new);
        for ((call, part), tasks) in calls.iter().zip(&moves).zip(&mut tasks) {
            let streams = (part.handle(&part.voice), part.handle(&part.camera));
            tasks.push(talk(&peer, call.base + index, streams, take.clone()));
        }
        Self {
            step: step.into(),
            index,
            credential: config.credential,
            peer,
            moves,
            take,
            got,
            sight,
            tasks,
        }
    }

    /// Wait for the silence and the pictures that the new device is shown before
    /// the switch, and return how much of both it decoded for each call.
    async fn decode(&mut self, calls: &[&mut Room]) -> Vec<(usize, usize)> {
        let Self {
            step,
            index,
            peer,
            moves,
            got,
            sight,
            ..
        } = self;
        let index = *index;
        // Whom the new device will watch: the one before the first person.
        let last: Vec<_> = calls.iter().map(|c| c.sender(c.size - 1)).collect();
        let until = Instant::now() + Duration::from_secs(5);
        let mut decoded: Vec<_> = loop {
            let seen = got.lock().unwrap().clone();
            // It is shown the pictures that it will watch, and no sound.
            assert!(
                seen.sound.is_empty() && seen.pictures.keys().all(|from| last.contains(from)),
                "{step}: the call reaches the new device before the move: {seen:?}"
            );
            let shown = moves.iter().zip(&last).map(|(part, last)| {
                let silence = seen.silence.get(&part.handle(&part.voice));
                let pictures = seen.first.get(&(part.incoming_handle.unwrap(), *last));
                (
                    silence.copied().unwrap_or(0),
                    usize::from(pictures.is_some()),
                )
            });
            let shown: Vec<_> = shown.collect();
            if shown.iter().all(|(sound, seen)| *sound >= 3 && *seen >= 1) {
                break shown;
            }
            assert!(
                Instant::now() < until,
                "{step}: private preview {shown:?} {seen:?} {:?}",
                sight.as_ref().map(|sight| sight.lock().unwrap().summary())
            );
            // Before the switch the new device hears of nothing but the picture
            // that it is shown.
            tokio::select! {
                _ = seen.progress.notified() => {},
                _ = tokio::time::sleep_until(until.into()) => panic!("{step}: preview expired"),
                frame = peer.read() => {
                    assert_ne!(frame.kind(), "error", "{:?}", frame.original());
                    assert_ne!(frame.kind(), "connection.ready", "{step}: before the move");
                    assert_ne!(frame.kind(), "stream.opened", "{step}: before the move");
                }
            }
        };
        for ((part, from), (_, pictures)) in moves.iter().zip(&last).zip(&mut decoded) {
            let key = (part.incoming_handle.unwrap(), *from);
            let frame = got.lock().unwrap().first[&key].clone();
            let output = paint::decode(&frame, until.into())
                .await
                .expect("private video must paint");
            *pictures = usize::try_from(output.painted_frames).unwrap();
        }
        if let Some(sight) = sight {
            let notices = sight.lock().unwrap().notices.clone();
            assert!(
                notices
                    .iter()
                    .all(|n| !n.publisher && moves.iter().any(|part| part.incoming == n.stream)),
                "{step}: told before the move: {notices:?}"
            );
            for part in moves.iter() {
                assert!(
                    notices.iter().any(|n| n.stream == part.incoming),
                    "{step}: not told: {notices:?}"
                );
            }
        }
        // Until the switch nobody receives the new device.
        for call in calls.iter() {
            for (to, device) in call.people.iter().enumerate() {
                let (seen, new) = (device.got.lock().unwrap().clone(), call.base + index);
                assert!(
                    !seen.sound.contains_key(&new) && !seen.pictures.contains_key(&new),
                    "{step}: {to} already receives the new device: {seen:?}"
                );
            }
        }
        decoded
    }

    /// Say what was decoded, and see every move completed.
    async fn finish(mut self, calls: &mut [&mut Room], decoded: Vec<(usize, usize)>) {
        self.ready(calls, decoded).await;
        self.complete(calls).await;
    }

    async fn ready(&mut self, calls: &[&mut Room], decoded: Vec<(usize, usize)>) {
        let feedback = calls[0].feedback;
        for ((call, part), (sound, pictures)) in calls.iter().zip(&self.moves).zip(decoded) {
            let answer = part.answer.as_ref().unwrap();
            let mut readiness =
                answer.original()["payload"]["replacement_preparation"]["readiness"].clone();
            readiness["audio"] = json!({"stream_id":part.voice,"decoded_samples":sound * 160});
            readiness["video"] = json!({"stream_id":part.incoming,"decoded_frames":pictures,"painted_frames":pictures,"decoded_keyframes":pictures,"decoder_startup":"fresh-peer-first-decoded-frame"});
            let mut ready = part.offer("connect-replacement-ready-v1", feedback);
            ready["replacement_preparation"]["readiness"] = readiness;
            part.send(call, &mut self.peer, ready).await;
        }
    }

    async fn complete(self, calls: &mut [&mut Room]) {
        let Self {
            step,
            index,
            peer,
            mut moves,
            take,
            got,
            sight,
            tasks,
            credential,
        } = self;
        for (call, part) in calls.iter().zip(&mut moves) {
            operation_reaches(&mut part.controller, &call.cid, &part.step, &["completed"]).await;
            for uninvolved in 2..call.size {
                let gap = call.people[uninvolved].got.lock().unwrap().gap;
                assert!(
                    gap <= Duration::from_millis(200),
                    "{step}: {uninvolved} heard nothing for {gap:?}"
                );
            }
        }
        if calls[0].feedback {
            // The people who stay see the mover from the new device.
            attend(calls, Duration::from_millis(500)).await;
            for call in calls.iter() {
                let got = call.people[1].got.lock().unwrap().clone();
                let gap = got.picture_gap;
                eprintln!(
                    "CONTRACT-OBSERVATION {step}: {} people, longest picture gap {gap:?}",
                    call.size
                );
                assert!(
                    got.pictures.contains_key(&(call.base + index)),
                    "{step}: {got:?}"
                );
            }
        }
        let session = peer._session.clone();
        let mut peer = Some(peer);
        for ((call, part), tasks) in calls.iter_mut().zip(moves).zip(tasks) {
            let new = Device {
                sight: sight.clone(),
                peer: peer.take(),
                session: session.clone(),
                credential: credential.clone(),
                connection: part.connection,
                camera: part.camera,
                watches: part.incoming,
                take: take.clone(),
                got: got.clone(),
                tasks,
            };
            call.first = call.base + index;
            let old = std::mem::replace(&mut call.people[0], new);
            call.retired.push(old);
        }
    }
}

/// Everybody asks the camera that they watch for a whole picture.
async fn ask(calls: &mut [&mut Room], when: &str) {
    let everybody: Vec<_> = (0..calls.len())
        .flat_map(|at| (0..calls[at].size).map(move |to| (at, to)))
        .collect();
    for (at, to) in everybody {
        let from = calls[at].before(to);
        let asked = |calls: &[&mut Room]| {
            let sight = calls[at].people[from].sight.as_ref().unwrap();
            sight.lock().unwrap().asked
        };
        let before = asked(calls);
        for seq in 1.. {
            assert!(seq < 10, "{when}: {to} asks {from} for a picture");
            let device = &calls[at].people[to];
            let packet = {
                let sight = device.sight.as_ref().unwrap().lock().unwrap();
                let mut notices = sight.notices.iter().rev().filter(|n| !n.publisher);
                // A device in two calls names the picture of this one.
                let seen = notices
                    .clone()
                    .find(|n| n.stream == device.watches)
                    .or_else(|| notices.next())
                    .expect("a picture");
                pack_video_feedback_datagram(&VideoFeedbackDatagram {
                    stream_local_id: seen.handle,
                    seq,
                    sender_ssrc: 0x7700 + to as u32,
                    media_ssrc: seen.ssrc,
                    activation_epoch: seen.epoch,
                })
                .unwrap()
            };
            device.session.send_datagram(packet).unwrap();
            attend(calls, Duration::from_millis(300)).await;
            if asked(calls) > before {
                break;
            }
        }
    }
}

/// `scopes`, for one of two calls.
fn locate(frame: &mut Value, place: (&str, &str), operation: &str, connection: &str) {
    scopes(frame, place.0, operation, connection);
    frame["sid"] = json!(place.1);
}

/// Offer streams and confirm the parameters that the server asks for.
async fn negotiate(
    peer: &mut Http3Peer,
    place: (&str, &str),
    connection: &str,
    operation: &str,
    payload: Value,
) -> Envelope {
    let feedback = payload["capabilities"]["video_feedback"].is_string();
    let mut offer = envelope("connection.offer", payload);
    locate(&mut offer, place, operation, connection);
    offer["expected_revision"] = json!(0);
    let id = peer.send(offer, true).await;
    let mut answer = None;
    loop {
        let frame = peer.read().await;
        assert_ne!(frame.kind(), "error", "{:?}", frame.original());
        match frame.kind() {
            "connection.answer" if frame.original()["in_reply_to"] == id => answer = Some(frame),
            "connection.offer" => {
                confirm(peer, place, connection, operation, &frame, feedback).await;
                return answer.expect("the answer comes first");
            }
            _ => {}
        }
    }
}

async fn confirm(
    peer: &mut Http3Peer,
    place: (&str, &str),
    connection: &str,
    operation: &str,
    asked: &Envelope,
    feedback: bool,
) {
    let p = &asked.original()["payload"];
    let streams: Vec<_> = p["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            let direction = match s["direction"].as_str().unwrap() {
                "sendonly" => "recvonly",
                "recvonly" => "sendonly",
                _ => "sendrecv",
            };
            json!({"id":s["strm_id"],"kind":s["kind"],"direction":direction,"codec":s["codec"]})
        })
        .collect();
    let mut answer = envelope(
        "connection.answer",
        json!({"by_participant":p["by_participant"],"substrate":"webtransport","capabilities":can(feedback),"streams_answered":streams,"substrate_setup":p["substrate_setup"]}),
    );
    locate(&mut answer, place, operation, connection);
    answer["in_reply_to"] = json!(asked.id());
    peer.send(answer, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_webtransport_video_call_of_four_moves_twice_and_everybody_keeps_their_own() {
    let mut room = Room::open(4, false).await;
    for step in ["next", "last"] {
        move_to(&mut [&mut room], step).await;
        check(&mut [&mut room], step).await;
    }
    room.close().await;
}

/// Two moves with devices that decode a picture only behind its notice.
async fn moves_with_notices(size: usize) {
    let mut room = Room::open(size, true).await;
    let calls = &mut [&mut room];
    ask(calls, "before the move").await;
    for step in ["next", "last"] {
        move_to(calls, step).await;
        check(calls, step).await;
        ask(calls, step).await;
    }
    room.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_webtransport_device_is_told_where_its_picture_begins_in_a_call_of_two() {
    moves_with_notices(2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_webtransport_device_is_told_where_its_picture_begins_in_a_call_of_four() {
    moves_with_notices(4).await;
}

/// The scene of the release gate: one person is in a call of four and in a call
/// of two, moves with both at once to one new device, and then to another.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_in_two_webtransport_video_calls_moves_with_both_to_one_device_and_on() {
    let mut four = Room::open(4, true).await;
    let mut two = four.beside().await;
    let calls = &mut [&mut four, &mut two];
    check(calls, "both calls").await;
    for step in ["next", "last"] {
        move_to(calls, step).await;
        check(calls, step).await;
        ask(calls, step).await;
    }
    two.close().await;
    four.close().await;
}

/// Something ends the move while the new device is shown its private picture.
#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    Cancelled,
    /// The person whom the new device watches loses their right.
    WatchedRevoked,
    NewDeviceRevoked,
}

/// From then on the new device is told nothing and gets no picture, also when
/// the watched camera begins anew. The old device keeps the call, and its
/// person can end it there.
async fn ends_the_notices(end: End) {
    let mut room = Room::open(4, true).await;
    let calls = &mut [&mut room];
    let mut coming = Coming::begin(calls, "next", None).await;
    coming.decode(calls).await;
    let faults = calls[0].f.server.service.switch_faults_for_test().unwrap();
    assert_eq!(faults.registered_for_notices(), 1);
    let store = calls[0].f.server.store.clone();
    let revoke = |credential: String| {
        let (store, admin) = (store.clone(), calls[0].f.admin.clone());
        tokio::task::spawn_blocking(move || {
            let admin = store.authenticate(&admin).unwrap();
            let credential = store.authenticate(&credential).unwrap().credential_id;
            store.revoke(&admin, &credential).unwrap();
        })
    };
    match end {
        End::Cancelled => {
            let part = &mut coming.moves[0];
            let cancel = json!({"operation_id":part.step,"reason":"the person stays"});
            let mut request = envelope("operation.cancel", cancel);
            request["operation_id"] = json!("wt-cancel");
            request["cid"] = json!(calls[0].cid);
            let address = calls[0].f.server.http_address.unwrap();
            let answer = reqwest::Client::new()
                .post(format!("http://{address}/v2/commands"))
                .bearer_auth(&part.credential)
                .json(&request)
                .send()
                .await
                .unwrap();
            assert!(
                answer.status().is_success(),
                "{}",
                answer.text().await.unwrap()
            );
        }
        End::WatchedRevoked => revoke(calls[0].people[3].credential.clone()).await.unwrap(),
        End::NewDeviceRevoked => revoke(coming.credential.clone()).await.unwrap(),
    }
    let part = &mut coming.moves[0];
    let ends = ["failed", "cancelled"];
    operation_reaches(&mut part.controller, &calls[0].cid, &part.step, &ends).await;
    // What was on its way is not counted.
    hear_out(&mut coming.peer, Duration::from_millis(300)).await;
    // Its connection is still open, and nothing is left to tell it anything.
    assert_eq!(faults.registered_for_notices(), 0, "{end:?}");
    let sight = coming.sight.clone().unwrap();
    let told = sight.lock().unwrap().notices.len();
    *coming.got.lock().unwrap() = Got::default();
    calls[0].people[3].take.fetch_add(1, Ordering::Relaxed);
    hear_out(&mut coming.peer, Duration::from_millis(1200)).await;
    let (got, sight) = (coming.got.lock().unwrap().clone(), sight.lock().unwrap());
    assert_eq!(sight.notices.len(), told, "{end:?}: {:?}", sight.notices);
    assert!(
        sight.held.is_empty() && sight.late == 0,
        "{end:?}: a picture"
    );
    assert!(
        got.pictures.is_empty() && got.sound.is_empty(),
        "{end:?}: {got:?}"
    );
    drop(sight);
    if end == End::WatchedRevoked {
        // The others go on with whom they have.
        calls[0].clear();
        attend(calls, Duration::from_millis(800)).await;
        let got = calls[0].people[1].got.lock().unwrap().clone();
        assert!(got.sound[&0] >= 20 && got.pictures[&0] >= 5, "{got:?}");
    } else {
        check(calls, "the move ended").await;
    }
    let done = json!({"reason_code":1000,"reason":"finished"});
    calls[0]
        .command(0, "connection.end", "wt-end-old", None, done)
        .await;
    room.close().await;
}

/// Read what the server tells one device, also after it was closed.
async fn hear_out(peer: &mut Http3Peer, time: Duration) {
    hear_out_until(peer, tokio::time::Instant::now() + time).await;
}

async fn hear_out_until(peer: &mut Http3Peer, until: tokio::time::Instant) {
    while let Ok(Some(_)) = tokio::time::timeout_at(until, peer.read_open()).await {}
    tokio::time::sleep_until(until).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_webtransport_move_ends_the_notices_and_leaves_the_old_device_whole() {
    ends_the_notices(End::Cancelled).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_webtransport_device_is_told_nothing_of_a_person_who_lost_their_right() {
    ends_the_notices(End::WatchedRevoked).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_webtransport_device_that_is_revoked_is_told_nothing_more() {
    ends_the_notices(End::NewDeviceRevoked).await;
}

/// The watched camera begins anew while the new device prepares.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_picture_that_begins_anew_during_a_webtransport_move_gets_its_own_notice() {
    let mut room = Room::open(4, true).await;
    let calls = &mut [&mut room];
    let mut coming = Coming::begin(calls, "next", None).await;
    coming.decode(calls).await;
    let stream = coming.moves[0].incoming.clone();
    let sight = coming.sight.clone().unwrap();
    let latest = || {
        let sight = sight.lock().unwrap();
        let mut notices = sight.notices.iter().rev();
        notices.find(|n| n.stream == stream).unwrap().clone()
    };
    let before = latest();
    calls[0].people[3].take.fetch_add(1, Ordering::Relaxed);
    let until = Instant::now() + Duration::from_secs(3);
    while latest().revision == before.revision {
        assert!(Instant::now() < until, "no notice of the new picture");
        hear_out(&mut coming.peer, Duration::from_millis(20)).await;
    }
    assert!(latest().revision > before.revision && latest().ssrc != before.ssrc);
    *coming.got.lock().unwrap() = Got::default();
    let decoded = coming.decode(calls).await;
    coming.finish(calls, decoded).await;
    check(calls, "next").await;
    ask(calls, "next").await;
    room.close().await;
}

/// Somebody else writes to the database for two seconds when the private
/// picture begins. The notice waits, and the move completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_database_only_delays_the_first_notice_of_a_webtransport_move() {
    let mut room = Room::open(4, true).await;
    let calls = &mut [&mut room];
    let mut coming = Coming::begin(calls, "next", Some(Duration::from_secs(2))).await;
    let decoded = coming.decode(calls).await;
    coming.finish(calls, decoded).await;
    check(calls, "next").await;
    room.close().await;
}

/// Somebody else writes to the database for three seconds from just before
/// the switch, so the result of the move is saved late. The moved device holds
/// the call from the switch on: it hears and sees the person it watches while
/// the save still waits. So does the person who watches the mover.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_webtransport_device_sees_the_call_while_the_result_of_its_move_is_not_saved() {
    sees_the_call_unsaved(false).await;
}

/// The result of the move cannot be saved at all for a while, so nobody
/// learns whether it was. The moved device sees and hears the call meanwhile,
/// and the move completes once a save gets through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_webtransport_device_sees_the_call_while_nobody_knows_whether_its_move_is_saved() {
    sees_the_call_unsaved(true).await;
}

async fn sees_the_call_unsaved(refused: bool) {
    let mut room = Room::open(4, true).await;
    let faults = room.f.server.service.switch_faults_for_test().unwrap();
    let calls = &mut [&mut room];
    let hold = faults.hold_next_busy_cut();
    let mut coming = Coming::begin(calls, "next", None).await;
    let decoded = coming.decode(calls).await;
    coming.ready(calls, decoded).await;
    tokio::time::timeout(Duration::from_secs(5), hold.at_cut())
        .await
        .expect("a first try to switch");
    let held = Duration::from_secs(3);
    let free = match refused {
        true => {
            faults.hold_outcomes(true);
            Instant::now() + held
        }
        false => hold_database(calls[0], held).await,
    };
    *coming.got.lock().unwrap() = Got::default();
    hold.try_the_cut();
    // The switch is done when the new device hears the person before it.
    let watched = calls[0].sender(calls[0].size - 1);
    let (tried, until) = (Instant::now(), Instant::now() + Duration::from_secs(2));
    while !coming.got.lock().unwrap().sound.contains_key(&watched) {
        assert!(Instant::now() < until, "the new device hears nobody");
        // A try that met a lock in use is tried again at its release.
        if let Ok(()) = tokio::time::timeout(Duration::from_millis(1), hold.found_busy()).await {
            hold.release();
        }
        hear_out(&mut coming.peer, Duration::from_millis(10)).await;
    }
    let heard = tried.elapsed();
    // A camera sends 25 pictures a second.
    hear_out(&mut coming.peer, Duration::from_millis(600)).await;
    let got = coming.got.lock().unwrap().clone();
    let sight = coming.sight.as_ref().map(|s| s.lock().unwrap().summary());
    assert!(Instant::now() < free, "the save was no longer held");
    assert!(
        got.pictures.get(&watched).is_some_and(|seen| *seen >= 5),
        "the moved device sees nothing while the save waits: {got:?} {sight:?}"
    );
    eprintln!(
        "CONTRACT-OBSERVATION unsaved, refused {refused}: the moved device heard after {heard:?} and saw {} pictures in 600 ms",
        got.pictures[&watched]
    );
    // The person who watches the mover hears and sees the new device from
    // the switch on too. The save that still waits holds neither back.
    let (watcher, new) = (1, calls[0].base + coming.index);
    let almost = tokio::time::Instant::from_std(free) - Duration::from_millis(150);
    attend_until(calls, almost).await;
    let unsaved = calls[0].people[watcher].got.lock().unwrap().clone();
    assert!(Instant::now() < free, "the save was no longer held");
    assert!(
        unsaved.sound.get(&new).is_some_and(|heard| *heard >= 50),
        "the watcher does not hear the new device while the save waits: {unsaved:?}"
    );
    assert!(
        unsaved.pictures.get(&new).is_some_and(|seen| *seen >= 25),
        "the watcher does not see the new device while the save waits: {unsaved:?}"
    );
    eprintln!(
        "CONTRACT-OBSERVATION unsaved, refused {refused}: the watcher heard {} packets and saw {} pictures of the new device before the save, longest time without a picture {:?}",
        unsaved.sound[&new], unsaved.pictures[&new], unsaved.picture_gap
    );
    tokio::time::sleep_until(free.into()).await;
    if refused {
        faults.hold_outcomes(false);
    }
    coming.complete(calls).await;
    check(calls, "next").await;
    room.close().await;
}

/// The switch is refused once for a lock that somebody else holds, and the
/// watched camera begins anew before the switch is tried again. The new device
/// is told of the picture that it goes on with, and the move completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_picture_that_begins_anew_between_two_tries_of_a_webtransport_switch_is_announced() {
    let mut room = Room::open(4, true).await;
    let faults = room.f.server.service.switch_faults_for_test().unwrap();
    let calls = &mut [&mut room];
    let hold = faults.hold_next_busy_cut();
    let mut coming = Coming::begin(calls, "next", None).await;
    let decoded = coming.decode(calls).await;
    coming.ready(calls, decoded).await;
    let limit = Duration::from_secs(5);
    tokio::time::timeout(limit, hold.at_cut())
        .await
        .expect("a first try to switch");
    let other = calls[0].people[2].connection.clone();
    let service = calls[0].f.server.service.clone();
    let lock = service
        .hold_media_transition_for_test(&calls[0].sid, &other)
        .unwrap();
    hold.try_the_cut();
    tokio::time::timeout(limit, hold.found_busy())
        .await
        .expect("a switch refused for the held lock");
    drop(lock);
    let sight = coming.sight.clone().unwrap();
    let stream = coming.moves[0].incoming.clone();
    let latest = || {
        let sight = sight.lock().unwrap();
        let mut notices = sight.notices.iter().rev();
        notices.find(|n| n.stream == stream).unwrap().clone()
    };
    let before = latest();
    calls[0].people[3].take.fetch_add(1, Ordering::Relaxed);
    // The camera sends its first new picture within 40 ms.
    hear_out(&mut coming.peer, Duration::from_millis(100)).await;
    hold.release();
    coming.complete(calls).await;
    let after = latest();
    assert!(after.revision > before.revision && after.ssrc != before.ssrc);
    check(calls, "next").await;
    ask(calls, "next").await;
    room.close().await;
}
