//! A WebTransport call with four people moves to another device twice. Each
//! person hears and sees the one before them, as in the release gate: the
//! person whom the move names has never heard or seen the one who moves.
use super::*;
use connect_client::{
    canonical::CanonicalHttpClient,
    session_control::{Action, Request},
};
use connect_protocol::{
    replacement_video::{ReplacementVideo, ReplacementVideoStream},
    transitions::{
        EffectState, OperationAction, OperationRecord, OperationState, TransitionCommand,
        TransitionIntent,
    },
};
use rvoip_uctp::substrate::{observe_rtp_datagram, pack, MediaDatagram};
use std::{collections::BTreeMap, sync::Mutex, time::Instant};

const SESSION: &str = "http3-media-session";
const PEOPLE: usize = 4;
const PICTURE: &[u8] = include_bytes!("../../fixtures/gate6-vp8-black-640x360.vp8");
/// Loud PCMU. Each device adds its own number.
const SOUND: u8 = 0x10;

/// What one device received since the last look, by the device that sent it.
#[derive(Default, Clone, Debug)]
struct Got {
    sound: BTreeMap<usize, usize>,
    pictures: BTreeMap<usize, usize>,
    /// The silence and the black picture that the server plays to a new device
    /// until it holds the call.
    silence: usize,
    black: usize,
    last: Option<Instant>,
    gap: Duration,
}

struct Device {
    peer: Http3Peer,
    connection: String,
    camera: String,
    /// The stream on which this device watches the person before.
    watches: String,
    got: Arc<Mutex<Got>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

fn can() -> Value {
    let mut can = caps();
    can["video_codecs"] = json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
    can
}

fn handle(frame: &Envelope, id: &str) -> u16 {
    let streams = &frame.original()["payload"]["substrate_setup"]["streams"];
    let mut streams = streams.as_array().unwrap().iter();
    let stream = streams.find(|s| s["strm_id"] == id);
    stream.unwrap()["stream_local_id"].as_u64().unwrap() as u16
}

/// Send this device's own sound and picture until the call is over.
fn talk(peer: &Http3Peer, device: usize, voice: u16, camera: u16) -> tokio::task::JoinHandle<()> {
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
                // The last byte names the sender; no decoder reads it.
                let picture = [&[0x10], PICTURE, &[device as u8]].concat();
                streams.push((camera, packet(0x80 | 96, 1800, 1, &picture)));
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

fn listen(peer: &Http3Peer, got: Arc<Mutex<Got>>) -> tokio::task::JoinHandle<()> {
    let session = peer._session.clone();
    tokio::spawn(async move {
        while let Ok(bytes) = session.read_datagram().await {
            let Ok(datagram) = observe_rtp_datagram(&bytes) else {
                continue;
            };
            let raw = datagram.rtp.packet().serialize().unwrap();
            let (kind, body) = (raw[1] & 0x7f, &raw[12..]);
            let mut got = got.lock().unwrap();
            if kind == 96 {
                match body[1..].strip_prefix(PICTURE).expect("a whole picture") {
                    [] => got.black += 1,
                    [from] => *got.pictures.entry(usize::from(*from)).or_default() += 1,
                    other => panic!("{other:?}"),
                }
            } else if body[0] == 0xff {
                got.silence += 1;
            } else if (SOUND..SOUND + 8).contains(&body[0]) {
                let now = Instant::now();
                if let Some(last) = got.last.replace(now) {
                    got.gap = got.gap.max(now - last);
                }
                *got.sound.entry(usize::from(body[0] - SOUND)).or_default() += 1;
            }
        }
    })
}

/// A signed device of `identity` with its own key.
fn device(
    f: &Fixture,
    identity: &str,
    name: &str,
    index: usize,
) -> (CanonicalClientConfig, String) {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["connection.replace".into(), "stream.subscribe".into()]);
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
    f: Fixture,
    cid: String,
    people: Vec<Device>,
    retired: Vec<Device>,
}

impl Room {
    async fn open() -> Self {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "warn".into()),
            )
            .with_test_writer()
            .try_init();
        let f = fixture("EdDSA").await;
        let mut identities = vec![f.client.identity_id.clone(), f.peer.identity_id.clone()];
        for name in ["wt-three", "wt-four"] {
            identities.push(f.server.store.create_identity(name).unwrap().id);
        }
        endpoint_caps(&f, &f.client, 0, vec!["audio".into(), "video".into()]);
        let mut configs = vec![f.client.clone()];
        for (index, identity) in identities.iter().enumerate().skip(1) {
            configs.push(device(&f, identity, &format!("wt-{index}"), index).0);
        }
        let (cid, participants) = Self::invite(&f, &identities, &configs).await;
        let mut people = Vec::new();
        for (index, config) in configs.iter().enumerate() {
            people.push(Self::join(&f, &cid, index, config).await);
        }
        let mut room = Self {
            f,
            cid,
            people,
            retired: Vec::new(),
        };
        for to in 0..PEOPLE {
            let from = Self::before(to);
            let camera = room.people[from].camera.clone();
            room.people[to].watches = camera.clone();
            let choice = json!({"subscriptions":[
                {"from_participant":participants[from],"kinds":["audio"]},
                {"strm_id":camera}
            ]});
            room.command(
                to,
                "stream.subscribe",
                &format!("wt-select-{to}"),
                1,
                choice,
            )
            .await;
        }
        room.check("before the move").await;
        room
    }

    fn before(person: usize) -> usize {
        (person + PEOPLE - 1) % PEOPLE
    }

    async fn invite(
        f: &Fixture,
        identities: &[String],
        configs: &[CanonicalClientConfig],
    ) -> (String, Vec<String>) {
        let media = json!({"audio":["g.711-mu"],"video":["vp8"]});
        let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
        let mut input =
            connect_client::conversations::CreateRequest::persistent(identities[1..].to_vec());
        input.tenant_id = Some("tnt_default".into());
        let room = client.create_conversation("wt-ring", input).await.unwrap();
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
            .session_command(request("wt-invite".into(), None, action))
            .await
            .unwrap();
        for (index, config) in configs[1..].iter().enumerate() {
            let mut http = canonical_http_config(f);
            http.credential = config.credential.clone();
            let action = Action::Accept {
                capabilities: media.clone(),
            };
            let operation = format!("wt-accept-{index}");
            CanonicalHttpClient::open(http)
                .await
                .unwrap()
                .session_command(request(operation, Some(index as u64), action))
                .await
                .unwrap();
        }
        client.shutdown().await.unwrap();
        (room.id, participants)
    }

    async fn join(f: &Fixture, cid: &str, index: usize, config: &CanonicalClientConfig) -> Device {
        let mut peer = Http3Peer::open_config(f, config).await;
        let (voice, camera) = (format!("wt-voice-{index}"), format!("wt-camera-{index}"));
        let (connection, operation) = (
            format!("wt-connection-{index}"),
            format!("wt-offer-{index}"),
        );
        let offer = json!({"substrate":"webtransport","capabilities":can(),"streams_offered":[
            {"id":voice,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
            {"id":camera,"kind":"video","direction":"sendonly","codec_preferences":["vp8"]}]});
        let answer = negotiate(&mut peer, cid, &connection, &operation, offer).await;
        peer.completed(cid, &operation).await;
        let got = Arc::new(Mutex::new(Got::default()));
        Device {
            tasks: vec![
                talk(
                    &peer,
                    index,
                    handle(&answer, &voice),
                    handle(&answer, &camera),
                ),
                listen(&peer, got.clone()),
            ],
            peer,
            connection,
            camera,
            watches: String::new(),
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
        revision: u64,
        payload: Value,
    ) {
        let Device {
            peer, connection, ..
        } = &mut self.people[person];
        let mut request = envelope(kind, payload);
        scopes(&mut request, &self.cid, operation, connection);
        request["expected_revision"] = json!(revision);
        let id = peer.send(request, true).await;
        loop {
            let frame = peer.read().await;
            assert_ne!(frame.kind(), "error", "{:?}", frame.original());
            if frame.kind() == "connection.offer" {
                confirm(peer, &self.cid, connection, operation, &frame).await;
                break;
            }
            // Without new parameters the acknowledgement is the last word.
            if frame.kind() == "ack" && frame.original()["in_reply_to"] == id {
                continue;
            }
        }
        peer.completed(&self.cid, operation).await;
    }

    /// The number of the device that the person at `index` uses at present.
    fn sender(&self, index: usize) -> usize {
        match (index, self.retired.len()) {
            (0, moves @ 1..) => PEOPLE + moves - 1,
            _ => index,
        }
    }

    fn clear(&self) {
        for device in self.people.iter().chain(&self.retired) {
            *device.got.lock().unwrap() = Got::default();
        }
    }

    /// Everybody sends at once. Each person receives the one before them and
    /// nobody else, and a device that no longer holds the call receives
    /// nothing.
    async fn check(&self, when: &str) {
        tokio::time::sleep(Duration::from_millis(400)).await;
        self.clear();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        for (to, device) in self.people.iter().enumerate() {
            let got = device.got.lock().unwrap().clone();
            let from = self.sender(Self::before(to));
            let sound: Vec<_> = got.sound.keys().copied().collect();
            let pictures: Vec<_> = got.pictures.keys().copied().collect();
            assert_eq!(
                (sound, pictures),
                (vec![from], vec![from]),
                "{when}: {to} receives {from} and nobody else: {got:?}"
            );
            assert!(got.sound[&from] >= 30, "{when}: {to} hears: {got:?}");
            assert!(got.pictures[&from] >= 10, "{when}: {to} sees: {got:?}");
        }
        for device in &self.retired {
            let got = device.got.lock().unwrap().clone();
            assert!(
                got.sound.is_empty() && got.pictures.is_empty(),
                "{when}: {got:?}"
            );
        }
    }

    async fn revision(&mut self) -> u64 {
        use connect_client::events::SnapshotItem;
        let peer = &mut self.people[1].peer;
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
                if let Ok(SnapshotItem::Session(session)) = serde_json::from_value(item) {
                    found = Some(session.topology_revision);
                }
            }
        }
    }

    /// The first person moves to a new device. The fourth, whom they hear and
    /// see, is the one the command names; the second comes along.
    async fn move_to(&mut self, step: &str) {
        let index = PEOPLE + self.retired.len();
        let identity = self.f.client.identity_id.clone();
        let (config, endpoint) = device(&self.f, &identity, step, index);
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("connection.replace".into());
        let until = chrono::Utc::now().timestamp() + 600;
        let key = self.f.server.store.issue(&identity, scope, until).unwrap();
        let mut http = canonical_http_config(&self.f);
        http.credential = key.token;
        let mut controller = CanonicalHttpClient::open(http).await.unwrap();
        let revision = self.revision().await;
        let (voice, camera, incoming) = (
            format!("{step}-voice"),
            format!("{step}-camera"),
            format!("{step}-incoming"),
        );
        self.clear();
        let old = &self.people[0];
        let command = TransitionCommand {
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
        let cid = self.cid.clone();
        let (_, record) = operation_reaches(&mut controller, &cid, step, &["preparing"]).await;
        let connection = format!("replacement_{}", record);
        let mut peer = Http3Peer::open_config(&self.f, &config).await;
        let offer = |profile: &str| {
            json!({"substrate":"webtransport","capabilities":can(),"streams_offered":[
                {"id":voice,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
                {"id":camera,"kind":"video","direction":"sendonly","codec_preferences":["vp8"]},
                {"id":incoming,"kind":"video","direction":"recvonly","codec_preferences":["vp8"]}],
                "replacement_preparation":{"profile":profile,"operation_record_id":record}})
        };
        let mut allocation = envelope(
            "connection.offer",
            offer("connect-replacement-preparation-v1"),
        );
        scopes(&mut allocation, &self.cid, step, &connection);
        allocation["expected_revision"] = json!(0);
        let id = peer.send(allocation, true).await;
        loop {
            let frame = peer.read().await;
            assert_ne!(frame.kind(), "error", "{:?}", frame.original());
            if frame.kind() == "ack" && frame.original()["in_reply_to"] == id {
                break;
            }
        }
        let media = offer("connect-replacement-media-v1");
        let (cid, begun) = (self.cid.clone(), media.clone());
        let answer = negotiate(&mut peer, &cid, &connection, step, begun).await;
        let got = Arc::new(Mutex::new(Got::default()));
        let tasks = vec![
            talk(
                &peer,
                index,
                handle(&answer, &voice),
                handle(&answer, &camera),
            ),
            listen(&peer, got.clone()),
        ];
        let until = Instant::now() + Duration::from_secs(5);
        let (sound, pictures) = loop {
            let seen = got.lock().unwrap().clone();
            // It is shown the picture that it will watch, and no sound.
            let shown: usize = seen.pictures.values().sum();
            assert!(
                seen.sound.is_empty() && seen.pictures.keys().all(|from| *from == 3),
                "{step}: the call reaches the new device before the move: {seen:?}"
            );
            if seen.silence >= 3 && shown >= 1 {
                break (seen.silence * 160, shown);
            }
            assert!(Instant::now() < until, "{step}: private preview {seen:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        // Until the switch nobody receives the new device.
        for (to, device) in self.people.iter().enumerate() {
            let seen = device.got.lock().unwrap().clone();
            assert!(
                !seen.sound.contains_key(&index) && !seen.pictures.contains_key(&index),
                "{step}: {to} already receives the new device: {seen:?}"
            );
        }
        let mut readiness =
            answer.original()["payload"]["replacement_preparation"]["readiness"].clone();
        readiness["audio"] = json!({"stream_id":voice,"decoded_samples":sound});
        readiness["video"] = json!({"stream_id":incoming,"decoded_frames":pictures,"decoded_keyframes":pictures,"decoder_startup":"fresh-peer-first-decoded-frame"});
        let mut ready = envelope("connection.offer", media);
        ready["payload"]["replacement_preparation"]["profile"] =
            json!("connect-replacement-ready-v1");
        ready["payload"]["replacement_preparation"]["readiness"] = readiness;
        scopes(&mut ready, &cid, step, &connection);
        ready["expected_revision"] = json!(0);
        peer.send(ready, true).await;
        operation_reaches(&mut controller, &cid, step, &["completed"]).await;
        for uninvolved in [2, 3] {
            let gap = self.people[uninvolved].got.lock().unwrap().gap;
            assert!(
                gap <= Duration::from_millis(200),
                "{step}: {uninvolved} heard nothing for {gap:?}"
            );
        }
        let new = Device {
            peer,
            connection,
            camera,
            watches: incoming,
            got,
            tasks,
        };
        let old = std::mem::replace(&mut self.people[0], new);
        self.retired.push(old);
    }

    async fn close(self) {
        for mut device in self.people.into_iter().chain(self.retired) {
            for task in device.tasks.drain(..) {
                task.abort();
            }
            drop(device.peer);
        }
        self.f.server.shutdown().await.unwrap();
    }
}

/// Offer streams and confirm the parameters that the server asks for.
async fn negotiate(
    peer: &mut Http3Peer,
    cid: &str,
    connection: &str,
    operation: &str,
    payload: Value,
) -> Envelope {
    let mut offer = envelope("connection.offer", payload);
    scopes(&mut offer, cid, operation, connection);
    offer["expected_revision"] = json!(0);
    let id = peer.send(offer, true).await;
    let mut answer = None;
    loop {
        let frame = peer.read().await;
        assert_ne!(frame.kind(), "error", "{:?}", frame.original());
        match frame.kind() {
            "connection.answer" if frame.original()["in_reply_to"] == id => answer = Some(frame),
            "connection.offer" => {
                confirm(peer, cid, connection, operation, &frame).await;
                return answer.expect("the answer comes first");
            }
            _ => {}
        }
    }
}

async fn confirm(
    peer: &mut Http3Peer,
    cid: &str,
    connection: &str,
    operation: &str,
    asked: &Envelope,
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
        json!({"by_participant":p["by_participant"],"substrate":"webtransport","capabilities":can(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]}),
    );
    scopes(&mut answer, cid, operation, connection);
    answer["in_reply_to"] = json!(asked.id());
    peer.send(answer, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_webtransport_video_call_of_four_moves_twice_and_everybody_keeps_their_own() {
    let mut room = Room::open().await;
    for step in ["wt-next", "wt-last"] {
        room.move_to(step).await;
        room.check(step).await;
    }
    room.close().await;
}
