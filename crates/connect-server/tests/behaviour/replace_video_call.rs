//! A video call with more than two people moves to another device. Who hears
//! whom and who sees whom stays the same for everybody, although the person
//! named by the move may never have listened to the device that moves.
use super::*;

#[path = "../support/canonical_native_connections/consultation/groups/replacement/decoded_readiness/video.rs"]
mod paint;

#[path = "replace_video_changes.rs"]
mod changes;
#[path = "video_call_revoked.rs"]
mod revoked;
use connect_client::{
    canonical::{
        CanonicalHttpClient, NativeDecodedVideoReadiness, NativeReplacementReady,
        NativeVideoDatagrams,
    },
    session_control::{Action, Request},
    NativeVideoPacket, VideoFrameAssembler,
};
use connect_protocol::{
    replacement_video::{ReplacementVideo, ReplacementVideoStream},
    transitions::TransitionIntent,
};
use rvoip_uctp::{
    substrate::{
        observe_rtp_datagram, observe_video_epoch_datagram, pack, MediaDatagram,
        VIDEO_FEEDBACK_PROFILE,
    },
    v2::Envelope,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

/// The person who moves is always the first one.
const MOVER: usize = 0;
/// What everybody's devices may do in the call.
const MAY: &[&str] = &[
    "stream.subscribe",
    "stream.unsubscribe",
    "connection.end",
    "connection.update",
];
const NAMES: [&str; 4] = ["video-one", "video-two", "video-three", "video-four"];
/// One whole VP8 picture that needs no earlier one.
const PICTURE: &[u8] = include_bytes!("../fixtures/gate6-vp8-black-640x360.vp8");
const PICTURE_EVERY: u32 = 2;

/// (who sends, who receives)
type Edges = BTreeSet<(usize, usize)>;

/// How the move is asked for.
#[derive(Clone, Copy)]
enum Asks {
    Http,
    Signed,
    /// The repository's Node SDK, in a process of its own.
    Node,
}

fn can() -> Value {
    let mut can = pcmu_capabilities();
    can["video_codecs"] = json!([{"name":"vp8","params":{"sample_rate":90000,"channels":0}}]);
    can
}

fn handle(frame: &Envelope, id: &str) -> u16 {
    frame.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["strm_id"] == id)
        .unwrap_or_else(|| panic!("no stream {id}: {:?}", frame.original()))["stream_local_id"]
        .as_u64()
        .unwrap() as u16
}

/// What one device received, by the handle of the stream.
#[derive(Default)]
struct Got {
    sound: usize,
    last_sound: Option<Instant>,
    /// The longest time without sound once there was some.
    gap: Duration,
    pictures: BTreeMap<u16, usize>,
    first: BTreeMap<u16, connect_client::NativeVideoFrame>,
}

struct Person {
    party: Party,
    /// The SDK's own reader for pictures, of a device with video feedback.
    video: Option<NativeVideoDatagrams>,
    voice: String,
    camera: String,
    camera_handle: u16,
    picture: u16,
    /// Whose camera arrives on which handle.
    watches: BTreeMap<usize, u16>,
    credential: String,
    participant: String,
    identity: String,
}

impl Person {
    fn show(&mut self) {
        if self.camera_handle == 0 {
            return;
        }
        self.picture = self.picture.wrapping_add(1);
        let mut rtp = vec![0x80, 0x80 | 96];
        rtp.extend_from_slice(&self.picture.to_be_bytes());
        rtp.extend_from_slice(&(u32::from(self.picture) * 3600).to_be_bytes());
        rtp.extend_from_slice(&self.party.ssrc.wrapping_add(1).to_be_bytes());
        rtp.push(0x10);
        rtp.extend_from_slice(PICTURE);
        let _ = self
            .party
            .client
            .send_native_media_datagram(&pack(&MediaDatagram {
                flags: 0,
                stream_local_id: self.camera_handle,
                seq: u32::from(self.picture),
                payload: rtp.into(),
            }));
    }

    /// Send if `sends`, and write down everything that arrives.
    async fn take_part(&mut self, sends: bool, stop: &AtomicBool) -> Got {
        let mut got = Got::default();
        let mut assemblers: BTreeMap<u16, VideoFrameAssembler> = BTreeMap::new();
        let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut frames = 0u32;
        while !stop.load(Ordering::Acquire) {
            tokio::select! {
                _ = tick.tick() => if sends {
                    let _ = self.party.speak();
                    frames += 1;
                    if frames % PICTURE_EVERY == 0 {
                        self.show();
                    }
                },
                received = read(&mut self.party.client, &mut self.video) => {
                    let Ok(bytes) = received else {
                        // A device that lost the call hears nothing more.
                        tokio::time::sleep(AUDIO_FRAME_PERIOD).await;
                        continue;
                    };
                    got.receive(&bytes, &mut assemblers);
                }
            }
        }
        got
    }
}

/// The next packet that the device may use. With video feedback the SDK gives a
/// picture out only behind the server's signed notice of where it begins.
async fn read(
    client: &mut CanonicalClient,
    video: &mut Option<NativeVideoDatagrams>,
) -> connect_client::Result<Vec<u8>> {
    match video {
        Some(video) => video.receive().await.map(|packet| packet.bytes),
        None => client.receive_native_media_datagram().await,
    }
}

impl Got {
    fn receive(&mut self, bytes: &[u8], assemblers: &mut BTreeMap<u16, VideoFrameAssembler>) {
        if let Some((_, payload, _)) = pcmu_payload(bytes) {
            if audible(&payload) {
                let now = Instant::now();
                if let Some(last) = self.last_sound.replace(now) {
                    self.gap = self.gap.max(now - last);
                }
                self.sound += 1;
            }
            return;
        }
        let tagged = observe_video_epoch_datagram(bytes).map(|p| (p.stream_local_id, p.rtp));
        let plain = || observe_rtp_datagram(bytes).map(|p| (p.stream_local_id, p.rtp));
        let Ok((stream, rtp)) = tagged.or_else(|_| plain()) else {
            return;
        };
        let raw = rtp.packet().serialize().unwrap().to_vec();
        let video = NativeVideoPacket::parse(raw).unwrap();
        if video.payload_type != 96 {
            return;
        }
        if let Ok(Some(frame)) = assemblers.entry(stream).or_default().push(&video) {
            assert_eq!(frame.encoded.as_slice(), PICTURE);
            assert!(frame.keyframe);
            self.first.entry(stream).or_insert(frame);
            *self.pictures.entry(stream).or_default() += 1;
        }
    }
}

struct Room {
    host: Host,
    cid: String,
    people: Vec<Person>,
    sound: Edges,
    sight: Edges,
    reader: CanonicalClientConfig,
    controller: Controller,
    /// The identity whose device moves.
    mover: String,
    /// The same person's signed connection, which asks as the release gate does.
    signed: CanonicalClient,
    /// Devices that held the call before.
    retired: Vec<Person>,
    /// The device on which the mover began, with its login and its endpoint.
    first: (CanonicalClientConfig, String),
    /// The next device uses video feedback, as the browser and Node SDKs do.
    feedback: bool,
}

impl Room {
    async fn open(count: usize, sound: &[(usize, usize)], sight: &[(usize, usize)]) -> Self {
        Self::open_as(true, count, sound, sight).await
    }

    /// The first person, whose device moves, owns the conversation or is a
    /// guest in it. The second one owns it then.
    async fn open_as(
        owns: bool,
        count: usize,
        sound: &[(usize, usize)],
        sight: &[(usize, usize)],
    ) -> Self {
        // RUST_LOG shows why the server refused a step.
        if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_test_writer()
                .try_init();
        }
        let host = Host::start("EdDSA").await;
        let mut identities = vec![
            host.owner.identity_id.clone(),
            host.peer.identity_id.clone(),
        ];
        if !owns {
            identities.swap(0, 1);
        }
        for name in &NAMES[2..count.max(2)] {
            identities.push(host.server().store.create_identity(name).unwrap().id);
        }
        let (cid, participants) = Self::invite(&host, &identities).await;
        let mut people = Vec::new();
        let mut first = None;
        for (index, identity) in identities.iter().enumerate() {
            let name = NAMES[index];
            let (config, endpoint) =
                host.device_that_can(identity, name, MAY, 600, &["audio", "video"]);
            if index == MOVER {
                first = Some((config.clone(), endpoint));
            }
            let mut client = CanonicalClient::open(config.clone()).await.unwrap();
            let (voice, camera) = (format!("{name}-voice"), format!("{name}-camera"));
            let offer = json!({"substrate":"quic","capabilities":can(),"streams_offered":[
                {"id":voice,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
                {"id":camera,"kind":"video","direction":"sendonly","codec_preferences":["vp8"]}
            ]});
            let operation = format!("{name}-offer");
            let answer = offer_media(&mut client, (&cid, SESSION), &operation, name, offer).await;
            wait_completed(&host, &config.credential, &cid, &operation).await;
            people.push(Person {
                video: None,
                party: Party::new(
                    client,
                    name,
                    handle(&answer, &voice),
                    0x7669_0001 + ((index as u32) << 8),
                ),
                camera_handle: handle(&answer, &camera),
                voice,
                camera,
                picture: 0,
                watches: BTreeMap::new(),
                credential: config.credential,
                participant: participants[index].clone(),
                identity: identity.clone(),
            });
        }
        let (reader, _) = host.device(&host.owner.identity_id, "video-reader", &[]);
        let mover = identities[MOVER].clone();
        let key = host.issue(&mover, REPLACE_OPS);
        let config = host.http_config(&key.token);
        let controller = Controller::from_config(config, &host.server().store, mover.clone()).await;
        let (asks, _) = host.device(&mover, "video-controller", REPLACE_OPS);
        let signed = CanonicalClient::open(asks).await.unwrap();
        let mut room = Self {
            host,
            cid,
            people,
            sound: sound.iter().copied().collect(),
            sight: sight.iter().copied().collect(),
            reader,
            controller,
            mover,
            signed,
            retired: Vec::new(),
            first: first.unwrap(),
            feedback: false,
        };
        for to in 0..count {
            room.select(to, 1).await;
        }
        room.start().await;
        room.check("before the move").await;
        room
    }

    async fn invite(host: &Host, identities: &[String]) -> (String, Vec<String>) {
        let mut owner = CanonicalClient::open(host.owner.clone()).await.unwrap();
        let mut others = identities.to_vec();
        others.retain(|identity| *identity != host.owner.identity_id);
        let mut input = connect_client::conversations::CreateRequest::persistent(others.clone());
        input.tenant_id = Some(TENANT.into());
        let room = owner
            .create_conversation("video-room", input)
            .await
            .unwrap();
        let mut participants: Vec<_> = room
            .participants
            .iter()
            .filter(|p| others.contains(&p.identity_id))
            .map(|p| p.participant_id.clone())
            .collect();
        participants.sort();
        let media = json!({"audio":["g.711-mu"],"video":["vp8"]});
        let request = |operation: String, revision: Option<u64>, action: Action| Request {
            operation_id: operation,
            conversation_id: room.id.clone(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: revision,
            action,
        };
        owner
            .session_command(request(
                "video-invite".into(),
                None,
                Action::Invite {
                    participants,
                    medium: "voice+video".into(),
                    intent: "conference".into(),
                    capabilities: media.clone(),
                },
            ))
            .await
            .unwrap();
        for (index, identity) in others.iter().enumerate() {
            let key = host.issue(identity, &[]);
            let mut accept = CanonicalHttpClient::open(host.http_config(&key.token))
                .await
                .unwrap();
            accept
                .session_command(request(
                    format!("video-accept-{index}"),
                    Some(index as u64),
                    Action::Accept {
                        capabilities: media.clone(),
                    },
                ))
                .await
                .unwrap();
            let told = receive_control(&mut owner).await.unwrap();
            assert_eq!(told.kind(), "session.accept", "{:?}", told.original());
        }
        let _ = owner.shutdown().await;
        let of = |identity: &String| {
            let member = room
                .participants
                .iter()
                .find(|p| &p.identity_id == identity);
            member.unwrap().participant_id.clone()
        };
        (room.id.clone(), identities.iter().map(of).collect())
    }

    /// Make the selection of `to` in the call what `sound` and `sight` say.
    async fn select(&mut self, to: usize, revision: u64) {
        let from = |edges: &Edges| {
            edges
                .iter()
                .filter(|(_, listener)| *listener == to)
                .map(|(from, _)| *from)
                .collect::<Vec<_>>()
        };
        let (heard, seen) = (from(&self.sound), from(&self.sight));
        let wanted: Vec<Value> = heard
            .iter()
            .map(|p| &self.people[*p].voice)
            .chain(seen.iter().map(|p| &self.people[*p].camera))
            .map(|stream| json!({"strm_id":stream}))
            .collect();
        if wanted.is_empty() {
            return;
        }
        let cameras: Vec<_> = seen
            .iter()
            .map(|p| (*p, self.people[*p].camera.clone()))
            .collect();
        let person = &mut self.people[to];
        let connection = person.party.connection.clone();
        let negotiated = subscribe_to(
            &mut person.party.client,
            &self.cid,
            &connection,
            &format!("{connection}-selects-{revision}"),
            revision,
            &json!(wanted),
            &can(),
        )
        .await;
        for (source, camera) in cameras {
            let offer = negotiated.as_ref().expect("a camera needs a new stream");
            person.watches.insert(source, handle(offer, &camera));
        }
    }

    async fn state(&mut self) -> String {
        use connect_protocol::events::SnapshotItem;
        let page = self.people[1]
            .party
            .client
            .conversation_snapshot(
                &self.cid,
                serde_json::from_value(json!({"limit":100})).unwrap(),
            )
            .await
            .unwrap();
        page.items
            .into_iter()
            .find_map(|item| match serde_json::from_value(item).unwrap() {
                SnapshotItem::Session(s) if s.id == SESSION => Some(s.state),
                _ => None,
            })
            .expect("signed Session view")
    }

    /// The call begins once everybody's sound and picture has arrived.
    async fn start(&mut self) {
        let until = Instant::now() + Duration::from_secs(10);
        while self.state().await != "active" {
            assert!(Instant::now() < until, "the call never started");
            self.together(&BTreeSet::new(), Duration::from_millis(300), true)
                .await;
        }
    }

    /// Everybody listens for `time`; those in `senders`, or everybody if
    /// `all`, also speak and show their picture.
    async fn together(&mut self, senders: &BTreeSet<usize>, time: Duration, all: bool) -> Vec<Got> {
        let stop = AtomicBool::new(false);
        let count = self.people.len();
        let devices = self
            .people
            .iter_mut()
            .chain(self.retired.iter_mut())
            .enumerate()
            .map(|(index, person)| person.take_part(all || senders.contains(&index), &stop));
        let ((), got) = tokio::join!(
            async {
                tokio::time::sleep(time).await;
                stop.store(true, Ordering::Release);
            },
            futures_util::future::join_all(devices),
        );
        assert_eq!(got.len(), count + self.retired.len());
        got
    }

    /// One device after the other sends. Exactly the people who chose it hear
    /// it, and exactly those who chose its camera see it. A device that no
    /// longer holds the call neither reaches anybody nor receives anything.
    async fn check(&mut self, when: &str) {
        let count = self.people.len();
        for from in 0..count + self.retired.len() {
            // What was on its way is not counted. A busy computer can be late
            // with it, so everybody must have been quiet once.
            for _ in 0..10 {
                let left = self
                    .together(&BTreeSet::new(), Duration::from_millis(150), false)
                    .await;
                if (left.iter()).all(|got| got.sound == 0 && got.pictures.is_empty()) {
                    break;
                }
            }
            let got = self
                .together(&BTreeSet::from([from]), Duration::from_millis(900), false)
                .await;
            for (to, got) in got.iter().enumerate() {
                let case = format!("{when}: {from}→{to}");
                let (hears, sees) = if from < count && to < count {
                    (
                        self.sound.contains(&(from, to)),
                        self.sight.contains(&(from, to)),
                    )
                } else {
                    (false, false)
                };
                assert_eq!(got.sound >= 5, hears, "{case}: sound {}", got.sound);
                assert!(hears || got.sound == 0, "{case}: sound {}", got.sound);
                let pictures: usize = got.pictures.values().sum();
                assert_eq!(pictures >= 3, sees, "{case}: pictures {:?}", got.pictures);
                assert!(sees || pictures == 0, "{case}: pictures {:?}", got.pictures);
                if sees {
                    let expected = self.people[to].watches[&from];
                    assert_eq!(
                        got.pictures.keys().copied().collect::<Vec<_>>(),
                        [expected],
                        "{case}: the picture stays on the stream it was on"
                    );
                }
            }
        }
    }

    /// Move the first person to a new device while everybody goes on talking.
    /// `retained` is the person whom the command names.
    async fn begin(&mut self, step: &str, retained: usize) -> (Next, TransitionCommand) {
        let device = (self.host).device_that_can(&self.mover, step, MAY, 600, &["audio", "video"]);
        let watched = self.watched_by_the_mover();
        self.begin_with(step, retained, device, &watched).await
    }

    fn watched_by_the_mover(&self) -> Vec<usize> {
        let watched = self.sight.iter().filter(|(_, to)| *to == MOVER);
        watched.map(|(from, _)| *from).collect()
    }

    /// The command names a stream of the new device for each camera in
    /// `mapped`.
    async fn begin_with(
        &mut self,
        step: &str,
        retained: usize,
        (config, endpoint): (CanonicalClientConfig, String),
        mapped: &[usize],
    ) -> (Next, TransitionCommand) {
        let revision = topology_revision(&self.reader, &self.cid).await;
        let mut command = replace_command(step, &self.cid, revision, &endpoint);
        command.connection_id = Some(self.people[MOVER].party.connection.clone());
        let next = Next {
            client: CanonicalClient::open(config.clone()).await.unwrap(),
            feedback: self.feedback,
            video: None,
            credential: config.credential,
            voice: format!("{step}-voice"),
            camera: format!("{step}-camera"),
            incoming: mapped
                .iter()
                .map(|who| (*who, format!("{step}-incoming-{who}"), 0))
                .collect(),
            retained,
            shows: !self.sight.is_empty(),
            handles: [0; 2],
            scope: None,
            sequence: 0,
            clock: Instant::now(),
        };
        command.intent = TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            retained_connid: self.people[retained].party.connection.clone(),
            // A call in which nobody watches anybody moves as sound alone.
            video: next.shows.then(|| ReplacementVideo {
                publications: vec![ReplacementVideoStream {
                    previous: self.people[MOVER].camera.clone(),
                    replacement: next.camera.clone(),
                }],
                receivers: next
                    .incoming
                    .iter()
                    .map(|(who, stream, _)| ReplacementVideoStream {
                        previous: self.receiver(*who),
                        replacement: stream.clone(),
                    })
                    .collect(),
            }),
        };
        (next, command)
    }

    /// The stream on which the mover's present device watches `source`.
    fn receiver(&self, source: usize) -> String {
        let mover = &self.people[MOVER];
        if mover.party.connection == NAMES[MOVER] {
            return self.people[source].camera.clone();
        }
        // A device that took the call over named this stream itself.
        let step = mover.voice.strip_suffix("-voice").unwrap();
        format!("{step}-incoming-{source}")
    }

    /// From now on the second person is the one whose device moves. Only for a
    /// call without pictures: a moved camera's stream has another name.
    async fn the_other_person_moves_next(&mut self) {
        assert!(self.sight.is_empty());
        self.people.swap(MOVER, 1);
        self.sound = (self.sound.iter())
            .map(|(from, to)| (1 - from, 1 - to))
            .collect();
        self.mover = self.people[MOVER].identity.clone();
        let key = self.host.issue(&self.mover, REPLACE_OPS);
        let config = self.host.http_config(&key.token);
        let store = &self.host.server().store;
        self.controller = Controller::from_config(config, store, self.mover.clone()).await;
    }

    async fn move_to(&mut self, step: &str, retained: usize, asks: Asks) -> Vec<Got> {
        let (mut next, command) = self.begin(step, retained).await;
        let people = self.people.iter_mut().chain(self.retired.iter_mut());
        let (controller, signed) = (&mut self.controller, &mut self.signed);
        let mut node = matches!(asks, Asks::Node).then(|| {
            let name = format!("{step}-node");
            let (config, _) = self.host.device(&self.mover, &name, REPLACE_OPS);
            let config = connect_client::sdk::ClientConfig {
                application: Some(self.host.http_config(&config.credential)),
                control: config,
                tenant_id: TENANT.to_owned().try_into().unwrap(),
                native_video_feedback: false,
            };
            NodeSdk::start(&self.host.temp.path().join(name), &config, &command)
        });
        let work = async {
            match asks {
                Asks::Http => controller.http.transition(command.clone()).await.map(drop),
                Asks::Signed => signed.transition(command.clone()).await.map(drop),
                Asks::Node => {
                    node.as_mut().unwrap().phase("accepted").await;
                    Ok(())
                }
            }
            .unwrap_or_else(|error| panic!("{step} refused: {error:?}"));
            let prepared = wait_preparing(controller, &command).await;
            next.prepare(&command, &prepared).await;
            // The new device goes on sending all the time.
            let done = tokio::select! {
                done = wait_terminal(controller, &command) => done,
                () = next.keep_talking(Duration::from_secs(20)) => panic!("{step} never ended"),
            };
            next.keep_talking(Duration::from_millis(400)).await;
            if let Some(node) = node.as_mut() {
                let told = node.phase("completed").await;
                assert_eq!(
                    told["connection"].as_str(),
                    next.scope.as_ref().unwrap().connection_id.as_deref()
                );
            }
            done
        };
        let (done, mut got) = while_talking(people, work).await;
        assert_eq!(state_of(&done), "completed", "{step}: {done:?}");
        if let Some(node) = node {
            node.finish().await;
        }
        got.truncate(self.people.len());
        let old = std::mem::replace(&mut self.people[MOVER], next.person(&self.sight));
        self.people[MOVER].participant = old.participant.clone();
        self.retired.push(old);
        got
    }

    async fn close(self) {
        for person in self.people.into_iter().chain(self.retired) {
            let _ = person.party.client.shutdown().await;
        }
        let _ = self.signed.shutdown().await;
        self.host.finish().await;
    }
}

/// The Node SDK, which asks for one move and waits for its result.
struct NodeSdk {
    process: tokio::process::Child,
    lines: tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>,
}

impl NodeSdk {
    fn start(
        directory: &Path,
        config: &connect_client::sdk::ClientConfig,
        command: &TransitionCommand,
    ) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let write = |name: &str, bytes: &[u8]| {
            let path = directory.join(name);
            connect_server::cli::init::private_write(&path, bytes).unwrap();
            path
        };
        std::fs::create_dir(directory).unwrap();
        let config = write("client.toml", toml::to_string(config).unwrap().as_bytes());
        let spec = json!({
            "sdk": root.join("../../sdk/typescript/dist/index.js"),
            "executable": env!("CARGO_BIN_EXE_connect"),
            "config": config,
            "command": command,
        });
        let spec = write("spec.json", spec.to_string().as_bytes());
        let mut process = tokio::process::Command::new("node")
            .arg(root.join("tests/fixtures/node-video-move.mjs"))
            .arg(spec)
            .kill_on_drop(true)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let output = tokio::io::BufReader::new(process.stdout.take().unwrap());
        Self {
            process,
            lines: tokio::io::AsyncBufReadExt::lines(output),
        }
    }

    async fn phase(&mut self, expected: &str) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(20), self.lines.next_line());
        let line = line.await.expect(expected).unwrap().expect(expected);
        let phase: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(phase["phase"], expected);
        phase
    }

    async fn finish(mut self) {
        let end = tokio::time::timeout(Duration::from_secs(20), self.process.wait());
        assert!(end.await.expect("the Node SDK closes").unwrap().success());
    }
}

/// Everybody goes on talking and showing their picture until `work` is done.
async fn while_talking<T>(
    people: impl Iterator<Item = &mut Person>,
    work: impl std::future::Future<Output = T>,
) -> (T, Vec<Got>) {
    let stop = AtomicBool::new(false);
    let devices = people.map(|person| person.take_part(true, &stop));
    let work = async {
        let done = work.await;
        stop.store(true, Ordering::Release);
        done
    };
    tokio::join!(work, futures_util::future::join_all(devices))
}

/// The new device, from its first offer until it holds the call.
struct Next {
    client: CanonicalClient,
    feedback: bool,
    video: Option<NativeVideoDatagrams>,
    credential: String,
    voice: String,
    camera: String,
    /// Whose camera arrives on which stream, and its handle.
    incoming: Vec<(usize, String, u16)>,
    retained: usize,
    /// It has a camera. Without one the second handle stays zero.
    shows: bool,
    /// Of the voice and the camera.
    handles: [u16; 2],
    scope: Option<CommandScope>,
    sequence: u16,
    clock: Instant,
}

impl Next {
    fn offer(&self) -> Value {
        let mut streams = vec![
            json!({"id":self.voice,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}),
        ];
        if self.shows {
            streams.push(json!({"id":self.camera,"kind":"video","direction":"sendonly","codec_preferences":["vp8"]}));
        }
        for (_, incoming, _) in &self.incoming {
            streams.push(json!({"id":incoming,"kind":"video","direction":"recvonly","codec_preferences":["vp8"]}));
        }
        let mut can = can();
        if self.feedback {
            can["video_feedback"] = json!(VIDEO_FEEDBACK_PROFILE);
        }
        json!({"substrate":"quic","capabilities":can,"streams_offered":streams})
    }

    /// The documented steps of a target: allocate, begin media, decode the
    /// private sound and picture, and say so.
    async fn prepare(&mut self, command: &TransitionCommand, prepared: &OperationUpdated) {
        let ready = self.decode(command, prepared).await;
        self.client
            .confirm_native_replacement_ready(&ready)
            .await
            .unwrap();
    }

    /// Everything up to the point where the new device could say so.
    async fn decode(
        &mut self,
        command: &TransitionCommand,
        prepared: &OperationUpdated,
    ) -> NativeReplacementReady {
        // Before the switch only the person who stays is shown.
        let watches = self.incoming.iter().any(|(who, ..)| *who == self.retained);
        let offer = || serde_json::from_value(self.offer()).unwrap();
        let (allocation, media) = (offer(), offer());
        self.client
            .allocate_native_replacement_target(command, prepared, allocation)
            .await
            .unwrap();
        let (_, scope) = self
            .client
            .begin_native_replacement_media(command, prepared, media)
            .await
            .unwrap();
        let answer = receive_control(&mut self.client).await.unwrap();
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{:?}",
            answer.original()
        );
        let callback = receive_control(&mut self.client).await.unwrap();
        assert_eq!(
            callback.kind(),
            "connection.offer",
            "{:?}",
            callback.original()
        );
        self.handles[0] = handle(&answer, &self.voice);
        if self.shows {
            self.handles[1] = handle(&answer, &self.camera);
        }
        for (_, incoming, port) in &mut self.incoming {
            *port = handle(&callback, incoming);
        }
        let reply = self.client.native_replacement_answer(&callback).unwrap();
        self.client
            .answer_connection_offer(&callback, reply, &scope)
            .await
            .unwrap();
        if self.feedback {
            self.video = Some(self.client.claim_native_video_datagrams().unwrap());
        }
        self.scope = Some(scope);
        let readiness = self.client.native_replacement_readiness().unwrap();
        assert_eq!(readiness.video().is_some(), watches);
        // The server plays silence to a new device until it holds the call.
        let (mut samples, mut got, mut assemblers) = (0u64, Got::default(), BTreeMap::new());
        let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
        let until = Instant::now() + Duration::from_secs(8);
        while samples < 480 || (watches && got.pictures.is_empty()) {
            assert!(
                Instant::now() < until,
                "the new device decoded no preparation: sound {samples}, pictures {:?}",
                got.pictures
            );
            tokio::select! {
                _ = tick.tick() => self.send(),
                received = read(&mut self.client, &mut self.video) => {
                    let bytes = received.unwrap();
                    if let Some((_, payload, _)) = pcmu_payload(&bytes) {
                        assert!(!audible(&payload), "the call is heard before the move");
                        samples += payload.len() as u64;
                    }
                    got.receive(&bytes, &mut assemblers);
                }
            }
        }
        let shown = self.incoming.iter().find(|(who, ..)| *who == self.retained);
        let decoded = if watches {
            let (_, _, port) = shown.expect("the retained participant's video stream");
            let render = paint::decode(&got.first[port], until);
            tokio::pin!(render);
            let output = loop {
                tokio::select! {
                    _ = tick.tick() => self.send(),
                    result = &mut render => break result.expect("private video must paint"),
                }
            };
            Some(NativeDecodedVideoReadiness {
                decoded_frames: 1,
                painted_frames: output.painted_frames,
                decoded_keyframes: 1,
            })
        } else {
            None
        };
        readiness.with_decoded(samples, decoded).unwrap()
    }

    fn send(&mut self) {
        let mut person = Sender {
            client: &self.client,
            handles: self.handles,
        };
        self.sequence = self.sequence.wrapping_add(1);
        person.send(self.sequence, self.clock);
    }

    async fn keep_talking(&mut self, time: Duration) {
        let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
        let until = Instant::now() + time;
        while Instant::now() < until {
            tick.tick().await;
            self.send();
        }
    }

    fn person(self, sight: &Edges) -> Person {
        let connection = self.scope.unwrap().connection_id.unwrap();
        let mut party = Party::new(self.client, &connection, self.handles[0], NEXT_SSRC);
        party.sequence = u32::from(self.sequence);
        party.clock = self.clock;
        Person {
            party,
            video: self.video,
            voice: self.voice,
            camera: self.camera,
            camera_handle: self.handles[1],
            picture: self.sequence,
            watches: (self.incoming.into_iter())
                .filter(|(who, ..)| sight.contains(&(*who, MOVER)))
                .map(|(who, _, port)| (who, port))
                .collect(),
            credential: self.credential,
            participant: String::new(),
            identity: String::new(),
        }
    }
}

const NEXT_SSRC: u32 = 0x6e65_7801;

struct Sender<'a> {
    client: &'a CanonicalClient,
    handles: [u16; 2],
}

impl Sender<'_> {
    fn send(&mut self, sequence: u16, clock: Instant) {
        let packet = |payload_type: u8, marker: u8, timestamp: u32, ssrc: u32, body: &[u8]| {
            let mut rtp = vec![0x80, marker | payload_type];
            rtp.extend_from_slice(&sequence.to_be_bytes());
            rtp.extend_from_slice(&timestamp.to_be_bytes());
            rtp.extend_from_slice(&ssrc.to_be_bytes());
            rtp.extend_from_slice(body);
            rtp
        };
        let time = clock.elapsed().as_micros() as u64;
        let sound = packet(0, 0, (time * 8 / 1000) as u32, NEXT_SSRC, &marked_frame());
        let picture = [&[0x10], PICTURE].concat();
        let picture = packet(
            96,
            0x80,
            u32::from(sequence) * 3600,
            NEXT_SSRC + 1,
            &picture,
        );
        let mut streams = vec![(self.handles[0], sound)];
        if self.handles[1] != 0 && u32::from(sequence) % PICTURE_EVERY == 0 {
            streams.push((self.handles[1], picture));
        }
        for (stream_local_id, payload) in streams {
            let _ = self
                .client
                .send_native_media_datagram(&pack(&MediaDatagram {
                    flags: 0,
                    stream_local_id,
                    seq: u32::from(sequence),
                    payload: payload.into(),
                }));
        }
    }
}

/// Each person hears and sees the one before them, as in the release gate.
const RING: [(usize, usize); 4] = [(0, 1), (1, 2), (2, 3), (3, 0)];

/// The first person hears and sees the fourth, who has never heard or seen
/// them. The second hears and sees the first and comes along each time. The
/// other two have no part in it and notice nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_video_call_of_four_moves_twice_and_everybody_keeps_their_own() {
    let mut room = Room::open(4, &RING, &RING).await;
    for (step, asks) in [("video-next", Asks::Signed), ("video-last", Asks::Http)] {
        let got = room.move_to(step, 3, asks).await;
        for uninvolved in [2, 3] {
            assert!(
                got[uninvolved].gap <= MAX_PRE_CUT_GAP,
                "{step}: {uninvolved} heard nothing for {:?}",
                got[uninvolved].gap
            );
        }
        room.check(step).await;
    }
    room.close().await;
}

/// The first person moves to a new device and then takes the call back on
/// the device they began with, under the same login. That device gets the
/// call as any new one would: its person's own streams and nothing else. Its
/// earlier connection, which is still open, stays without the call, and so
/// does the device in between. The record names the returning device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_device_takes_a_video_call_of_four_back() {
    let mut room = Room::open(4, &RING, &RING).await;
    room.move_to("video-next", 3, Asks::Signed).await;
    room.check("video-next").await;
    let (device, watched) = (room.first.clone(), room.watched_by_the_mover());
    let held = room.people[MOVER].party.connection.to_string();
    let (mut next, command) = room
        .begin_with("video-back", 3, device.clone(), &watched)
        .await;
    let people = room.people.iter_mut().chain(room.retired.iter_mut());
    let controller = &mut room.controller;
    let work = async {
        controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(controller, &command).await;
        next.prepare(&command, &prepared).await;
        let done = tokio::select! {
            done = wait_terminal(controller, &command) => done,
            () = next.keep_talking(Duration::from_secs(20)) => panic!("the return never ended"),
        };
        next.keep_talking(Duration::from_millis(400)).await;
        done
    };
    let (done, got) = while_talking(people, work).await;
    assert_eq!(state_of(&done), "completed", "{done:?}");
    for uninvolved in [2, 3] {
        let gap = got[uninvolved].gap;
        assert!(
            gap <= MAX_PRE_CUT_GAP,
            "{uninvolved} heard nothing for {gap:?}"
        );
    }
    let record = serde_json::to_value(&done).unwrap();
    let result = &record["result"];
    assert_eq!(result["device_id"], device.0.device_id, "{result}");
    assert_eq!(result["endpoint_id"], device.1, "{result}");
    assert_eq!(result["replaces"], json!(held), "{result}");
    assert_eq!(result["retired_connection_ids"], json!([held]), "{result}");
    assert_ne!(result["connection_id"], NAMES[MOVER], "{result}");
    let old = std::mem::replace(&mut room.people[MOVER], next.person(&room.sight));
    room.people[MOVER].participant = old.participant.clone();
    room.retired.push(old);
    room.check("video-back").await;
    room.close().await;
}

/// Everybody hears and sees everybody else, except that the mover watches one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_video_call_of_three_where_everybody_hears_everybody_moves() {
    let sound = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)];
    let sight = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 1)];
    let mut room = Room::open(3, &sound, &sight).await;
    room.move_to("video-next", 1, Asks::Http).await;
    room.check("after the move").await;
    room.close().await;
}

/// The mover watches two people and the command names a stream for one of the
/// cameras. The move is refused instead of dropping the other picture, and the
/// old device keeps everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_names_no_stream_for_a_watched_camera_is_refused() {
    let all = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)];
    let mut room = Room::open(3, &all, &all).await;
    let owner = room.host.owner.identity_id.clone();
    let media = ["audio", "video"];
    let may = ["stream.subscribe"];
    let device = (room.host).device_that_can(&owner, "video-next", &may, 600, &media);
    let (mut next, command) = room.begin_with("video-next", 1, device, &[1]).await;
    let work = async {
        let controller = &mut room.controller;
        controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(controller, &command).await;
        next.prepare(&command, &prepared).await;
        tokio::select! {
            done = wait_terminal(controller, &command) => done,
            () = next.keep_talking(Duration::from_secs(20)) => panic!("it never ended"),
        }
    };
    let (done, _) = while_talking(room.people.iter_mut(), work).await;
    assert_eq!(state_of(&done), "failed", "{done:?}");
    room.retired.push(next.person(&BTreeSet::new()));
    room.check("refused").await;
    room.close().await;
}

/// Nobody's packet is refused while the owner seals a switch. The routes of
/// that turn are published only at its end, and a packet that arrives before
/// then still belongs to the switch. One lost fragment of a picture freezes it
/// until the next whole one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_packet_is_refused_while_a_move_is_being_sealed() {
    use connect_service::Arriving;
    use rvoip_core::stream_lifecycle::Medium;
    let mut room = Room::open(4, &RING, &RING).await;
    let faults = room.host.server().service.switch_faults_for_test().unwrap();
    for (step, asks) in [("video-next", Asks::Signed), ("video-last", Asks::Http)] {
        let before = faults.sealed().len();
        room.move_to(step, 3, asks).await;
        let sealed = faults.sealed().split_off(before);
        assert_eq!(sealed.len(), 1, "{step}: {sealed:?}");
        // The person who stays, and the new device to the one who came along.
        for medium in [Medium::Audio, Medium::Video] {
            for from_new_device in [false, true] {
                let expected = Arriving {
                    medium,
                    from_new_device,
                    admitted: true,
                };
                assert!(sealed[0].packets.contains(&expected), "{step}: {sealed:?}");
            }
        }
        assert!(
            sealed[0].packets.iter().all(|packet| packet.admitted),
            "{step}: {sealed:?}"
        );
    }
    room.close().await;
}

/// The person who stays speaks on through every move. What they said just
/// before a second move still waits for the mixer at the switch. It was sent
/// under the first move, which the second one ends, and it is heard all the
/// same: every right of its sender is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sound_sent_just_before_a_second_move_stays_valid() {
    let both = [(0, 1), (1, 0)];
    let mut room = Room::open(2, &both, &both).await;
    let faults = room.host.server().service.switch_faults_for_test().unwrap();
    room.move_to("video-next", 1, Asks::Signed).await;
    assert_eq!(faults.sound_sent_before_the_switch_is_valid(), None);
    room.move_to("video-last", 1, Asks::Http).await;
    assert_eq!(faults.sound_sent_before_the_switch_is_valid(), Some(true));
    room.check("after the second move").await;
    // It is valid for as long as its sender may speak, and no longer.
    room.host.revoke(&room.people[1].credential).await;
    let until = Instant::now() + Duration::from_secs(5);
    while faults.sound_sent_before_the_switch_is_valid() == Some(true) && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(faults.sound_sent_before_the_switch_is_valid(), Some(false));
    room.close().await;
}

/// How the person who speaks loses the right to.
#[derive(Clone, Copy, Debug)]
enum Loses {
    SignIn,
    /// The owner lets them only listen from now on.
    Role,
}

/// The sound that person 1 sent before the latest switch is valid now, and no
/// longer once they may not speak.
async fn valid_until_its_sender_may_not_speak(room: &Room, loses: Loses) {
    let faults = room.host.server().service.switch_faults_for_test().unwrap();
    assert_eq!(faults.sound_sent_before_the_switch_is_valid(), Some(true));
    let speaker = &room.people[1];
    match loses {
        Loses::SignIn => room.host.revoke(&speaker.credential).await,
        Loses::Role => {
            only_listens(
                &room.host,
                &room.reader,
                &room.cid,
                speaker.participant.clone(),
            )
            .await;
        }
    }
    let until = Instant::now() + Duration::from_secs(5);
    while faults.sound_sent_before_the_switch_is_valid() == Some(true) && Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        faults.sound_sent_before_the_switch_is_valid(),
        Some(false),
        "{loses:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sound_sent_just_before_a_second_move_ends_with_the_role_of_its_sender() {
    let both = [(0, 1), (1, 0)];
    let mut room = Room::open(2, &both, &both).await;
    room.move_to("video-next", 1, Asks::Signed).await;
    room.move_to("video-last", 1, Asks::Http).await;
    valid_until_its_sender_may_not_speak(&room, Loses::Role).await;
    room.close().await;
}

/// First the one who speaks moves, then the one who listens. The sound on its
/// way was sent under the first move by the device that it brought in.
async fn the_listener_moves_after_the_speaker(loses: Loses) {
    let both = [(0, 1), (1, 0)];
    let mut room = Room::open(2, &both, &[]).await;
    let faults = room.host.server().service.switch_faults_for_test().unwrap();
    room.move_to("speaker-next", 1, Asks::Signed).await;
    assert_eq!(faults.sound_sent_before_the_switch_is_valid(), None);
    room.the_other_person_moves_next().await;
    room.move_to("listener-next", 1, Asks::Http).await;
    assert_eq!(faults.sound_sent_before_the_switch_is_valid(), Some(true));
    room.check("after both have moved").await;
    valid_until_its_sender_may_not_speak(&room, loses).await;
    room.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sound_of_a_moved_speaker_stays_valid_when_the_listener_moves() {
    the_listener_moves_after_the_speaker(Loses::SignIn).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sound_of_a_moved_speaker_ends_with_their_role_when_the_listener_has_moved() {
    the_listener_moves_after_the_speaker(Loses::Role).await;
}

/// Two people, as before this rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_video_call_of_two_moves_as_before() {
    let both = [(0, 1), (1, 0)];
    let mut room = Room::open(2, &both, &both).await;
    room.move_to("video-next", 1, Asks::Signed).await;
    room.check("after the move").await;
    room.close().await;
}

/// A device whose SDK decodes a picture only behind the server's signed notice
/// of where it begins, as the browser and Node SDKs do. It has to show a
/// decoded picture before the switch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_is_told_where_its_picture_begins_in_a_call_of_two() {
    let both = [(0, 1), (1, 0)];
    let mut room = Room::open(2, &both, &both).await;
    room.feedback = true;
    for (step, asks) in [("video-next", Asks::Signed), ("video-last", Asks::Http)] {
        room.move_to(step, 1, asks).await;
        room.check(step).await;
    }
    room.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_is_told_where_its_picture_begins_in_a_call_of_four() {
    let mut room = Room::open(4, &RING, &RING).await;
    room.feedback = true;
    for (step, asks) in [("video-next", Asks::Signed), ("video-last", Asks::Http)] {
        room.move_to(step, 3, asks).await;
        room.check(step).await;
    }
    room.close().await;
}

/// A third person who only hears the mover, and one who only sees them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sound_and_picture_of_the_same_person_are_carried_apart() {
    // A call begins once everybody is heard and hears somebody.
    let sound = [(0, 1), (1, 0), (0, 2), (2, 1), (3, 1), (2, 3)];
    let sight = [(0, 1), (1, 0), (0, 3)];
    let mut room = Room::open(4, &sound, &sight).await;
    room.move_to("video-next", 1, Asks::Http).await;
    room.check("after the move").await;
    room.close().await;
}

/// Reading a conversation changes nothing, so readers never refuse each
/// other. The lone reader first shows that nothing else refuses here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_of_one_quiet_conversation_never_refuse_each_other() {
    async fn refused(client: &mut CanonicalClient, cid: &str) -> usize {
        let limit = serde_json::from_value(json!({"limit":100})).unwrap();
        match client.conversation_snapshot(cid, limit).await {
            Ok(_) => 0,
            Err(error) => {
                assert!(format!("{error:?}").contains("authority-busy"), "{error:?}");
                1
            }
        }
    }
    let room = Room::open(4, &RING, &RING).await;
    let mut readers = Vec::new();
    for (index, name) in NAMES.iter().enumerate() {
        for copy in 0..2 {
            let name = format!("{name}-reads-{copy}");
            let identity = &room.people[index].identity;
            let (config, _) = room
                .host
                .device_that_can(identity, &name, &[], 600, &["audio"]);
            readers.push(CanonicalClient::open(config).await.unwrap());
        }
    }
    let mut alone = 0;
    for _ in 0..400 {
        alone += refused(&mut readers[0], &room.cid).await;
    }
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(readers.len()));
    let mut work = Vec::new();
    for mut client in readers {
        let (gate, cid) = (gate.clone(), room.cid.clone());
        work.push(tokio::spawn(async move {
            let mut count = 0;
            for _ in 0..200 {
                gate.wait().await;
                count += refused(&mut client, &cid).await;
            }
            count
        }));
    }
    let mut together = 0;
    for one in work {
        together += one.await.unwrap();
    }
    room.close().await;
    assert_eq!(
        (alone, together),
        (0, 0),
        "refused of 400 alone, of 1,600 together"
    );
}

/// Everybody in a call of four hangs up their own device at the same moment,
/// after the first person's device has moved. Each end is a change of the
/// same Session, and none is refused because of the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn everybody_in_a_call_of_four_hangs_up_at_the_same_moment() {
    const ROUNDS: usize = 4;
    let mut refused = Vec::new();
    for round in 0..ROUNDS {
        let mut room = Room::open(4, &RING, &RING).await;
        room.move_to("video-next", 3, Asks::Http).await;
        let Room {
            people,
            retired,
            signed,
            host,
            cid,
            ..
        } = room;
        let gate = std::sync::Arc::new(tokio::sync::Barrier::new(people.len()));
        let mut ends = Vec::new();
        for mut person in people {
            let (cid, gate) = (cid.clone(), gate.clone());
            ends.push(tokio::spawn(async move {
                let connection = person.party.connection.clone();
                let scope = CommandScope {
                    connection_id: Some(connection.clone()),
                    operation_id: Some(format!("{connection}-hangs-up")),
                    ..source_scope(&cid)
                };
                gate.wait().await;
                person
                    .party
                    .client
                    .send_value(
                        "connection.end",
                        json!({"reason_code":1000,"reason":"finished"}),
                        scope,
                    )
                    .await
                    .unwrap();
                let reply = receive_control(&mut person.party.client).await.unwrap();
                let answer = (reply.kind() == "error").then(|| reply.original().to_string());
                (person, answer)
            }));
        }
        for end in ends {
            let (person, answer) = end.await.unwrap();
            if let Some(answer) = answer {
                refused.push(format!(
                    "round {round} {}: {answer}",
                    person.party.connection
                ));
            }
            let _ = person.party.client.shutdown().await;
        }
        for person in retired {
            let _ = person.party.client.shutdown().await;
        }
        let _ = signed.shutdown().await;
        host.finish().await;
    }
    eprintln!("ends refused: {} of {}", refused.len(), ROUNDS * 4);
    assert!(refused.is_empty(), "{refused:#?}");
}

/// The same call of four, moved and moved back by the Node SDK. The new device
/// reads its picture with the reader that the Node SDK's media process uses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_node_sdk_moves_a_video_call_of_four_twice() {
    let mut room = Room::open(4, &RING, &RING).await;
    room.feedback = true;
    for step in ["video-next", "video-last"] {
        room.move_to(step, 3, Asks::Node).await;
        room.check(step).await;
    }
    room.close().await;
}

/// The Session as a signed device reads it, or the refusal it got.
#[cfg(feature = "test-support")]
async fn session_read(client: &connect_client::sdk::Client, cid: &str) -> Result<u64, String> {
    let read = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap())
        .refresh(request_options())
        .await;
    read.map(|session| session.topology_revision.get())
        .map_err(|error| format!("{error:?}"))
}

/// Every read of the Session that a device asks while another device moves
/// is answered. Prints how long the slowest one took.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_all_through_a_move_are_answered() {
    let mut room = Room::open(4, &RING, &RING).await;
    let cid = room.cid.clone();
    let client = connect_client::sdk::Client::connect(room.reader.clone(), TENANT.parse().unwrap())
        .await
        .unwrap();
    let moved = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done = moved.clone();
    let reads = tokio::spawn(async move {
        let (mut asked, mut slowest) = (0_u32, Duration::ZERO);
        while !done.load(std::sync::atomic::Ordering::Acquire) {
            let began = Instant::now();
            session_read(&client, &cid)
                .await
                .expect("a read beside a move was refused");
            slowest = slowest.max(began.elapsed());
            asked += 1;
        }
        (asked, slowest)
    });
    for step in ["video-next", "video-again", "video-third"] {
        room.move_to(step, 3, Asks::Http).await;
    }
    moved.store(true, std::sync::atomic::Ordering::Release);
    let (asked, slowest) = reads.await.unwrap();
    eprintln!("reads beside three moves: {asked} answered, the slowest took {slowest:?}");
    assert!(asked > 20, "only {asked} reads were asked");
    room.close().await;
}

/// A move's owner is told "completed" when its outcome is saved. The server
/// then still has to settle the Session's published connections. A device
/// that reads the Session in that moment is answered once that is done,
/// and is not refused.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_right_after_a_move_is_answered_while_the_move_is_being_settled() {
    let mut room = Room::open(4, &RING, &RING).await;
    let service = room.host.server().service.clone();
    let release = service.hold_move_settlement_for_test().unwrap();
    // The move's outcome is saved, but its settlement is held: the Session's
    // published connections stay unsettled. Reads are asked all the while;
    // the first one that is not answered at once has met the held
    // settlement, and only then is the settlement let go.
    let cid = room.cid.clone();
    let client = connect_client::sdk::Client::connect(room.reader.clone(), TENANT.parse().unwrap())
        .await
        .unwrap();
    let client = std::sync::Arc::new(client);
    // The first read also opens what later reads only use.
    session_read(&client, &cid)
        .await
        .expect("the first read was refused");
    let before = Instant::now();
    session_read(&client, &cid)
        .await
        .expect("a read before the move was refused");
    let alone = before.elapsed();
    assert!(
        alone < Duration::from_millis(50),
        "a read alone took {alone:?}"
    );
    let began = Instant::now();
    let reads = async move {
        let mut answered = 0_u32;
        loop {
            let (reader, cid) = (client.clone(), cid.clone());
            let asked = Instant::now();
            let mut read = tokio::spawn(async move { session_read(&reader, &cid).await });
            match tokio::time::timeout(Duration::from_millis(100), &mut read).await {
                Ok(answer) => {
                    answer.unwrap().expect("a read beside a move was refused");
                    answered += 1;
                    assert!(answered < 4_000, "no read met the held settlement");
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(_) => {
                    drop(release);
                    let answer = tokio::time::timeout(Duration::from_secs(10), read)
                        .await
                        .expect("the read was never answered")
                        .unwrap();
                    eprintln!(
                        "read beside a held settlement: {answer:?} after {:?}, asked {:?} after the move began, {answered} reads answered before it, a read alone took {alone:?}",
                        asked.elapsed(),
                        asked.duration_since(began)
                    );
                    answer.expect("a read that met a move being settled was refused");
                    return;
                }
            }
        }
    };
    tokio::join!(room.move_to("video-next", 3, Asks::Http), reads);
    room.close().await;
}
