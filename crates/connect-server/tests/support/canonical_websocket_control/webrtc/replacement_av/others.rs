//! A browser call with four people moves to another device twice. Each person
//! hears and sees the one before them, as in the release gate: the person whom
//! the move names has never heard or seen the one who moves.
use super::*;
use crate::canonical_webtransport_media::operation_reaches;
use connect_client::{
    canonical::CanonicalClient,
    session_control::{Action, Request},
};
use std::{collections::BTreeMap, sync::Mutex, time::Instant};

const SESSION: &str = "http3-media-session";
const PEOPLE: usize = 4;
/// One tone and one picture for each device: four people, two new devices.
const TONES: [f32; 6] = [440.0, 660.0, 880.0, 1100.0, 1320.0, 1540.0];
const PICTURE: &[u8] = include_bytes!("../../../../fixtures/gate6-vp8-black-640x360.vp8");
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
    people: Vec<Device>,
    retired: Vec<Device>,
    /// Which tone and picture the first person sends at present.
    moved: usize,
    /// Their credential is revoked.
    gone: Option<usize>,
    late: Late,
}

impl Room {
    async fn open() -> Self {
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
                device(&f, identity, &format!("ring-{index}"), index)
                    .await
                    .0,
            );
        }
        let (cid, participants) = Self::invite(&f, &identities, &configs).await;
        let mut people = Vec::new();
        for (index, config) in configs.into_iter().enumerate() {
            people.push(Self::join(&f, &cid, index, config).await);
        }
        let mut room = Self {
            f,
            host,
            cid,
            mover: participants[0].clone(),
            people,
            retired: Vec::new(),
            moved: 0,
            gone: None,
            late: Late::start(),
        };
        for to in 0..PEOPLE {
            let from = Self::before(to);
            let choice = json!({"subscriptions":[
                {"from_participant":participants[from],"kinds":["audio"]},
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

        let peer = RvoipPeerConnection::new(&super::config(), PeerRole::Offerer)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_video_call_of_four_moves_twice_and_everybody_keeps_their_own() {
    let mut room = Room::open().await;
    for step in ["ring-next", "ring-last"] {
        assert!(room.move_to(step, Meanwhile::Nothing).await);
        room.check(step).await;
    }
    room.close().await;
}

/// The one who sees the mover loses their credential when the new device has
/// decoded its picture. They receive nothing of either device, and everybody
/// else keeps the call, whether or not it moved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_viewer_who_is_revoked_during_the_move_sees_neither_device() {
    let mut room = Room::open().await;
    let moved = room.move_to("ring-next", Meanwhile::SecondRevoked).await;
    eprintln!("CONTRACT-OBSERVATION viewer revoked during a browser move: moved {moved}");
    room.check("the viewer is gone").await;
    room.close().await;
}

/// Between the last look at the new device's sound and the switch, other
/// people's rights are proved. When that takes long, the packet found fresh
/// before is too old at the switch, and the move goes on with the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_move_whose_packet_grew_too_old_goes_on_with_the_next_one() {
    let mut room = Room::open().await;
    assert!(room.move_to("ring-next", Meanwhile::PacketTooOld).await);
    room.check("the packet was too old").await;
    room.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_move_without_a_further_packet_ends_in_time_and_the_old_device_stays() {
    let mut room = Room::open().await;
    assert!(!room.move_to("ring-next", Meanwhile::NoFurtherPacket).await);
    room.check("no further packet").await;
    room.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_move_revoked_while_it_waits_for_a_packet_ends_at_once() {
    let mut room = Room::open().await;
    assert!(
        !room
            .move_to("ring-next", Meanwhile::RevokedWhileWaiting)
            .await
    );
    room.check("revoked while waiting").await;
    room.close().await;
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

/// The control of the runs under load: the same call of four for ten seconds
/// with no move at all. What it loses then, no move has cost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_video_call_of_four_without_a_move_keeps_its_sound() {
    let room = Room::open().await;
    room.check("at first").await;
    room.clear();
    tokio::time::sleep(Duration::from_secs(10)).await;
    for (to, device) in room.people.iter().enumerate() {
        let gap = device.got.lock().unwrap().gap;
        eprintln!("CONTRACT-OBSERVATION no move: longest silence for {to}: {gap:?}");
        assert!(
            gap <= Duration::from_millis(200),
            "no move: {to} heard nothing for {gap:?}"
        );
    }
    room.close().await;
}
