//! The new device of a browser move is late, or its connection is lost in the middle.
//! Only public commands are sent, and only what each person hears and sees is looked at.
use super::*;

/// A new device that decoded its private preview and has everything it needs to say "ready".
struct Prepared {
    step: String,
    index: usize,
    submitted: Instant,
    controller: CanonicalHttpClient,
    ready: Value,
    new: Device,
}

impl Room {
    /// The first person starts to move, as in `move_to`, up to the "ready" that is not sent yet.
    async fn prepared(&mut self, step: &str) -> Prepared {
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
        let at = Instant::now();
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

        Prepared {
            step: step.into(),
            index,
            submitted: at,
            controller,
            ready,
            new: Device {
                config,
                ws,
                peer,
                senders,
                connection: candidate,
                sends,
                receives,
                got,
                streams,
            },
        }
    }

    /// The move has one definite end, without a switch, and every later question gets the same answer.
    async fn ended_without_a_switch(&mut self, move_: &mut Prepared) {
        let until = move_.submitted + MOVE_TIME + Duration::from_secs(5);
        let first = loop {
            let now = self.asked(&mut move_.controller, &move_.step).await;
            if !["accepted", "preparing", "committing"].contains(&now.0.as_str()) {
                break now;
            }
            assert!(Instant::now() < until, "{} stays {}", move_.step, now.0);
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        eprintln!(
            "CONTRACT-OBSERVATION {}: {first:?} {:?} after the command",
            move_.step,
            move_.submitted.elapsed()
        );
        assert!(
            ["failed", "cancelled"].contains(&first.0.as_str()),
            "{first:?}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(self.asked(&mut move_.controller, &move_.step).await, first);
        self.old_device_signals().await;
    }

    /// State, revision and problem of a move, as the one who asked for it can read them.
    async fn asked(&self, http: &mut CanonicalHttpClient, step: &str) -> (String, u64, Value) {
        let scope = connect_client::canonical::CommandScope {
            conversation_id: Some(self.cid.clone()),
            ..Default::default()
        };
        let now = http.operation_get(step, scope).await.unwrap();
        (
            json!(now.state).as_str().unwrap().to_owned(),
            now.revision,
            json!(now.problem),
        )
    }

    /// The device that holds the call can still use its own signalling.
    async fn old_device_signals(&mut self) {
        let mover = self.mover.clone();
        session_role_snapshot(&mut self.people[0].ws, &self.cid, &mover).await;
    }

    /// The new device said "ready", and the server offers it the public picture. It does not answer.
    async fn public_picture_offered(&self, move_: &mut Prepared) {
        let until = Instant::now() + Duration::from_secs(8);
        loop {
            assert!(Instant::now() < until, "{}: no public picture", move_.step);
            let status = self.status(&mut move_.new.ws, &move_.step).await;
            assert!(
                ["preparing", "committing"].contains(&status["state"].as_str().unwrap()),
                "{status}"
            );
            if status["webrtc_public_video_phase"]["public_readiness"].is_object() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The move goes on as in `move_to` until it is completed, and the new device has the call.
    async fn completed(&mut self, move_: Prepared) -> CanonicalHttpClient {
        let Prepared {
            step,
            index,
            mut controller,
            ready,
            mut new,
            ..
        } = move_;
        new.ws.send(ready.clone(), true).await;
        let shown = self
            .show_public(&mut new.ws, &new.peer, &step, ready, new.got.clone())
            .await;
        new.streams.extend([shown.expect("ended early")]);
        let cid = self.cid.clone();
        operation_reaches(&mut controller, &cid, &step, &["completed"]).await;
        self.moved = index;
        self.retired
            .push(std::mem::replace(&mut self.people[0], new));
        controller
    }

    /// Nobody who took no part in the change was silent for long.
    fn nobody_fell_silent(&self, step: &str) {
        for to in 1..PEOPLE {
            let got = self.people[to].got.lock().unwrap().clone();
            let (gap, late) = (got.gap, self.late.during(&got));
            eprintln!("CONTRACT-OBSERVATION {step}: longest silence for {to}: {gap:?}, {late}");
            assert!(
                gap <= silence_limit(),
                "{step}: {to} heard nothing for {gap:?}, {late}"
            );
        }
    }
}

/// The time that a move has in all (the server's own limit).
const MOVE_TIME: Duration = Duration::from_secs(30);

/// A. The new device decoded its preview, but says "ready" only when the time
/// of the move is over. It is refused, it never gets the call and nobody gets
/// it, and the old device keeps sound and picture both ways.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_that_says_ready_after_the_time_of_the_move_is_refused_and_the_old_device_stays()
{
    let mut room = Room::open().await;
    let mut late = room.prepared("late-ready").await;
    let until = late.submitted + MOVE_TIME + Duration::from_secs(2);
    tokio::time::sleep_until(until.into()).await;
    let id = late.new.ws.send(late.ready.clone(), true).await;
    let answer = loop {
        let frame = late.new.ws.read().await;
        if frame.original()["in_reply_to"] == id {
            break frame;
        }
    };
    eprintln!("CONTRACT-OBSERVATION late ready: {:?}", answer.original());
    assert_eq!(answer.kind(), "error", "{:?}", answer.original());
    room.ended_without_a_switch(&mut late).await;
    room.nobody_fell_silent("late-ready");
    // `check` also looks that the devices in `retired` receive nothing.
    room.retired.push(late.new);
    room.check("the ready came too late").await;
    room.close().await;
}

/// What the server sees when the browser page of a device is closed: first its
/// sound and picture connection ends, then its signalling.
async fn page_closes(device: &mut Device) {
    device.peer.close().await.unwrap();
    device.ws.socket.close(None).await.unwrap();
}

/// B, first case. The connection of the new device closes before the switch,
/// either while it has only its private preview or when it was already shown
/// the public picture. The move ends without a switch, the old device goes on,
/// and the same person can then move to yet another device.
async fn closes_before_the_switch(step: &str, shown: bool) {
    let mut room = Room::open().await;
    let mut lost = room.prepared(step).await;
    if shown {
        lost.new.ws.send(lost.ready.clone(), true).await;
        room.public_picture_offered(&mut lost).await;
    }
    let closed = Instant::now();
    page_closes(&mut lost.new).await;
    room.ended_without_a_switch(&mut lost).await;
    let took = closed.elapsed();
    eprintln!("CONTRACT-OBSERVATION {step}: ended {took:?} after the connection closed");
    // At once, and not only when the time of the move is over.
    assert!(took < Duration::from_secs(10), "{step}: {took:?}");
    room.nobody_fell_silent(step);
    room.retired.push(lost.new);
    room.check(step).await;
    assert!(room.move_to("after-the-loss", Meanwhile::Nothing).await);
    room.check("moved after the loss").await;
    room.close().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_whose_new_connection_closes_at_the_preview_keeps_the_call_on_the_old_device() {
    closes_before_the_switch("lost-at-preview", false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_whose_new_connection_closes_just_before_the_switch_keeps_the_call_on_the_old_device(
) {
    closes_before_the_switch("lost-at-public", true).await;
}

/// B, second case. The connection closes right after the switch. The move
/// stays completed, the old device does not come back, the one who heard the
/// mover hears and sees nobody, and everybody else keeps the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_whose_new_connection_closes_after_the_switch_keeps_the_completed_move() {
    let mut room = Room::open().await;
    let move_ = room.prepared("lost-after").await;
    let mut controller = room.completed(move_).await;
    let first = room.asked(&mut controller, "lost-after").await;
    assert_eq!(first.0, "completed", "{first:?}");
    room.clear();
    page_closes(&mut room.people[0]).await;
    room.gone = Some(0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    for to in 2..PEOPLE {
        let gap = room.people[to].got.lock().unwrap().gap;
        assert!(gap <= silence_limit(), "{to} heard nothing for {gap:?}");
    }
    room.check("the new device is lost").await;
    assert_eq!(room.asked(&mut controller, "lost-after").await, first);
    room.close().await;
}
