//! The agent and the caller sit in a browser and restart their network path
//! during a private consultation. That is no loss of anybody: the private talk
//! goes on, and the caller hears nothing of it. Then the consulted person is
//! lost, the caller gets the call back, and both restart once more.
use super::*;
use connect_client::canonical::{CanonicalHttpClient, CommandScope};
use connect_protocol::{
    connection_control::OfferIntent,
    transitions::{HoldTreatment, TransitionCommand, TransitionIntent},
};
use rvoip_uctp::substrate::{
    observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
    RtpMediaPayload,
};
use tokio::time::Instant;
#[path = "../../canonical_native_connections/identities.rs"]
mod native_identities;

const SESSION: &str = "http3-media-session";
const CONSULTED: &str = "consulted";
/// Loud with a sign of its own, and silence.
const PLUS: u8 = 0x80;
const MINUS: u8 = 0x00;
const QUIET: u8 = 0xff;
type Heard = mpsc::Receiver<rvoip_core::stream::MediaFrame>;

fn topology(f: &Fixture, cid: &str) -> u64 {
    let owner = f.server.store.authenticate(&f.client.credential).unwrap();
    let view = f
        .server
        .store
        .session_view(&owner.credential_id, cid, SESSION);
    view.unwrap().topology_revision
}
async fn retried<T>(what: &str, mut call: impl FnMut() -> connect_protocol::Result<T>) -> T {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        match call() {
            Ok(value) => return value,
            Err(error) if error.code == "authority-busy" && Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(error) => panic!("{what}: {error:?}"),
        }
    }
}
/// An operation of somebody without a browser, read by whoever asked for it.
async fn reached_completion(own: &mut CanonicalHttpClient, cid: &str, operation: &str) {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let scope = CommandScope {
            conversation_id: Some(cid.to_owned()),
            session_id: Some(SESSION.into()),
            ..Default::default()
        };
        let record = own.operation_get(operation, scope).await;
        if matches!(&record, Ok(record) if record.state == rvoip_uctp::v2::OperationState::Completed)
        {
            return;
        }
        assert!(Instant::now() < until, "{operation}: {record:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// The next reply. What the server says without a question is skipped.
async fn reply(client: &mut CanonicalClient) -> Envelope {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let frame = tokio::time::timeout_at(until, client.receive())
            .await
            .expect("no reply to the consulted person")
            .unwrap();
        assert_ne!(frame.kind(), "error", "{:?}", frame.original());
        if matches!(frame.kind(), "connection.answer" | "connection.offer") {
            return frame;
        }
    }
}

struct Browser<'a> {
    ws: &'a mut Peer,
    config: &'a CanonicalClientConfig,
    peer: &'a Arc<RvoipPeerConnection>,
    controller: Arc<rvoip_core::staged_streams::StreamController>,
    index: usize,
    generation: u64,
}
impl Browser<'_> {
    /// New ICE credentials and paths on the same connection, to the end.
    async fn restart(&mut self, f: &Fixture, cid: &str) {
        let sdp = self.peer.restart_ice_and_gather().await.unwrap();
        let op = format!("restart-{}-{}", self.index, self.generation);
        let bindings = self.controller.active_bindings();
        let input = scoped(
            cid,
            self.index,
            "connection.update",
            &op,
            self.controller.revision(),
            json!({"action":"ice-restart","details":{"expected_ice_generation":self.generation,
                "setup":{"kind":"websocket+webrtc","sdp":sdp}}}),
        );
        // The restart shares one slot of the media core with every change of
        // an audience, so the reply can come before the answer exists. A browser
        // sends the same request again, as `webrtc-ice-restart.md` says, and
        // nothing is negotiated twice.
        let mut seen = Vec::new();
        let mut answer = None;
        for _ in 0..100 {
            let mut request = input.clone();
            let header = envelope("connection.update", json!({}));
            request["id"] = header["id"].clone();
            request["ts"] = header["ts"].clone();
            let id = self.ws.send(request, true).await;
            let details = loop {
                let frame = self.ws.read().await;
                if frame.original()["in_reply_to"] != id {
                    continue;
                }
                let payload = &frame.original()["payload"];
                seen.push(payload.clone());
                assert_ne!(frame.kind(), "error", "{op}: {:?}", frame.original());
                assert_ne!(payload["state"], "failed", "{op}: {seen:?}");
                if frame.kind() == "ack" {
                    break payload["details"]["ice_restart"].clone();
                }
            };
            if !details.is_null() {
                let proposed: connect_protocol::webrtc_ice_restart::IceRestartAnswer =
                    serde_json::from_value(details).unwrap();
                answer = Some(proposed.setup.sdp);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let answer = answer.unwrap_or_else(|| panic!("{op} got no answer: {seen:?}"));
        self.peer.set_remote_answer(&answer).await.unwrap();
        let done = completed(f, self.config, &op).await;
        self.generation += 1;
        let result = done.result.as_ref().unwrap();
        assert_eq!(result["ice_generation"], self.generation);
        assert_eq!(result["resources_changed"], false);
        let after = self.controller.active_bindings();
        assert_eq!(bindings.len(), after.len());
        for (before, after) in bindings.iter().zip(&after) {
            assert_eq!(before.generation, after.generation);
        }
    }
}

/// The consulted person speaks every 20 ms and remembers what arrives.
struct Consulted {
    heard: Arc<std::sync::Mutex<Vec<(Instant, u8)>>>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}
impl Consulted {
    fn start(mut client: CanonicalClient, handle: u16) -> Self {
        let heard = Arc::new(std::sync::Mutex::new(Vec::new()));
        let stop = CancellationToken::new();
        let (sink, stopped) = (heard.clone(), stop.clone());
        let task = tokio::spawn(async move {
            let mut reader = client.claim_native_datagrams().unwrap();
            let mut tick = tokio::time::interval(Duration::from_millis(20));
            let mut sequence = 0u32;
            loop {
                tokio::select! {
                    () = stopped.cancelled() => break,
                    _ = tick.tick() => {
                        sequence += 1;
                        let packet = RtpDatagram {
                            flags: 0,
                            stream_local_id: handle,
                            seq: sequence,
                            rtp: RtpMediaPayload {
                                payload: vec![MINUS; 160].into(),
                                payload_type: 0,
                                sequence_number: sequence as u16,
                                timestamp: sequence.wrapping_mul(160),
                                ssrc: 0x0500_0001,
                            },
                        };
                        let _ = client
                            .send_native_media_datagram(&pack_rtp_datagram(&packet).unwrap());
                    }
                    bytes = reader.receive() => match bytes {
                        Ok(bytes) => {
                            if let Ok(ObservedNativeMediaDatagram::Rtp(packet)) =
                                observe_native_media_datagram(&bytes)
                            {
                                let payload = packet.rtp.into_packet().payload;
                                sink.lock().unwrap().push((Instant::now(), payload[0]));
                            }
                        }
                        Err(connect_client::ClientError::Timeout) => {}
                        // Their credential is gone, and with it this device.
                        Err(_) => { stopped.cancelled().await; break }
                    }
                }
            }
            drop(reader);
            let _ = client.shutdown().await;
        });
        Self { heard, stop, task }
    }
    fn count(&self, from: Instant) -> usize {
        let heard = self.heard.lock().unwrap();
        heard
            .iter()
            .filter(|(at, byte)| *at > from && decode(*byte) > 20_000)
            .count()
    }
    async fn hears_the_agent(&self) {
        let from = Instant::now();
        while self.count(from) < 50 {
            assert!(
                from.elapsed() < Duration::from_secs(10),
                "the consulted person lost the agent"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// Everything that has reached the caller so far is no louder than silence.
fn nothing_private(rx: &mut Heard) {
    while let Ok(frame) = rx.try_recv() {
        assert!(
            frame
                .payload
                .iter()
                .all(|b| decode(*b).unsigned_abs() < 500),
            "private audio reached the caller"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_consultation_survives_ice_restarts_and_so_does_the_call_after_it() {
    consultation_with_restarts(false, false).await;
}

/// The caller's connection is in the middle of another change when the
/// consultation wants to switch, so the consultation waits. A waiting
/// consultation holds nothing: the agent's browser restarts its network path
/// meanwhile, to the end. Then the other change is over, and the consultation
/// goes on as if it had never waited.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ice_restart_is_not_held_up_by_a_consultation_that_waits_and_both_finish() {
    consultation_with_restarts(true, false).await;
}

/// Somebody else uses the database again and again, for a few milliseconds
/// each time, while both browsers restart their network paths. A restart
/// that finds the database in use waits for it and goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ice_restart_beside_a_busy_database_waits_and_finishes() {
    consultation_with_restarts(false, true).await;
}

async fn consultation_with_restarts(waits: bool, busy_database: bool) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .try_init();
    let f = configured_end_scope("EdDSA", 12, None, false).await;
    let store = f.server.store.clone();
    let host = SignalingHost::new(audio_config(), 2).unwrap();
    f.server
        .service
        .install_canonical_webrtc(host.clone())
        .unwrap();
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, agent, caller) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let mut peers = Vec::new();
    let mut senders = Vec::new();
    let mut markers = Vec::new();
    for (i, ws, config) in [(0, &mut first, &f.client), (1, &mut second, &other)] {
        let peer = RvoipPeerConnection::new(&audio_config(), PeerRole::Offerer)
            .await
            .unwrap();
        let sdp = peer.create_offer_and_gather().await.unwrap();
        let mut value = offer(&cid, &sdp);
        value["sid"] = json!(SESSION);
        value["connid"] = json!(format!("rtc-connection-{i}"));
        value["operation_id"] = json!(format!("rtc-offer-{i}"));
        value["payload"]["streams_offered"][0]["id"] = json!(format!("rtc-audio-{i}"));
        ws.send(value, true).await;
        let answer = ws.read().await;
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{:?}",
            answer.original()
        );
        let sdp = answer.original()["payload"]["substrate_setup"]["sdp"].clone();
        peer.set_remote_answer(sdp.as_str().unwrap()).await.unwrap();
        peer.wait_connected(Duration::from_secs(5)).await.unwrap();
        let marker = Arc::new(AtomicU8::new(if i == 0 { PLUS } else { MINUS }));
        senders.push(publish_marked(&peer, marker.clone(), true));
        markers.push(marker);
        completed(&f, config, &format!("rtc-offer-{i}")).await;
        peers.push(peer);
    }
    for (i, ws, config, from) in [
        (0, &mut first, &f.client, &caller),
        (1, &mut second, &other, &agent),
    ] {
        let op = format!("rtc-select-{i}");
        let wanted = json!({"subscriptions":[{"from_participant":from,"kinds":["audio"]}]});
        command(ws, scoped(&cid, i, "stream.subscribe", &op, 1, wanted)).await;
        completed(&f, config, &op).await;
    }
    let (_agent_stream, mut at_agent) = receiver(&peers[0], 0).await;
    let (_caller_stream, mut at_caller) = receiver(&peers[1], 1).await;
    audible(&mut at_agent, -1).await;
    audible(&mut at_caller, 1).await;

    // The consulted person joins without any media of their own.
    let admin = store.authenticate(&f.admin).unwrap().credential_id;
    let ProvisioningOutcome::Identity { identity_id, .. } = store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Identity {
                operation_id: "consultant-identity".into(),
                alias: "consultant".into(),
                kind: IdentityKind::Human,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!("identity outcome")
    };
    let mut desk = CanonicalClient::open(f.client.clone()).await.unwrap();
    let rooms = desk.list_conversations(Default::default()).await.unwrap();
    let room = rooms
        .conversations
        .into_iter()
        .find(|r| r.id == cid)
        .unwrap();
    let added = desk
        .participant_change(
            &cid,
            "add-consultant",
            Some(room.revision),
            serde_json::from_value(json!({"type":"conversation.participant.add",
                "payload":{"identity_id":identity_id,"kind":"human","role":"consultant"}}))
            .unwrap(),
        )
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
    else {
        panic!("membership outcome")
    };
    let target = participant.participant_id;
    let expires = chrono::Utc::now().timestamp() + 600;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    let (config, endpoint) = native_identities::provision_native_party(
        &f,
        &identity_id,
        221,
        vec!["audio".into()],
        scope,
        expires,
    );
    let mut candidate = CanonicalClient::open(config.clone()).await.unwrap();
    let voice = json!({"audio":["g.711-mu"]});
    let invite = Action::Invite {
        participants: vec![target.clone()],
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: voice.clone(),
    };
    let join = |operation: &str, action: Action| Request {
        operation_id: operation.into(),
        conversation_id: cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(topology(&f, &cid)),
        action,
    };
    desk.session_command(join("invite-consultant", invite))
        .await
        .unwrap();
    let accept = Action::Accept {
        capabilities: voice,
    };
    candidate
        .session_command(join("accept-consultant", accept))
        .await
        .unwrap();

    // The agent consults them, and their private connection is admitted.
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.consult".into());
    let key = store.issue(&f.client.identity_id, scope, expires).unwrap();
    let mut http = canonical_http_config(&f);
    http.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(http).await.unwrap();
    let consult = TransitionCommand {
        operation_id: "consult".into(),
        conversation_id: cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some("rtc-connection-0".into()),
        expected_revision: topology(&f, &cid),
        intent: TransitionIntent::Consult {
            retained_connid: "rtc-connection-1".into(),
            private_participants: vec![agent.clone(), target],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    controller.transition(consult.clone()).await.unwrap();
    let origin = retried("consultation origin", || {
        store.native_consultation_origin(&key.id, consult.clone())
    })
    .await;
    let capabilities = json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"});
    let private = json!({"substrate":"quic","capabilities":capabilities,
        "private_consultation":{"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()},
        "streams_offered":[{"id":"private-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    retried("private leg", || {
        let intent = OfferIntent {
            operation_id: "offer-consulted".into(),
            conversation_id: cid.clone(),
            session_id: SESSION.into(),
            connection_id: CONSULTED.into(),
            by_participant: None,
            expected_revision: Some(0),
            offer: private.clone(),
        };
        store.register_native_consultation_leg(&origin, intent, &endpoint)
    })
    .await;
    let offered = CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(CONSULTED.into()),
        operation_id: Some("offer-consulted".into()),
        expected_revision: Some(0),
        ..Default::default()
    };
    candidate
        .send_value("connection.offer", private, offered.clone())
        .await
        .unwrap();
    let answer = reply(&mut candidate).await;
    let streams = &answer.original()["payload"]["substrate_setup"]["streams"];
    let handle = streams[0]["stream_local_id"].as_u64().unwrap() as u16;
    let callback = reply(&mut candidate).await;
    let p = &callback.original()["payload"];
    let streams = p["substrate_setup"]["streams"].as_array().unwrap();
    let streams: Vec<_> = streams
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
    let agreed = json!({"by_participant":p["by_participant"],"substrate":"quic",
        "capabilities":capabilities,"streams_answered":streams,"substrate_setup":p["substrate_setup"]});
    candidate
        .answer_connection_offer(&callback, serde_json::from_value(agreed).unwrap(), &offered)
        .await
        .unwrap();
    let mut http = canonical_http_config(&f);
    http.credential = config.credential.clone();
    let mut own = CanonicalHttpClient::open(http).await.unwrap();
    reached_completion(&mut own, &cid, "offer-consulted").await;
    // What the caller says on hold is no part of this test.
    markers[1].store(QUIET, Ordering::Relaxed);
    let state = || {
        let live = f
            .server
            .service
            .live_consultation_for_test(SESSION, origin.record_id());
        live.unwrap().map(|(at, _)| at)
    };
    let mut browsers = {
        let session = f
            .server
            .service
            .canonical_session_metadata_for_test(SESSION)
            .unwrap();
        let session = session.read().unwrap();
        let controller = |participant: &str| {
            let (id, _) = session
                .connections
                .iter()
                .find(|(_, c)| c.participant_id.as_str() == participant)
                .unwrap();
            host.adapter().staged_controller(id).unwrap()
        };
        let mut sockets = [&mut first, &mut second].into_iter();
        [(0, &f.client, &agent), (1, &other, &caller)].map(|(index, config, participant)| Browser {
            ws: sockets.next().unwrap(),
            config,
            peer: &peers[index],
            controller: controller(participant),
            index,
            generation: 0,
        })
    };
    let consulted;
    if waits {
        let other_change = f
            .server
            .service
            .hold_media_transition_for_test(SESSION, "rtc-connection-1")
            .unwrap();
        let (room, again) = (cid.clone(), consult.clone());
        let run = tokio::spawn(async move {
            controller.transition(again).await.unwrap();
            reached_completion(&mut controller, &room, "consult").await;
        });
        consulted = Consulted::start(candidate, handle);
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(!run.is_finished(), "the consultation did not wait");
        assert_ne!(state(), Some("private"));
        let asked = Instant::now();
        browsers[0].restart(&f, &cid).await;
        eprintln!(
            "the agent's ICE restart took {:?} beside the waiting consultation",
            asked.elapsed()
        );
        assert!(!run.is_finished(), "the consultation switched too early");
        assert_ne!(state(), Some("private"));
        drop(other_change);
        run.await.unwrap();
    } else {
        controller.transition(consult.clone()).await.unwrap();
        consulted = Consulted::start(candidate, handle);
        reached_completion(&mut controller, &cid, "consult").await;
    }
    consulted.hears_the_agent().await;
    audible(&mut at_agent, -1).await;
    // Whatever was on its way when the call was private already.
    tokio::time::sleep(Duration::from_millis(300)).await;
    while at_caller.try_recv().is_ok() {}

    assert_eq!(state(), Some("private"));
    for browser in &mut browsers {
        browser.restart(&f, &cid).await;
        assert_eq!(state(), Some("private"), "an ICE restart lost somebody");
        while at_agent.try_recv().is_ok() {}
        consulted.hears_the_agent().await;
        audible(&mut at_agent, -1).await;
        nothing_private(&mut at_caller);
    }

    // The consulted person is lost. A restart sent at this very moment is not
    // part of this test: the server refuses it as `ice-restart-failed` with no
    // effect, and this test's browser can't take its offer back.
    let gone = Instant::now();
    let own = store.authenticate(&config.credential).unwrap();
    let admin = store.authenticate(&f.admin).unwrap();
    retried("revoke", || store.revoke(&admin, &own.credential_id)).await;
    audible(&mut at_caller, 1).await;
    eprintln!("the caller was back after {:?}", gone.elapsed());
    assert_eq!(state(), None);
    markers[1].store(MINUS, Ordering::Relaxed);
    while at_agent.try_recv().is_ok() {}
    audible(&mut at_agent, -1).await;
    // The restored call survives one more restart of each.
    for browser in &mut browsers {
        browser.restart(&f, &cid).await;
    }
    if busy_database {
        let over = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (database, done) = (store.clone(), over.clone());
        let other = std::thread::spawn(move || {
            let mut held = 0u32;
            while !done.load(Ordering::Acquire) {
                database
                    .with_primary_sql_held_for_test(|| {
                        std::thread::sleep(Duration::from_millis(3));
                    })
                    .unwrap();
                held += 1;
                std::thread::sleep(Duration::from_millis(1));
            }
            held
        });
        for browser in &mut browsers {
            browser.restart(&f, &cid).await;
        }
        over.store(true, Ordering::Release);
        let held = other.join().unwrap();
        eprintln!("the database was in use {held} times during the two restarts");
        assert!(held > 10, "{held}");
    }
    while at_caller.try_recv().is_ok() {}
    while at_agent.try_recv().is_ok() {}
    audible(&mut at_caller, 1).await;
    audible(&mut at_agent, -1).await;
    drop(browsers);
    consulted.stop.cancel();
    consulted.task.await.unwrap();
    for (stop, task) in senders {
        stop.cancel();
        let _ = task.await;
    }
    let _ = desk.shutdown().await;
    f.server.shutdown().await.unwrap();
}
