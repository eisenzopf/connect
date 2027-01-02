//! A browser call starts from real decoded audio in both directions. SDP,
//! completed offers and one-way packets never start it, and a private
//! connection neither starts the public Session nor appears in it.
use super::*;
use crate::{canonical_webtransport_media::tone_packet, canonical_webtransport_mixed as native};
use connect_client::canonical::{CanonicalHttpClient, CommandScope};
use connect_protocol::{
    connection_control::OfferIntent,
    events::{SessionActiveConnection, SessionStarted},
    provisioning::IdentityKind,
    transitions::{
        HoldTreatment, OutgoingDisposition, RoleScope, TransitionCommand, TransitionIntent,
    },
};

#[path = "browser_appends.rs"]
mod browser_appends;
#[path = "browser_commands.rs"]
mod browser_commands;
#[path = "browser_cost.rs"]
mod browser_cost;
#[path = "browser_custody.rs"]
mod browser_custody;
#[path = "membership_change.rs"]
mod membership_change;
#[path = "../../canonical_native_connections/identities.rs"]
mod party;
#[path = "restart_end.rs"]
mod restart_end;

const SESSION: &str = "http3-media-session";
const BROWSER: [&str; 2] = ["rtc-connection-0", "rtc-connection-1"];

/// Waits for this many recorded flows, then reads one coherent observation.
async fn observed(
    f: &Fixture,
    cid: &str,
    expected: &[(&str, &str)],
    state: &str,
) -> Option<SessionStarted> {
    let (view, flows, started) = tokio::time::timeout(
        Duration::from_secs(5),
        f.server
            .service
            .session_activation_for_test(cid, SESSION, expected.len()),
    )
    .await
    .unwrap_or_else(|_| panic!("real audio on {expected:?} was never recorded"))
    .expect("installed Session owner");
    let found = |flows: &[SessionActiveConnection]| {
        flows
            .iter()
            .map(|c| (c.connid.clone(), c.transport.clone()))
            .collect::<Vec<_>>()
    };
    let mut wanted = expected
        .iter()
        .map(|(id, transport)| ((*id).to_owned(), (*transport).to_owned()))
        .collect::<Vec<_>>();
    wanted.sort();
    assert_eq!(found(&flows), wanted);
    assert_eq!(view.state, state);
    assert_eq!(started.is_some(), state == "active");
    if let Some(started) = &started {
        assert_eq!(started.participants_present.len(), 2);
        assert_eq!(started.session.state, "active");
    }
    started
}

struct Browser {
    peer: Arc<RvoipPeerConnection>,
    sender: (CancellationToken, tokio::task::JoinHandle<u64>),
}
impl Browser {
    async fn join(
        f: &Fixture,
        ws: &mut Peer,
        config: &CanonicalClientConfig,
        cid: &str,
        i: usize,
    ) -> Self {
        let peer = connect(ws, cid, i).await;
        let sender = publish(&peer, if i == 0 { 0x80 } else { 0x00 });
        // Admission itself waits for the first packet this browser sends.
        completed(f, config, &format!("rtc-offer-{i}")).await;
        Self { peer, sender }
    }
    async fn leave(self) {
        self.sender.0.cancel();
        assert!(self.sender.1.await.unwrap() > 0);
        self.peer.close().await.unwrap();
    }
}

async fn proposal(cid: &str, i: usize, direction: &str) -> (Arc<RvoipPeerConnection>, Value) {
    let peer = RvoipPeerConnection::new(&audio_config(), PeerRole::Offerer)
        .await
        .unwrap();
    let sdp = peer.create_offer_and_gather().await.unwrap();
    let sdp = sdp.replace("a=sendrecv", &format!("a={direction}"));
    let mut value = offer(cid, &sdp);
    value["sid"] = json!(SESSION);
    value["connid"] = json!(BROWSER[i]);
    value["operation_id"] = json!(format!("rtc-offer-{i}"));
    value["payload"]["streams_offered"][0]["id"] = json!(format!("rtc-audio-{i}"));
    value["payload"]["streams_offered"][0]["direction"] = json!(direction);
    (peer, value)
}

/// A connected browser that has sent no packet yet.
async fn connect(ws: &mut Peer, cid: &str, i: usize) -> Arc<RvoipPeerConnection> {
    let (peer, value) = proposal(cid, i, "sendrecv").await;
    ws.send(value, true).await;
    answered(ws, &peer).await;
    peer
}

async fn answered(ws: &mut Peer, peer: &Arc<RvoipPeerConnection>) {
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
}

async fn listen(
    f: &Fixture,
    ws: &mut Peer,
    config: &CanonicalClientConfig,
    cid: &str,
    i: usize,
    source: &str,
) {
    let operation = format!("rtc-listen-{i}");
    let subscriptions = json!({"subscriptions":[{"from_participant":source,"kinds":["audio"]}]});
    let request = scoped(cid, i, "stream.subscribe", &operation, 1, subscriptions);
    command(ws, request).await;
    completed(f, config, &operation).await;
}

async fn host(f: &Fixture) -> Arc<SignalingHost> {
    let host = SignalingHost::new(audio_config(), 2).unwrap();
    f.server
        .service
        .install_canonical_webrtc(host.clone())
        .unwrap();
    host
}

/// The one start notice this peer gets, and any wrong second one.
async fn starts(ws: &mut Peer, cid: &str, participant: &str) -> Vec<Value> {
    for left in (0..30).rev() {
        session_role_snapshot(ws, cid, participant).await;
        let mut seen = ws.notices.iter();
        let seen = seen.by_ref().filter(|n| n["type"] == "session.started");
        let seen = seen.cloned().collect::<Vec<_>>();
        if left == 0 || seen.len() > 1 {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    unreachable!()
}

struct Call {
    f: Fixture,
    other: CanonicalClientConfig,
    cid: String,
    initiator: String,
    recipient: String,
    sockets: [Peer; 2],
    browsers: [Browser; 2],
    started: SessionStarted,
    _host: Arc<SignalingHost>,
}

/// Two browsers and nothing else, followed from the first offer to active.
async fn browser_call() -> Call {
    browser_call_while(None).await
}

/// `held`: how long somebody else keeps the Core Session while the second
/// browser's start takes its last reading.
async fn browser_call_while(held: Option<Duration>) -> Call {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, initiator, recipient) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let a = Browser::join(&f, &mut first, &f.client, &cid, 0).await;
    if let Some(held) = held {
        f.server
            .service
            .hold_session_at_browser_start_for_test(&cid, held)
            .unwrap();
    }
    let b = Browser::join(&f, &mut second, &other, &cid, 1).await;
    // Both offers completed and both microphones reach the server, yet
    // neither person hears anything.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(observed(&f, &cid, &[], "accepted").await.is_none());
    listen(&f, &mut first, &f.client, &cid, 0, &recipient).await;
    let (_a, mut hears_a) = receiver(&a.peer, 0).await;
    audible(&mut hears_a, -1).await;
    let one = [(BROWSER[0], "websocket+webrtc")];
    assert!(observed(&f, &cid, &one, "accepted").await.is_none());
    listen(&f, &mut second, &other, &cid, 1, &initiator).await;
    let (_b, mut hears_b) = receiver(&b.peer, 1).await;
    audible(&mut hears_b, 1).await;
    let both = BROWSER.map(|id| (id, "websocket+webrtc"));
    let started = observed(&f, &cid, &both, "active").await.unwrap();
    assert_eq!(started.active_connections.len(), 2);
    audible(&mut hears_a, -1).await;
    Call {
        f,
        other,
        cid,
        initiator,
        recipient,
        sockets: [first, second],
        browsers: [a, b],
        started,
        _host,
    }
}

impl Call {
    async fn finish(self) {
        for browser in self.browsers {
            browser.leave().await;
        }
        for mut ws in self.sockets {
            ws.socket.close(None).await.unwrap();
        }
        self.f.server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_only_call_starts_once_when_both_people_really_hear_each_other() {
    let mut call = browser_call().await;
    let (f, cid) = (&call.f, call.cid.as_str());
    // A stream change installs new ports with fresh first packets.
    let mut change =
        |op: &str, kind: &str, revision, payload| scoped(&call.cid, 0, kind, op, revision, payload);
    let off = json!({"strm_ids":["rtc-audio-1"]});
    let on = json!({"subscriptions":[{"strm_id":"rtc-audio-1"}]});
    let off = change("rtc-off", "stream.unsubscribe", 2, off);
    let on = change("rtc-on", "stream.subscribe", 3, on);
    for (op, request) in [("rtc-off", off), ("rtc-on", on)] {
        command(&mut call.sockets[0], request).await;
        completed(f, &f.client, op).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let both = BROWSER.map(|id| (id, "websocket+webrtc"));
    let again = observed(f, cid, &both, "active").await.unwrap();
    assert_eq!(again, call.started);
    let (stored, _) = f
        .server
        .store
        .session_started_template(cid, SESSION)
        .unwrap();
    assert_eq!(stored, call.started);
    for (ws, who) in call
        .sockets
        .iter_mut()
        .zip([&call.initiator, &call.recipient])
    {
        let seen = starts(ws, cid, who).await;
        assert_eq!(seen.len(), 1, "{seen:?}");
        let connections = seen[0]["payload"]["active_connections"].as_array().unwrap();
        assert_eq!(connections.len(), 2);
        assert!(connections
            .iter()
            .all(|c| c["transport"] == "websocket+webrtc"));
    }
    call.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_starts_although_another_join_holds_the_session_at_that_moment() {
    // Without the wait the second browser's connection ends here and the call
    // never turns active.
    let call = browser_call_while(Some(Duration::from_millis(300))).await;
    let pending = call
        .f
        .server
        .service
        .session_hold_at_browser_start_pending_for_test()
        .unwrap();
    assert!(!pending, "the start never met the held Session");
    call.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_between_a_browser_and_a_native_app_starts_from_both_real_flows() {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    native::quic_endpoint(&f, &other);
    let (cid, initiator, recipient) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut ws = Peer::open(&f).await;
    let mut app = CanonicalClient::open(other.clone()).await.unwrap();
    let browser = Browser::join(&f, &mut ws, &f.client, &cid, 0).await;
    let handle = native::offer(&mut app, &cid).await;
    let handle = native::subscribe(&mut app, &cid, &initiator, handle).await;
    speak(&app, handle, 1, async {
        // The app hears the browser and speaks: its half is complete.
        let app_only = [("mixed-native-connection", "quic")];
        assert!(observed(&f, &cid, &app_only, "accepted").await.is_none());
        listen(&f, &mut ws, &f.client, &cid, 0, &recipient).await;
        let started = observed(
            &f,
            &cid,
            &[
                ("mixed-native-connection", "quic"),
                (BROWSER[0], "websocket+webrtc"),
            ],
            "active",
        )
        .await
        .unwrap();
        assert_eq!(started.active_connections.len(), 2);
    })
    .await;
    assert_eq!(starts(&mut ws, &cid, &initiator).await.len(), 1);
    browser.leave().await;
    ws.socket.close(None).await.unwrap();
    app.shutdown().await.unwrap();
    f.server.shutdown().await.unwrap();
}

/// Joins like any browser, then sends no packet until told to go on.
fn pausable(
    peer: &Arc<RvoipPeerConnection>,
    marker: u8,
) -> (
    Arc<AtomicU8>,
    (CancellationToken, tokio::task::JoinHandle<u64>),
) {
    let track = peer.local_audio_track().unwrap();
    let ssrc = peer.local_audio_ssrc().unwrap();
    let speaking = Arc::new(AtomicU8::new(1));
    let (flag, stop) = (speaking.clone(), CancellationToken::new());
    let cancel = stop.clone();
    let task = tokio::spawn(async move {
        let (mut sequence, mut sent) = (1u16, 0);
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        while cancel.run_until_cancelled(tick.tick()).await.is_some() {
            if flag.load(Ordering::Relaxed) == 0 {
                continue;
            }
            let timestamp = u32::from(sequence) * 160;
            let mut packet =
                rvoip_webrtc::media::opus_rtp_packet_for_ssrc(ssrc, sequence, timestamp);
            packet.header.payload_type = 0;
            packet.payload = vec![marker; 160].into();
            if track.write_rtp_with_extensions(packet, &[]).await.is_err() {
                break;
            }
            sequence = sequence.wrapping_add(1);
            sent += 1;
        }
        sent
    });
    (speaking, (stop, task))
}

/// A muted microphone that still sends silence is ordinary media. This person
/// stops sending altogether, so the other one hears nothing until they resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_waits_for_a_joiner_who_fell_silent_and_starts_when_they_are_heard() {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, initiator, recipient) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let a = Browser::join(&f, &mut first, &f.client, &cid, 0).await;
    let peer = connect(&mut second, &cid, 1).await;
    let (speaking, sender) = pausable(&peer, 0x00);
    let b = Browser { peer, sender };
    completed(&f, &other, "rtc-offer-1").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    speaking.store(0, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(200)).await;
    listen(&f, &mut first, &f.client, &cid, 0, &recipient).await;
    listen(&f, &mut second, &other, &cid, 1, &initiator).await;
    let (_b, mut hears_b) = receiver(&b.peer, 1).await;
    audible(&mut hears_b, 1).await;
    let hears = [(BROWSER[1], "websocket+webrtc")];
    assert!(observed(&f, &cid, &hears, "accepted").await.is_none());
    speaking.store(1, Ordering::Relaxed);
    let both = BROWSER.map(|id| (id, "websocket+webrtc"));
    observed(&f, &cid, &both, "active").await.unwrap();
    assert_eq!(starts(&mut first, &cid, &initiator).await.len(), 1);
    a.leave().await;
    b.leave().await;
    f.server.shutdown().await.unwrap();
}

/// A browser that negotiated sending and never sends a packet is not admitted,
/// so it holds no Connection that could flow or start anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_that_never_sends_its_negotiated_audio_is_not_admitted() {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, _, _) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut ws = Peer::open(&f).await;
    let silent = connect(&mut ws, &cid, 0).await;
    let ended = tokio::time::timeout(Duration::from_secs(40), async {
        loop {
            let row = record(&f, &f.client, "rtc-offer-0");
            // At its deadline the offer can read "unknown" for a moment. That
            // is not an end: an offer that stays unknown fails here.
            if row.state.terminal() {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the unadmitted offer ends at its own deadline");
    assert_eq!(ended.state, OperationState::Failed, "{ended:?}");
    assert!(observed(&f, &cid, &[], "accepted").await.is_none());
    silent.close().await.unwrap();
    f.server.shutdown().await.unwrap();
}

/// The browser profile has no listen-only audio, so nobody can wait forever
/// for a browser that negotiated only one direction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listen_only_browser_offer_is_refused() {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    let (cid, _, _) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut ws = Peer::open(&f).await;
    let (peer, value) = proposal(&cid, 0, "recvonly").await;
    ws.send(value, true).await;
    let refused = ws.read().await;
    assert_eq!(refused.kind(), "error", "{:?}", refused.original());
    assert_eq!(refused.original()["payload"]["category"], "unsupported");
    peer.close().await.unwrap();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cameras_that_go_off_do_not_hold_up_a_call_that_is_heard_both_ways() {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = SignalingHost::new(av::config(), 2).unwrap();
    f.server
        .service
        .install_canonical_webrtc(_host.clone())
        .unwrap();
    let other = canonical_webtransport_media::other(&f);
    provision_media_config(&f, &f.client, 0, &["audio", "video"]).await;
    provision_media_config(&f, &other, 1, &["audio", "video"]).await;
    let (cid, initiator, recipient) = canonical_webtransport_media::accepted_caps(
        &f,
        &other,
        "voice+video",
        json!({"audio":["opus"],"video":["vp8"]}),
    )
    .await;
    let mut sockets = [Peer::open(&f).await, Peer::open_config(&f, &other).await];
    let configs = [&f.client, &other];
    let mut browsers = vec![];
    for (i, ws) in sockets.iter_mut().enumerate() {
        let peer = RvoipPeerConnection::new(&av::config(), PeerRole::Offerer)
            .await
            .unwrap();
        peer.add_local_audio_track().await.unwrap();
        peer.add_local_video_track().await.unwrap();
        let sdp = peer.create_offer_and_gather().await.unwrap();
        ws.send(av::request(&cid, i, &sdp), true).await;
        answered(ws, &peer).await;
        let sender = opus::producer(&peer, 440.0);
        // One tiny key frame header admits the camera, which then goes off.
        // Nobody selects it, so no video ever leaves the server either.
        let picture = vec![0x10, 0x02, 0x00, 0x9d, 0x01, 0x2a, 0x10, 0x00, 0x10, 0x00];
        let camera = av::video_producer(&peer, picture);
        completed(&f, configs[i], &format!("rtc-offer-{i}")).await;
        camera.0.cancel();
        assert!(camera.1.await.unwrap() > 0);
        browsers.push(Browser { peer, sender });
    }
    listen(&f, &mut sockets[0], configs[0], &cid, 0, &recipient).await;
    listen(&f, &mut sockets[1], configs[1], &cid, 1, &initiator).await;
    let both = BROWSER.map(|id| (id, "websocket+webrtc"));
    observed(&f, &cid, &both, "active").await.unwrap();
    for browser in browsers {
        browser.leave().await;
    }
    f.server.shutdown().await.unwrap();
}

/// Real packets from a native client for as long as the other work runs.
async fn speak<T>(
    client: &CanonicalClient,
    handle: u16,
    first: u32,
    work: impl std::future::Future<Output = T>,
) -> T {
    let talking = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for sequence in first.. {
            tick.tick().await;
            // A refused packet is not a failure while roles are changing.
            let _ = client.send_native_media_datagram(&tone_packet(handle, sequence, 16));
        }
    };
    tokio::select! {
        _ = talking => unreachable!(),
        value = work => value,
    }
}

/// Reads one operation as its issuer would until it completes.
pub(super) async fn settled(http: &mut CanonicalHttpClient, cid: &str, operation: &str) -> String {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        ..Default::default()
    };
    let mut last = None;
    for _ in 0..400 {
        if let Ok(row) = http.operation_get(operation, scope.clone()).await {
            if row.state == rvoip_uctp::v2::OperationState::Completed {
                return row.record_id.unwrap().as_str().to_owned();
            }
            let pending = !matches!(
                row.state,
                rvoip_uctp::v2::OperationState::Failed | rvoip_uctp::v2::OperationState::Unknown
            );
            assert!(pending, "{row:?}");
            last = Some(row);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{operation} did not complete: {last:?}");
}

fn request(cid: &str, operation: &str, revision: u64, action: Action) -> Request {
    Request {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action,
    }
}

/// The browser agent's accepted request for a private talk with a consultant
/// who has no media yet.
struct Consultation {
    agent: CanonicalClient,
    consultant: CanonicalClient,
    config: CanonicalClientConfig,
    endpoint: String,
    target: String,
    controller: CanonicalHttpClient,
    consult: TransitionCommand,
    origin: connect_store::NativeConsultationOrigin,
}

async fn consultation(call: &mut Call) -> Consultation {
    let (f, cid) = (&call.f, call.cid.clone());
    let store = f.server.store.clone();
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
    // The consultant joins the Session without any media of their own.
    let mut agent = CanonicalClient::open(f.client.clone()).await.unwrap();
    let room = agent
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|room| room.id == cid)
        .unwrap();
    let added = agent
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
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["stream.subscribe".into(), "session.handoff".into()]);
    let (config, endpoint) = party::provision_native_party(
        f,
        &identity_id,
        221,
        vec!["audio".into()],
        scope,
        chrono::Utc::now().timestamp() + 600,
    );
    let mut consultant = CanonicalClient::open(config.clone()).await.unwrap();
    let capabilities = json!({"audio":["g.711-mu"]});
    let (revision, _) = session_role_snapshot(&mut call.sockets[0], &cid, &call.initiator).await;
    let invite = Action::Invite {
        participants: vec![target.clone()],
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: capabilities.clone(),
    };
    agent
        .session_command(request(&cid, "invite-consultant", revision, invite))
        .await
        .unwrap();
    let (revision, _) = session_role_snapshot(&mut call.sockets[0], &cid, &call.initiator).await;
    let accept = Action::Accept { capabilities };
    consultant
        .session_command(request(&cid, "accept-consultant", revision, accept))
        .await
        .unwrap();

    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["session.consult".into(), "session.handoff".into()]);
    let key = store
        .issue(
            &f.client.identity_id,
            scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut http = canonical_http_config(f);
    http.credential = key.token;
    let mut controller = CanonicalHttpClient::open(http).await.unwrap();
    let (revision, _) = session_role_snapshot(&mut call.sockets[0], &cid, &call.initiator).await;
    let consult = TransitionCommand {
        operation_id: "browser-consults".into(),
        conversation_id: cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(BROWSER[0].into()),
        expected_revision: revision,
        intent: TransitionIntent::Consult {
            retained_connid: BROWSER[1].into(),
            private_participants: vec![call.initiator.clone(), target.clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    controller.transition(consult.clone()).await.unwrap();
    let origin = store
        .native_consultation_origin(&key.id, consult.clone())
        .unwrap();
    Consultation {
        agent,
        consultant,
        config,
        endpoint,
        target,
        controller,
        consult,
        origin,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_agent_consults_privately_and_hands_off_without_revealing_the_private_audio() {
    let mut call = browser_call().await;
    let Consultation {
        agent,
        mut consultant,
        config,
        endpoint,
        target,
        mut controller,
        consult,
        origin,
    } = consultation(&mut call).await;
    let (f, cid) = (&call.f, call.cid.clone());
    let store = f.server.store.clone();
    let offer = json!({"substrate":"quic",
        "capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},
        "private_consultation":{"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()},
        "streams_offered":[{"id":"private-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    store
        .register_native_consultation_leg(
            &origin,
            OfferIntent {
                operation_id: "offer-private-leg".into(),
                conversation_id: cid.clone(),
                session_id: SESSION.into(),
                connection_id: "private-leg".into(),
                by_participant: None,
                expected_revision: Some(0),
                offer: offer.clone(),
            },
            &endpoint,
        )
        .unwrap();
    let offered = CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some("private-leg".into()),
        operation_id: Some("offer-private-leg".into()),
        expected_revision: Some(0),
    };
    let id = consultant
        .send_value("connection.offer", offer, offered.clone())
        .await
        .unwrap();
    let answer = native::next(&mut consultant).await;
    assert_eq!(answer.kind(), "connection.answer", "{answer:?}");
    let callback = native::next(&mut consultant).await;
    assert_eq!(callback.kind(), "connection.offer", "{callback:?}");
    let handle = native::answer(&mut consultant, &callback, &offered, &id).await;
    let mut http = canonical_http_config(f);
    http.credential = config.credential.clone();
    let mut own = CanonicalHttpClient::open(http).await.unwrap();
    let policy = settled(&mut own, &cid, "offer-private-leg").await;
    controller.transition(consult.clone()).await.unwrap();

    let both = BROWSER.map(|id| (id, "websocket+webrtc"));
    let handoff = speak(&consultant, handle, 1, async {
        // Private audio really flows, and the public Session stays as it was.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let seen = observed(f, &cid, &both, "active").await.unwrap();
        assert_eq!(seen, call.started);
        let (revision, _) =
            session_role_snapshot(&mut call.sockets[0], &cid, &call.initiator).await;
        let handoff = TransitionCommand {
            operation_id: "browser-hands-off".into(),
            expected_revision: revision,
            intent: TransitionIntent::Handoff {
                source_participant: call.initiator.clone(),
                target_participant: target.clone(),
                retained_connid: BROWSER[1].into(),
                candidate_connid: Some("private-leg".into()),
                outgoing: OutgoingDisposition::Observe,
                role_scope: RoleScope::Session,
                expected_conversation_revision: None,
            },
            payload_extensions: std::collections::BTreeMap::from([
                ("policy_ref".into(), json!(policy)),
                ("consultation_record_id".into(), json!(origin.record_id())),
            ]),
            ..consult
        };
        controller.transition(handoff).await.unwrap();
        settled(&mut controller, &cid, "browser-hands-off").await;
    });
    handoff.await;
    // The customer never heard of the private connection.
    let seen = starts(&mut call.sockets[1], &cid, &call.recipient).await;
    assert_eq!(seen.len(), 1);
    assert!(!serde_json::to_string(&seen)
        .unwrap()
        .contains("private-leg"));
    let (stored, _) = store.session_started_template(&cid, SESSION).unwrap();
    assert_eq!(stored, call.started);
    agent.shutdown().await.unwrap();
    consultant.shutdown().await.unwrap();
    call.finish().await;
}

/// A browser asks for a private talk on its public connection. The private
/// connection itself is refused before a peer, a name or a record exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_cannot_hold_the_private_connection_of_its_consultation() {
    let mut call = browser_call().await;
    let Consultation {
        agent,
        consultant,
        origin,
        ..
    } = consultation(&mut call).await;
    let cid = call.cid.clone();
    let facts = |f: &Fixture| -> (i64, i64) {
        rusqlite::Connection::open_with_flags(
            &f.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
        .query_row(
            "SELECT count(*),count(*) FILTER (WHERE mutation_id='browser-private-offer')
             FROM durable_journal_facts",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    let before = facts(&call.f);
    let allocations = call._host.adapter().total_allocations();
    let (browser, mut private) = proposal(&cid, 0, "sendrecv").await;
    private["connid"] = json!("browser-private-leg");
    private["operation_id"] = json!("browser-private-offer");
    private["payload"]["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()});
    refused(&mut call.sockets[0], private, "forbidden", 403).await;
    assert_eq!(facts(&call.f), before);
    assert_eq!(call._host.adapter().total_allocations(), allocations);
    assert_eq!(call._host.adapter().route_count(), 2);
    let both = BROWSER.map(|id| (id, "websocket+webrtc"));
    let seen = observed(&call.f, &cid, &both, "active").await.unwrap();
    assert_eq!(seen, call.started);
    browser.close().await.unwrap();
    agent.shutdown().await.unwrap();
    consultant.shutdown().await.unwrap();
    call.finish().await;
}
