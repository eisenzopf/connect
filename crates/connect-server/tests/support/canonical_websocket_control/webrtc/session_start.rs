//! A browser call starts from real decoded audio in both directions. SDP,
//! completed offers and one-way packets never start it, and a private
//! connection neither starts the public Session nor appears in it.
use super::*;
use crate::{canonical_webtransport_media::tone_packet, canonical_webtransport_mixed as native};
use connect_client::canonical::{CanonicalHttpClient, CommandScope};
use connect_protocol::{
    events::{SessionActiveConnection, SessionStarted},
    provisioning::IdentityKind,
    transitions::{
        HoldTreatment, OfferIntent, OutgoingDisposition, RoleScope, TransitionCommand,
        TransitionIntent,
    },
};

#[path = "../../canonical_native_connections/identities.rs"]
mod party;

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
        let peer = connect(f, ws, config, cid, i, "sendrecv").await;
        let sender = publish(&peer, if i == 0 { 0x80 } else { 0x00 });
        Self { peer, sender }
    }
    async fn leave(self) {
        self.sender.0.cancel();
        assert!(self.sender.1.await.unwrap() > 0);
        self.peer.close().await.unwrap();
    }
}

/// A connected browser that has sent no packet yet.
async fn connect(
    f: &Fixture,
    ws: &mut Peer,
    config: &CanonicalClientConfig,
    cid: &str,
    i: usize,
    direction: &str,
) -> Arc<RvoipPeerConnection> {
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
    ws.send(value, true).await;
    answered(f, ws, config, i, &peer).await;
    peer
}

async fn answered(
    f: &Fixture,
    ws: &mut Peer,
    config: &CanonicalClientConfig,
    i: usize,
    peer: &RvoipPeerConnection,
) {
    let answer = ws.read().await;
    assert_eq!(answer.kind(), "connection.answer", "{answer:?}");
    let sdp = answer.original()["payload"]["substrate_setup"]["sdp"].clone();
    peer.set_remote_answer(sdp.as_str().unwrap()).await.unwrap();
    peer.wait_connected(Duration::from_secs(5)).await.unwrap();
    completed(f, config, &format!("rtc-offer-{i}")).await;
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

/// Every notice this peer saw, after its socket has answered once more.
async fn starts(ws: &mut Peer, cid: &str, participant: &str) -> Vec<Value> {
    session_role_snapshot(ws, cid, participant).await;
    ws.notices
        .iter()
        .filter(|n| n["type"] == "session.started")
        .cloned()
        .collect()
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
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, initiator, recipient) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let a = Browser::join(&f, &mut first, &f.client, &cid, 0).await;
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

/// A muted microphone that still sends silence is ordinary media. This person
/// sends no packet at all, so nobody hears or is heard until their first one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_waits_for_a_joiner_who_sends_nothing_and_starts_with_their_first_packet() {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, initiator, recipient) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let a = Browser::join(&f, &mut first, &f.client, &cid, 0).await;
    let quiet = connect(&f, &mut second, &other, &cid, 1, "sendrecv").await;
    listen(&f, &mut first, &f.client, &cid, 0, &recipient).await;
    listen(&f, &mut second, &other, &cid, 1, &initiator).await;
    let (_b, mut hears_b) = receiver(&quiet, 1).await;
    audible(&mut hears_b, 1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(observed(&f, &cid, &[], "accepted").await.is_none());
    let b = Browser {
        sender: publish(&quiet, 0x00),
        peer: quiet,
    };
    let both = BROWSER.map(|id| (id, "websocket+webrtc"));
    observed(&f, &cid, &both, "active").await.unwrap();
    assert_eq!(starts(&mut first, &cid, &initiator).await.len(), 1);
    a.leave().await;
    b.leave().await;
    f.server.shutdown().await.unwrap();
}

/// A listener flows once they hear someone. The speaker negotiated both ways
/// and hears nobody, so their own half is not complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_flows_from_what_they_hear_and_never_needs_to_send() {
    let f = configured_end_scope("EdDSA", 12, None, true).await;
    let _host = host(&f).await;
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, initiator, _) = canonical_webtransport_media::accepted(&f, &other).await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let quiet = connect(&f, &mut first, &f.client, &cid, 0, "sendrecv").await;
    let listener = connect(&f, &mut second, &other, &cid, 1, "recvonly").await;
    listen(&f, &mut second, &other, &cid, 1, &initiator).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(observed(&f, &cid, &[], "accepted").await.is_none());
    let a = Browser {
        sender: publish(&quiet, 0x80),
        peer: quiet,
    };
    let hears = [(BROWSER[1], "websocket+webrtc")];
    assert!(observed(&f, &cid, &hears, "accepted").await.is_none());
    a.leave().await;
    listener.close().await.unwrap();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cameras_that_stay_off_do_not_hold_up_a_call_that_is_heard_both_ways() {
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
        answered(&f, ws, configs[i], i, &peer).await;
        // Only the microphone: video is negotiated both ways and never sent.
        let sender = opus::producer(&peer, 440.0);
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

async fn settled(f: &Fixture, credential: &str, operation: &str, wanted: OperationState) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let row = f
                .server
                .store
                .execute_operation_action(
                    credential,
                    OperationAction::Get {
                        operation_id: operation.into(),
                    },
                )
                .unwrap();
            if row.state == wanted {
                return;
            }
            assert!(
                matches!(
                    row.state,
                    OperationState::Accepted | OperationState::Preparing
                ),
                "{row:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{operation} did not settle"));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_agent_consults_privately_and_hands_off_without_revealing_the_private_audio() {
    let mut call = browser_call().await;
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
    let own = store
        .authenticate(&config.credential)
        .unwrap()
        .credential_id;
    settled(f, &own, "offer-private-leg", OperationState::Completed).await;
    controller.transition(consult.clone()).await.unwrap();

    let both = BROWSER.map(|id| (id, "websocket+webrtc"));
    let handoff = speak(&consultant, handle, 1, async {
        // Private audio really flows, and the public Session stays as it was.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let seen = observed(f, &cid, &both, "active").await.unwrap();
        assert_eq!(seen, call.started);
        let policy = store
            .execute_operation_action(
                &own,
                OperationAction::Get {
                    operation_id: "offer-private-leg".into(),
                },
            )
            .unwrap()
            .record_id;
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
        settled(f, &key.id, "browser-hands-off", OperationState::Completed).await;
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
