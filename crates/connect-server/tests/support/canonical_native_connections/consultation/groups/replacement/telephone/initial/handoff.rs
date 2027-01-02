//! A caller on a phone is handed from an agent, or from an AI, to a person.
//! Every claim is about audio at the phone or at a person's device.
use super::*;
use connect_protocol::transitions::{OutgoingDisposition, RoleScope};
#[path = "handoff/device.rs"]
mod device;
#[path = "handoff/kept.rs"]
mod kept;
#[path = "handoff/kept_private.rs"]
mod kept_private;
#[path = "handoff/keys.rs"]
mod keys;
#[path = "handoff/later.rs"]
mod later;
#[path = "handoff/queued.rs"]
mod queued;
#[path = "handoff/stopped.rs"]
pub(super) mod stopped;

/// The order that gate 6 asks for, one step after the other.
pub(super) const THEN_OWN_PHONE: &str = "handoff-ai-consulted-then-own-phone";
pub(super) const OVERTAKEN_BY_THE_PHONE: &str = "device-own-phone-right-behind-the-switch";
/// The same, and first every way in which the phone does not take over.
pub(super) const THEN_MISSED_PHONE: &str = "handoff-ai-consulted-then-missed-phone";

#[derive(Clone, Copy, PartialEq)]
pub(super) enum From {
    Agent,
    Ai,
}
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Way {
    Direct,
    /// Direct, to a person who joined after the phone was called.
    ToALaterGuest,
    AfterPrivateTalk,
    /// Direct, and the agent leaves the call instead of staying to listen.
    AndTheAgentLeaves,
    /// Direct, while two others are in the call: one who hears the phone, and
    /// one who came after it was called and may not.
    BesideOthers,
    /// No handoff: one of those two others is removed from the call.
    AnotherIsRemoved,
    /// No handoff by itself: what is said in private stays there.
    SaidInPrivate(kept_private::Case),
    /// Direct, the agent leaves, and the phone holds a key down meanwhile.
    WhileAKeyIsHeld,
    /// Direct, the agent leaves, and goes on talking with full queues.
    WhileSoundIsQueued,
    /// Direct, and then the new agent does something more with the call.
    Later(later::Later),
    /// The agent before or after the handoff changes device.
    Device(device::Case),
    /// The caller hangs up, or a permission is taken away.
    Stopped(stopped::Stop),
}
impl Way {
    fn after_private_talk(self) -> bool {
        match self {
            Self::Stopped(stop) => stop.after_private_talk,
            Self::Device(case) => case.after_private_talk(),
            way => way == Self::AfterPrivateTalk,
        }
    }
    fn giver_leaves(self) -> bool {
        match self {
            Self::Device(case) => case.giver_leaves(),
            way => matches!(
                way,
                Self::AndTheAgentLeaves | Self::WhileAKeyIsHeld | Self::WhileSoundIsQueued
            ),
        }
    }
    pub(super) fn beside_others(self) -> bool {
        matches!(self, Self::Stopped(stop) if stop.beside_others)
            || matches!(
                self,
                Self::BesideOthers
                    | Self::AnotherIsRemoved
                    | Self::Device(
                        device::Case::BesideOthers
                            | device::Case::RouteAccountAfterwards
                            | device::Case::WatchesSomebody
                            | device::Case::ByALatecomer
                    )
            )
    }
}

/// The call may have pictures too.
pub(super) const WATCHES_SOMEBODY: &str = "device-watches-somebody";

/// The cases of the shared phone fixture, by the name of their signal.
pub(super) fn case(signal: Option<&str>) -> Option<(From, Way)> {
    Some(match signal? {
        "handoff-agent-direct" => (From::Agent, Way::Direct),
        "handoff-agent-later-guest" => (From::Agent, Way::ToALaterGuest),
        "handoff-agent-consulted" => (From::Agent, Way::AfterPrivateTalk),
        "handoff-agent-leaves" => (From::Agent, Way::AndTheAgentLeaves),
        "handoff-agent-beside-others" => (From::Agent, Way::BesideOthers),
        "handoff-agent-key-held" => (From::Agent, Way::WhileAKeyIsHeld),
        "handoff-ai-key-held" => (From::Ai, Way::WhileAKeyIsHeld),
        "handoff-agent-sound-queued" => (From::Agent, Way::WhileSoundIsQueued),
        "handoff-ai-sound-queued" => (From::Ai, Way::WhileSoundIsQueued),
        "handoff-ai-direct" => (From::Ai, Way::Direct),
        "handoff-ai-consulted" => (From::Ai, Way::AfterPrivateTalk),
        kept::SIGNAL => (From::Agent, Way::AnotherIsRemoved),
        THEN_MISSED_PHONE => (From::Ai, Way::Device(device::Case::MissesTheirPhone)),
        THEN_OWN_PHONE => (From::Ai, Way::Device(device::Case::ToTheirPhone)),
        other if kept_private::case(other).is_some() => {
            let case = kept_private::case(other)?;
            (From::Agent, Way::SaidInPrivate(case))
        }
        other => (
            From::Agent,
            match (later::case(other), device::case(other)) {
                (Some(later), _) => Way::Later(later),
                (_, Some(device)) => Way::Device(device),
                _ => Way::Stopped(stopped::case(other)?),
            },
        ),
    })
}
async fn run(signal: &str) {
    initial_selected_signal_case(
        false,
        "EdDSA",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some(signal),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_from_an_agent_directly_to_a_person() {
    run("handoff-agent-direct").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_to_a_person_who_joined_after_the_phone_was_called() {
    run("handoff-agent-later-guest").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_from_an_agent_to_the_person_they_asked_in_private() {
    run("handoff-agent-consulted").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_from_an_ai_directly_to_a_person() {
    run("handoff-ai-direct").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_from_an_ai_to_the_person_it_asked_in_private() {
    run("handoff-ai-consulted").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_on_by_an_agent_who_leaves() {
    run("handoff-agent-leaves").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_on_while_others_are_in_the_call() {
    run("handoff-agent-beside-others").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_on_by_an_agent_while_a_key_is_held() {
    run("handoff-agent-key-held").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_on_by_an_ai_while_a_key_is_held() {
    run("handoff-ai-key-held").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_on_by_an_agent_who_goes_on_talking() {
    run("handoff-agent-sound-queued").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_is_handed_on_by_an_ai_that_goes_on_talking() {
    run("handoff-ai-sound-queued").await;
}

pub(super) fn scope() -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend(
        [
            "stream.subscribe",
            "stream.unsubscribe",
            "session.handoff",
            "dtmf.send",
            "dtmf.receive",
        ]
        .map(str::to_owned),
    );
    scope
}

const GIVES: usize = 0;
const TAKES: usize = 1;

/// Marked packets from the phone that arrive at each connected person.
pub(super) async fn phone_speaks(peer: &PeerSip, peers: &mut [Peer]) -> Vec<usize> {
    let mut heard = vec![0; peers.len()];
    let listen = async {
        let until = tokio::time::Instant::now() + Duration::from_millis(900);
        loop {
            let reads = peers
                .iter_mut()
                .enumerate()
                .filter(|(_, p)| p.live && p.handle != 0)
                .map(|(i, p)| {
                    Box::pin(async move { (i, p.client.receive_native_media_datagram().await) })
                })
                .collect::<Vec<_>>();
            let Ok(((i, bytes), _, _)) = tokio::time::timeout_at(until, select_all(reads)).await
            else {
                return;
            };
            let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&bytes.unwrap()).unwrap();
            if packet
                .rtp
                .payload
                .iter()
                .any(|b| !matches!(*b, 0xff | 0x7f))
            {
                heard[i] += 1;
            }
        }
    };
    tokio::join!(peer.rtp(0), listen);
    heard
}

/// One person speaks. Return what the phone heard of it.
pub(super) async fn person_speaks(
    peer: &PeerSip,
    peers: &mut [Peer],
    who: usize,
    heard_by: &[usize],
    name: &str,
) -> usize {
    let (_, marked) = tokio::join!(
        probe(peers, who, heard_by, name),
        sip_audio(peer, 0, Duration::from_millis(2600))
    );
    marked
}

/// A device that was left behind goes on talking, if its line still takes it.
pub(super) async fn the_phone_does_not_hear(phone: &PeerSip, payload: u8, old: &mut Peer) {
    let mut bytes = [0; 4096];
    while phone.media.try_recv_from(&mut bytes).is_ok() {}
    let talk = async {
        for _ in 0..40 {
            old.sequence += 1;
            let packet =
                rvoip_uctp::substrate::pack_rtp_datagram(&rvoip_uctp::substrate::RtpDatagram {
                    flags: 0,
                    stream_local_id: old.handle,
                    seq: old.sequence,
                    rtp: rvoip_uctp::substrate::RtpMediaPayload {
                        payload: [[0x80; 8], [0x00; 8]].concat().repeat(10).into(),
                        payload_type: 0,
                        sequence_number: old.sequence as u16,
                        timestamp: (old.clock.elapsed().as_micros() * 8 / 1000) as u32,
                        ssrc: audio_probe_ssrc(0),
                    },
                })
                .unwrap();
            // Its line may be closed already. That is as good.
            let _ = old.client.send_native_media_datagram(&packet);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let (_, heard) = tokio::join!(talk, sip_audio(phone, payload, Duration::from_millis(1000)));
    assert_eq!(heard, 0, "the phone still hears the device that was left");
}

/// Each person accepts everything that the call was offered with.
async fn accept(f: &Fixture, peer: &mut Peer, cid: &str) {
    let offered = session_now(f).capabilities_offer.unwrap();
    original_receiver::accept_later(f, peer, cid, offered).await;
}

/// Ask to hear the phone, and say whether that is allowed.
async fn asks_for_the_phone(f: &Fixture, peer: &mut Peer, cid: &str, phone: &str) -> bool {
    let token = &peer.config.as_ref().unwrap().credential;
    let revision =
        crate::canonical_native_connections::identities::own_stream_revision(f, token, &peer.id);
    // A refused request leaves the revision, so the name tells them apart.
    let operation = format!("{}-hears-{phone}-at-{revision}", peer.id);
    let response = peer
        .client
        .request_value(
            "stream.subscribe",
            json!({"subscriptions":[{"from_participant":phone,"kinds":["audio"]}]}),
            CommandScope {
                operation_id: Some(operation),
                conversation_id: Some(cid.into()),
                session_id: Some("native-session".into()),
                connection_id: Some(peer.id.clone()),
                expected_revision: Some(revision),
            },
        )
        .await
        .unwrap();
    let refused = response.frames.iter().any(|frame| {
        let payload = &frame.original()["payload"];
        let code = &payload["problem"]["code"];
        assert!(code.is_null() || code == "forbidden", "{payload}");
        payload["state"] == "failed"
    });
    !refused
}

/// Someone who came after the phone was called. Enrolment reads the agent's own
/// replies, so it goes before any named person's acceptance is relayed there.
async fn someone_comes_late(f: &Fixture, agent: &mut Peer, cid: &str, phone: &str) -> Peer {
    let mut late = enroll_kind_with_scope(
        f,
        &mut agent.client,
        cid,
        "phone-handoff-came-late",
        156,
        true,
        false,
        IdentityKind::Human,
        Some(scope()),
    )
    .await;
    assert!(
        !asks_for_the_phone(f, &mut late, cid, phone).await,
        "someone who came after the phone was called may hear it"
    );
    late
}

/// Someone named by the invitation that called the phone joins and listens.
async fn listener_joins(f: &Fixture, mut listener: Peer, cid: &str, phone: &str) -> Peer {
    accept(f, &mut listener, cid).await;
    let credential = listener.config.as_ref().unwrap().credential.clone();
    let id = listener.id.clone();
    listener.handle = offer_public_audio(f, &mut listener.client, cid, &id, &credential).await;
    assert!(asks_for_the_phone(f, &mut listener, cid, phone).await);
    listener
}

async fn prepare(f: &Fixture, peer: &mut Peer, cid: &str) {
    let operation = format!("offer-{}", peer.id);
    let offer = json!({"substrate":"quic","capabilities":capabilities(),
        "handoff_preparation":{"profile":"connect-handoff-preparation-v1"},
        "streams_offered":[{"id":format!("{}-voice", peer.id),"kind":"audio",
            "direction":"sendrecv","codec_preferences":["g.711-mu"]}]});
    let answer = negotiate_media_payload(&mut peer.client, cid, &operation, &peer.id, offer).await;
    let credential = &peer.config.as_ref().unwrap().credential;
    wait_native_operation(f, credential, cid, &operation).await;
    peer.handle = handle(&answer);
}

/// The AI joins the call by its own connection and the agent leaves it.
async fn only_the_ai_stays(
    f: &Fixture,
    peer: &PeerSip,
    mut agent: Peer,
    mut ai: Peer,
    phone: &str,
    cid: &str,
) -> Peer {
    let credential = ai.config.as_ref().unwrap().credential.clone();
    ai.handle = offer_public_audio(f, &mut ai.client, cid, &ai.id, &credential).await;
    // The join is still being saved, and a read beside that is refused as busy.
    let hears_from =
        crate::canonical_native_connections::identities::settled_stream_revision(f, &ai.id).await;
    stream_control(
        &mut ai.client,
        cid,
        &ai.id,
        "ai-hears-the-phone",
        hears_from,
        "stream.subscribe",
        json!({"subscriptions":[{"from_participant":phone,"kinds":["audio"]}]}),
    )
    .await;
    agent
        .client
        .session_command(Request {
            operation_id: "agent-leaves-the-ai-alone".into(),
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision(f)),
            action: Action::Leave {
                participant_id: agent.participant.clone(),
            },
        })
        .await
        .unwrap();
    agent.client.close();
    let mut alone = [ai];
    sip_native_duplex(peer, &mut alone, 0, "phone-and-ai").await;
    let [ai] = alone;
    ai
}

/// A handoff that is ready to be sent, and the credential that may send it.
struct Handover {
    key: String,
    controller: CanonicalHttpClient,
    command: TransitionCommand,
}

async fn hand_over(
    f: &Fixture,
    peers: &mut [Peer],
    (gives, takes): (usize, usize),
    cid: &str,
    phone: &str,
    operation: &str,
    outgoing: OutgoingDisposition,
    consultation: Option<String>,
) -> Handover {
    let prepared = format!("offer-{}", peers[takes].id);
    let policy = peers[takes]
        .client
        .operation_get(
            &prepared,
            CommandScope {
                conversation_id: Some(cid.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let policy = serde_json::to_value(policy).unwrap()["record_id"].clone();
    let key = f
        .server
        .store
        .issue(
            &peers[gives].identity,
            scope(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token.clone();
    let controller = CanonicalHttpClient::open(config).await.unwrap();
    let command = TransitionCommand {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(peers[gives].id.clone()),
        expected_revision: revision(f),
        intent: TransitionIntent::Handoff {
            source_participant: peers[gives].participant.clone(),
            target_participant: peers[takes].participant.clone(),
            retained_connid: phone.into(),
            candidate_connid: Some(peers[takes].id.clone()),
            outgoing,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: std::iter::once(("policy_ref".to_owned(), policy))
            .chain(consultation.map(|id| ("consultation_record_id".to_owned(), json!(id))))
            .collect(),
    };
    Handover {
        key: key.id,
        controller,
        command,
    }
}

pub(super) async fn exercise(
    f: Fixture,
    peer: PeerSip,
    mut agent: Peer,
    mut others: Vec<Peer>,
    phone_participant: &str,
    cid: &str,
    (from, way): (From, Way),
    (own, rings): (Option<own_phone::OwnPhone>, Option<PeerSip>),
) {
    let late = if way.beside_others() {
        Some(someone_comes_late(&f, &mut agent, cid, phone_participant).await)
    } else {
        None
    };
    let takes = match others.pop() {
        Some(mut named) => {
            accept(&f, &mut named, cid).await;
            named
        }
        None => {
            enroll_kind_with_scope(
                &f,
                &mut agent.client,
                cid,
                "phone-handoff-later-guest",
                155,
                false,
                false,
                IdentityKind::Human,
                Some(scope()),
            )
            .await
        }
    };
    let beside = match late {
        Some(late) => {
            let listener = others.pop().unwrap();
            vec![
                listener_joins(&f, listener, cid, phone_participant).await,
                late,
            ]
        }
        None => Vec::new(),
    };
    let gives = match from {
        From::Agent => agent,
        From::Ai => {
            let mut ai = others.pop().unwrap();
            accept(&f, &mut ai, cid).await;
            only_the_ai_stays(&f, &peer, agent, ai, phone_participant, cid).await
        }
    };
    let phone: String = live_row(
        &f,
        "SELECT o.connection_id FROM issued_initial_telephone_answers a JOIN private_execution_operations o ON o.record_id=a.operation_record_id",
        [],
        |r| r.get(0),
    );
    let mut peers = vec![gives, takes];
    peers.extend(beside);

    if way == Way::AnotherIsRemoved {
        return kept::exercise(f, peer, peers, cid).await;
    }
    if let Way::SaidInPrivate(case) = way {
        return kept_private::on_a_phone(f, peer, peers, phone, cid, case).await;
    }
    if let Way::Device(case) = way {
        if case.before_any_preparation() {
            return device::exercise(f, peer, peers, &phone, cid, case, own).await;
        }
    }
    // Before the switch. The phone never hears the person who is prepared.
    let consultation = if !way.after_private_talk() {
        prepare(&f, &mut peers[TAKES], cid).await;
        let heard = phone_speaks(&peer, &mut peers).await;
        assert!(
            heard[GIVES] > 10,
            "the call goes on beside the preparation: {heard:?}"
        );
        assert_eq!(heard[TAKES], 0, "the prepared person hears the phone");
        if let [_, _, listener, late] = heard[..] {
            assert!(listener > 10, "the listener lost the phone: {heard:?}");
            assert_eq!(late, 0, "someone who came late hears the phone");
        }
        let heard = person_speaks(&peer, &mut peers, GIVES, &[], "gives-while-prepared").await;
        assert!(heard > 10, "the phone lost its agent: {heard}");
        let heard = person_speaks(&peer, &mut peers, TAKES, &[], "prepared-speaks").await;
        assert_eq!(heard, 0, "the phone hears the prepared person");
        let hears: &[usize] = if peers.len() > 2 {
            &[GIVES, 2]
        } else {
            &[GIVES]
        };
        let keys = keys::pressed(&peer, &mut peers, cid, hears).await;
        assert_eq!(keys[GIVES], "57", "the agent gets the keys: {keys:?}");
        assert_eq!(keys[TAKES], "", "the prepared person gets a key: {keys:?}");
        if let [_, _, listener, late] = &keys[..] {
            assert_eq!(listener, "57", "the listener gets the keys: {keys:?}");
            assert_eq!(late, "", "someone who can't hear the phone gets its keys");
            assert!(!keys::reaches_the_phone(&peer, &mut peers[3], cid, "9").await);
        }
        for (who, digit, may) in [(GIVES, "1", true), (TAKES, "2", false)] {
            let reached = keys::reaches_the_phone(&peer, &mut peers[who], cid, digit).await;
            assert_eq!(reached, may, "a key from {who} before the switch");
        }
        None
    } else {
        let (_, _, record) = begin_request(
            &f,
            &mut peers,
            cid,
            "ask-before-handoff",
            GIVES,
            &phone,
            TAKES,
        )
        .await;
        for (who, by) in [(GIVES, TAKES), (TAKES, GIVES)] {
            let heard = person_speaks(&peer, &mut peers, who, &[by], "private-talk").await;
            assert_eq!(heard, 0, "the phone hears the private talk");
        }
        let heard = phone_speaks(&peer, &mut peers).await;
        assert_eq!(heard, [0, 0], "the phone on hold reaches the private talk");
        let keys = keys::pressed(&peer, &mut peers, cid, &[]).await;
        assert_eq!(keys, ["", ""], "a key on hold reaches the private talk");
        Some(record)
    };

    if let Way::Device(case) = way {
        if !case.after_the_handoff() {
            return device::exercise(f, peer, peers, &phone, cid, case, own).await;
        }
    }
    let staying = if way.giver_leaves() {
        OutgoingDisposition::Leave
    } else {
        OutgoingDisposition::Observe
    };
    let Handover {
        key,
        mut controller,
        command,
    } = hand_over(
        &f,
        &mut peers,
        (GIVES, TAKES),
        cid,
        &phone,
        "hand-the-phone-caller-over",
        staying,
        consultation,
    )
    .await;
    if let Way::Stopped(stop) = way {
        return stopped::exercise(
            f,
            peer,
            peers,
            controller,
            &key,
            command,
            (phone_participant, &phone),
            (stop, rings),
        )
        .await;
    }
    if way == Way::WhileAKeyIsHeld {
        keys::held_over_the_switch(&f, &peer, &mut peers, &mut controller, &command).await;
    } else if way == Way::WhileSoundIsQueued {
        queued::over_the_switch(&f, &peer, &mut peers, &mut controller, &command).await;
    } else {
        controller.transition(command.clone()).await.unwrap();
    }
    let done = with_live_media(
        &mut peers,
        way.giver_leaves().then_some(GIVES),
        wait_state(&f, &key, &command.operation_id, true),
    )
    .await;
    let result = done.result.as_ref().unwrap();
    assert_eq!(result["retained_connection_ids"], json!([phone]));
    assert_eq!(
        result["admitted_connection_ids"],
        json!([peers[TAKES].id.clone()])
    );

    // After it. A former agent who stays listens and is heard by nobody. One
    // who leaves is gone in both directions.
    let stays = !way.giver_leaves();
    let mut held = keys::arrive(&mut peers, cid).await;
    if way == Way::WhileAKeyIsHeld {
        let new = held.pop().unwrap();
        let former = held.pop().unwrap();
        assert!(
            former.len() + new.len() <= 1,
            "one key went to both sides: {former:?} and {new:?}"
        );
    }
    peers[GIVES].live = stays;
    let heard = phone_speaks(&peer, &mut peers).await;
    assert!(
        heard[TAKES] > 10,
        "the new agent hears the phone: {heard:?}"
    );
    if stays {
        assert!(
            heard[GIVES] > 10,
            "the former agent listens to the phone: {heard:?}"
        );
    }
    if let [_, _, listener, late] = heard[..] {
        assert_eq!(late, 0, "someone who came late hears the phone");
        // A handoff closes the audience around its own parties. That is the
        // rule for a caller on a device too, and a phone gets no other one.
        assert_eq!(listener, 0, "the listener is outside the new audience");
        assert!(
            !asks_for_the_phone(&f, &mut peers[3], cid, phone_participant).await,
            "a handoff between others lets someone who came late hear the phone"
        );
    }
    let hears_the_new_agent: &[usize] = if stays { &[GIVES] } else { &[] };
    let heard = person_speaks(&peer, &mut peers, TAKES, hears_the_new_agent, "new-agent").await;
    assert!(heard > 10, "the phone does not hear its new agent: {heard}");
    if stays {
        let heard = person_speaks(&peer, &mut peers, GIVES, &[], "former-agent").await;
        assert_eq!(heard, 0, "the phone still hears its former agent");
    }
    let hears: &[usize] = if stays { &[GIVES, TAKES] } else { &[TAKES] };
    let keys = keys::pressed(&peer, &mut peers, cid, hears).await;
    assert_eq!(keys[TAKES], "57", "the new agent gets the keys: {keys:?}");
    assert_eq!(keys[GIVES], if stays { "57" } else { "" }, "{keys:?}");
    assert!(keys[2..].iter().all(String::is_empty), "{keys:?}");
    assert!(keys::reaches_the_phone(&peer, &mut peers[TAKES], cid, "3").await);
    assert!(
        !keys::reaches_the_phone(&peer, &mut peers[GIVES], cid, "4").await,
        "a key of the former agent reaches the phone"
    );
    // The new agent's key goes where the new agent's sound goes: to the phone,
    // and to a former agent who stayed to listen. Nobody else gets it, and the
    // refused key of the former agent reaches nobody.
    let sent = keys::arrive(&mut peers, cid).await;
    let listens: &[&str] = if stays { &["3"] } else { &[] };
    assert_eq!(sent[GIVES], listens, "the new agent's key: {sent:?}");
    assert!(
        sent[TAKES..].iter().all(Vec::is_empty),
        "the new agent's key went outside its audience: {sent:?}"
    );
    // A device that was prepared for a handoff, or asked in private, can't change
    // what it listens to. That holds beside a caller on a device too. What the
    // handoff gave its new agent stays.
    assert!(
        !asks_for_the_phone(&f, &mut peers[TAKES], cid, phone_participant).await,
        "a prepared device changed what it listens to"
    );
    let heard = phone_speaks(&peer, &mut peers).await;
    assert!(
        heard[TAKES] > 10,
        "the new agent lost the phone by asking again: {heard:?}"
    );
    let heard = person_speaks(&peer, &mut peers, TAKES, hears_the_new_agent, "asked-again").await;
    assert!(heard > 10, "the phone lost its new agent: {heard}");
    if let Way::Device(case) = way {
        return device::exercise(f, peer, peers, &phone, cid, case, own).await;
    }
    if let Way::Later(later) = way {
        later::exercise(
            &f,
            &peer,
            &mut peers,
            others.pop().unwrap(),
            &phone,
            phone_participant,
            cid,
            later,
        )
        .await;
    }
    if way == Way::BesideOthers {
        // Nothing but a new permission brings a former listener back.
        let allowed = asks_for_the_phone(&f, &mut peers[2], cid, phone_participant).await;
        let heard = phone_speaks(&peer, &mut peers).await;
        assert_eq!(heard[2], 0, "a former listener is back, allowed: {allowed}");
        assert!(!allowed, "a former listener was allowed back");
    }
    assert_eq!(peer.unique(), 1, "the phone was called again");
    assert!(!peer.methods.lock().unwrap().contains(&Method::Bye));

    for peer in &mut peers {
        peer.client.close();
    }
    f.server.shutdown().await.unwrap();
    assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
}
