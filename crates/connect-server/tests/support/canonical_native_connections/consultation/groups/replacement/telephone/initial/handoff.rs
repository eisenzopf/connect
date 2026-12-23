//! A caller on a phone is handed from an agent, or from an AI, to a person.
//! Every claim is about audio at the phone or at a person's device.
use super::*;
use connect_protocol::transitions::{OutgoingDisposition, RoleScope};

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
}

/// The cases of the shared phone fixture, by the name of their signal.
pub(super) fn case(signal: Option<&str>) -> Option<(From, Way)> {
    Some(match signal? {
        "handoff-agent-direct" => (From::Agent, Way::Direct),
        "handoff-agent-later-guest" => (From::Agent, Way::ToALaterGuest),
        "handoff-agent-consulted" => (From::Agent, Way::AfterPrivateTalk),
        "handoff-ai-direct" => (From::Ai, Way::Direct),
        "handoff-ai-consulted" => (From::Ai, Way::AfterPrivateTalk),
        _ => return None,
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

pub(super) fn scope() -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["stream.subscribe", "stream.unsubscribe", "session.handoff"].map(str::to_owned));
    scope
}

const GIVES: usize = 0;
const TAKES: usize = 1;

/// Marked packets from the phone that arrive at each connected person.
async fn phone_speaks(peer: &PeerSip, peers: &mut [Peer]) -> Vec<usize> {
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
async fn person_speaks(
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

async fn accept(f: &Fixture, peer: &mut Peer, cid: &str) {
    let capabilities = json!({"audio":["g.711-mu"]});
    original_receiver::accept_later(f, peer, cid, capabilities).await;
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
    stream_control(
        &mut ai.client,
        cid,
        &ai.id,
        "ai-hears-the-phone",
        stream_revision(f, &ai.id),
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

pub(super) async fn exercise(
    f: Fixture,
    peer: PeerSip,
    mut agent: Peer,
    mut others: Vec<Peer>,
    phone_participant: &str,
    cid: &str,
    (from, way): (From, Way),
) {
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

    // Before the switch. The phone never hears the person who is prepared.
    let consultation = if way != Way::AfterPrivateTalk {
        prepare(&f, &mut peers[TAKES], cid).await;
        let heard = phone_speaks(&peer, &mut peers).await;
        assert!(
            heard[GIVES] > 10,
            "the call goes on beside the preparation: {heard:?}"
        );
        assert_eq!(heard[TAKES], 0, "the prepared person hears the phone");
        let heard = person_speaks(&peer, &mut peers, GIVES, &[], "gives-while-prepared").await;
        assert!(heard > 10, "the phone lost its agent: {heard}");
        let heard = person_speaks(&peer, &mut peers, TAKES, &[], "prepared-speaks").await;
        assert_eq!(heard, 0, "the phone hears the prepared person");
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
        Some(record)
    };

    let prepared = format!("offer-{}", peers[TAKES].id);
    let policy = peers[TAKES]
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
            &peers[GIVES].identity,
            scope(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut config = canonical_http_config(&f);
    config.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let command = TransitionCommand {
        operation_id: "hand-the-phone-caller-over".into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(peers[GIVES].id.clone()),
        expected_revision: revision(&f),
        intent: TransitionIntent::Handoff {
            source_participant: peers[GIVES].participant.clone(),
            target_participant: peers[TAKES].participant.clone(),
            retained_connid: phone.clone(),
            candidate_connid: Some(peers[TAKES].id.clone()),
            outgoing: OutgoingDisposition::Observe,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        payload_extensions: std::iter::once(("policy_ref".to_owned(), policy))
            .chain(consultation.map(|id| ("consultation_record_id".to_owned(), json!(id))))
            .collect(),
    };
    controller.transition(command.clone()).await.unwrap();
    let done = with_live_media(
        &mut peers,
        None,
        wait_state(&f, &key.id, &command.operation_id, true),
    )
    .await;
    let result = done.result.as_ref().unwrap();
    assert_eq!(result["retained_connection_ids"], json!([phone]));
    assert_eq!(
        result["admitted_connection_ids"],
        json!([peers[TAKES].id.clone()])
    );

    // After it. The former agent listens and is heard by nobody.
    let heard = phone_speaks(&peer, &mut peers).await;
    assert!(
        heard.iter().all(|n| *n > 10),
        "the phone after the handoff: {heard:?}"
    );
    let heard = person_speaks(&peer, &mut peers, TAKES, &[GIVES], "new-agent").await;
    assert!(heard > 10, "the phone does not hear its new agent: {heard}");
    let heard = person_speaks(&peer, &mut peers, GIVES, &[], "former-agent").await;
    assert_eq!(heard, 0, "the phone still hears its former agent");
    assert_eq!(peer.unique(), 1, "the phone was called again");
    assert!(!peer.methods.lock().unwrap().contains(&Method::Bye));

    for peer in &mut peers {
        peer.client.close();
    }
    f.server.shutdown().await.unwrap();
    assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
}
