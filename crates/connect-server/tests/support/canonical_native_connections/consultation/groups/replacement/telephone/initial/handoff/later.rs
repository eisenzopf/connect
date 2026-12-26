//! What the new agent of a phone caller does with the call afterwards. Their
//! right to it rests on the last completed handoff alone.
use super::*;
use crate::canonical_native_connections::consultation::groups::operation_watch::{observe, Need};

#[derive(Clone, Copy, PartialEq)]
pub(in super::super) enum Later {
    PassesItOnAndListens,
    PassesItOnAndLeaves,
    AsksAColleague,
    RenewsTheLogin,
    ConnectsAgain,
    IsAddedAgain,
    ChangesDevice,
}

pub(super) fn case(signal: &str) -> Option<Later> {
    Some(match signal {
        "later-passes-on-and-listens" => Later::PassesItOnAndListens,
        "later-passes-on-and-leaves" => Later::PassesItOnAndLeaves,
        "later-asks-a-colleague" => Later::AsksAColleague,
        "later-renews-the-login" => Later::RenewsTheLogin,
        "later-connects-again" => Later::ConnectsAgain,
        "later-is-added-again" => Later::IsAddedAgain,
        "later-changes-device" => Later::ChangesDevice,
        _ => return None,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_passes_the_call_on_and_listens() {
    run("later-passes-on-and-listens").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_passes_the_call_on_and_leaves() {
    run("later-passes-on-and-leaves").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_keeps_the_call_when_a_private_talk_is_refused() {
    run("later-asks-a-colleague").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_keeps_the_call_with_a_new_login() {
    run("later-renews-the-login").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_is_refused_on_another_connection() {
    run("later-connects-again").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_is_removed_and_added_again() {
    run("later-is-added-again").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_is_refused_another_device() {
    run("later-changes-device").await;
}

const COLLEAGUE: usize = 2;

/// What each person hears of the phone, and which of them the phone hears.
/// `also` are the people who hear each speaker besides the phone.
async fn heard(phone: &PeerSip, peers: &mut [Peer], also: [&[usize]; 3]) -> (Vec<bool>, Vec<bool>) {
    // Sound from before is still in the sockets.
    stopped::forget_what_arrived(phone, peers).await;
    let by = phone_speaks(phone, peers).await;
    let mut of = Vec::new();
    for (who, also) in also.into_iter().enumerate() {
        let speaks = peers[who].live && peers[who].handle != 0;
        of.push(speaks && person_speaks(phone, peers, who, also, "later").await > 0);
    }
    (by.iter().map(|n| *n > 10).collect(), of)
}

pub(super) async fn exercise(
    f: &Fixture,
    phone: &PeerSip,
    peers: &mut Vec<Peer>,
    mut colleague: Peer,
    phone_connection: &str,
    phone_participant: &str,
    cid: &str,
    later: Later,
) {
    accept(f, &mut colleague, cid).await;
    peers.push(colleague);
    match later {
        Later::PassesItOnAndListens | Later::PassesItOnAndLeaves => {
            prepare(f, &mut peers[COLLEAGUE], cid).await;
            assert_eq!(
                heard(phone, peers, [&[], &[GIVES], &[]]).await,
                (vec![true, true, false], vec![false, true, false]),
                "the colleague is only prepared"
            );
            let leaves = later == Later::PassesItOnAndLeaves;
            let mut second = hand_over(
                f,
                peers,
                (TAKES, COLLEAGUE),
                cid,
                phone_connection,
                "pass-the-phone-caller-on",
                if leaves {
                    OutgoingDisposition::Leave
                } else {
                    OutgoingDisposition::Observe
                },
                None,
            )
            .await;
            let operation = second.command.operation_id.clone();
            second.controller.transition(second.command).await.unwrap();
            let done = wait_state(f, &second.key, &operation, true);
            with_live_media(peers, leaves.then_some(TAKES), done).await;
            peers[TAKES].live = !leaves;
            // The first agent was no party to this handoff, so its audience
            // leaves them out, as it does every other listener.
            let listens: &[usize] = if leaves { &[] } else { &[TAKES] };
            assert_eq!(
                heard(phone, peers, [&[], &[], listens]).await,
                (vec![false, !leaves, true], vec![false, false, true]),
                "the call belongs to the colleague"
            );
            let hears: &[usize] = if leaves {
                &[COLLEAGUE]
            } else {
                &[TAKES, COLLEAGUE]
            };
            let keys = keys::pressed(phone, peers, cid, hears).await;
            assert_eq!(keys, ["", if leaves { "" } else { "57" }, "57"]);
            assert!(!keys::reaches_the_phone(phone, &mut peers[TAKES], cid, "8").await);
        }
        // Asking a colleague in private is refused after any handoff here, also
        // for a caller on a device. What counts is that it costs nothing.
        Later::AsksAColleague => {
            let asker = &peers[TAKES];
            let (identity, participant, connection) = (
                asker.identity.clone(),
                asker.participant.clone(),
                asker.id.clone(),
            );
            let (_, key, _) = send_connection_request(
                f,
                peers,
                cid,
                "new-agent-asks",
                &identity,
                &participant,
                &connection,
                phone_connection,
                COLLEAGUE,
            )
            .await;
            let need = Need::State(OperationState::Failed);
            let wait = observe(f, &key.id, "new-agent-asks", need, Duration::from_secs(15));
            let refused = with_live_media(peers, None, wait).await;
            assert_eq!(refused.problem.unwrap()["code"], "forbidden");
            assert_eq!(
                heard(phone, peers, [&[], &[GIVES], &[]]).await,
                (vec![true, true, false], vec![false, true, false]),
                "the refusal changed who hears whom"
            );
            assert_eq!(
                keys::pressed(phone, peers, cid, &[GIVES, TAKES]).await,
                ["57", "57", ""]
            );
        }
        Later::RenewsTheLogin => {
            assert!(renews_the_login(f, &mut peers[TAKES]).await);
            assert_eq!(
                heard(phone, peers, [&[], &[GIVES], &[]]).await,
                (vec![true, true, false], vec![false, true, false]),
                "a new login disturbs the call"
            );
            assert_eq!(
                keys::pressed(phone, peers, cid, &[GIVES, TAKES]).await,
                ["57", "57", ""]
            );
        }
        Later::ConnectsAgain => {
            let config = peers[TAKES].config.clone().unwrap();
            peers[TAKES].client.close();
            peers[TAKES].live = false;
            let ended = until(|| stopped::connection_ended(f, &peers[TAKES].id));
            ended.await;
            peers[TAKES].client = CanonicalClient::open(config).await.unwrap();
            peers[TAKES].id = format!("{}-again", peers[TAKES].id);
            // Not yet: what the handoff gave belongs to its connections.
            hears_the_phone_anew(f, &mut peers[TAKES], cid, phone_participant, false).await;
            assert_eq!(
                heard(phone, peers, [&[], &[], &[]]).await,
                (vec![true, false, false], vec![false; 3]),
                "a refused subscription let sound through"
            );
        }
        Later::ChangesDevice => {
            device::is_refused_another_device(f, peers, TAKES, GIVES, cid).await;
            assert_eq!(
                heard(phone, peers, [&[], &[GIVES], &[]]).await,
                (vec![true, true, false], vec![false, true, false]),
                "a refused move disturbs the call"
            );
            assert_eq!(
                keys::pressed(phone, peers, cid, &[GIVES, TAKES]).await,
                ["57", "57", ""]
            );
        }
        Later::IsAddedAgain => {
            let identity = peers[TAKES].identity.clone();
            let participant = peers[TAKES].participant.clone();
            change(
                f,
                &mut peers[GIVES],
                cid,
                "remove-the-new-agent",
                "remove",
                json!({"participant_id":participant,"reason":"no longer on the team"}),
            )
            .await;
            until(|| stopped::connection_ended(f, &peers[TAKES].id)).await;
            peers[TAKES].live = false;
            assert_eq!(
                heard(phone, peers, [&[], &[], &[]]).await,
                (vec![true, false, false], vec![false; 3]),
                "the caller has no agent"
            );
            let added = change(
                f,
                &mut peers[GIVES],
                cid,
                "add-the-new-agent-again",
                "add",
                json!({"identity_id":identity,"kind":IdentityKind::Human,"role":"consultant"}),
            )
            .await;
            let config = peers[TAKES].config.clone().unwrap();
            let mut client = CanonicalClient::open(config.clone()).await.unwrap();
            let session = session_now(f);
            let capabilities = session.capabilities_offer.unwrap();
            let invitation = Request {
                operation_id: "invite-the-new-agent-again".into(),
                conversation_id: cid.into(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(revision(f)),
                action: Action::Invite {
                    participants: vec![added.clone()],
                    medium: "voice".into(),
                    intent: session.intent.unwrap(),
                    capabilities: capabilities.clone(),
                },
            };
            signed_invite(&mut peers[GIVES].client, &invitation).await;
            client.receive_session_invitation().await.unwrap();
            let again = &mut peers[TAKES];
            again.client = client;
            again.config = Some(config);
            again.participant = added;
            again.id = "phone-handoff-added-again".into();
            original_receiver::accept_later(f, again, cid, capabilities).await;
            hears_the_phone_anew(f, again, cid, phone_participant, false).await;
            assert_eq!(
                heard(phone, peers, [&[], &[], &[]]).await,
                (vec![true, false, false], vec![false; 3]),
                "someone who was removed got the caller back"
            );
        }
    }
}

/// Offer sound on a new connection and ask to hear the phone.
async fn hears_the_phone_anew(f: &Fixture, peer: &mut Peer, cid: &str, phone: &str, may: bool) {
    let credential = peer.config.as_ref().unwrap().credential.clone();
    let id = peer.id.clone();
    peer.handle = offer_public_audio(f, &mut peer.client, cid, &id, &credential).await;
    peer.live = true;
    assert_eq!(asks_for_the_phone(f, peer, cid, phone).await, may);
}

/// Change the members of the conversation. Returns who it was about.
async fn change(
    f: &Fixture,
    by: &mut Peer,
    cid: &str,
    operation: &str,
    what: &str,
    of: Value,
) -> String {
    let directory = f.server.store.runtime_session_directory(cid).unwrap();
    let change = payload(&format!("conversation.participant.{what}"), of);
    let done = by
        .client
        .participant_change(cid, operation, Some(directory.revision), change)
        .await
        .unwrap();
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = done
    else {
        panic!("no participant in the outcome")
    };
    participant.participant_id
}

/// The same person and device go on with a new credential, and the old one ends.
async fn renews_the_login(f: &Fixture, peer: &mut Peer) -> bool {
    let config = peer.config.as_mut().unwrap();
    let old = f.server.store.authenticate(&config.credential).unwrap();
    let next = f
        .server
        .store
        .issue(
            &old.identity_id,
            old.scope.clone(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    crate::canonical_native_connections::dtmf::bind_fixture_successor(
        f,
        config,
        &next.id,
        "the-new-agent-renews",
    );
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let refreshed = loop {
        let answer = peer.client.refresh_credential(next.token.clone()).await;
        let busy = answer
            .as_ref()
            .is_err_and(|error| format!("{error:?}").contains("authority-busy"));
        if !busy || tokio::time::Instant::now() > until {
            break answer;
        }
        println!("login renewal: busy");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    if let Err(error) = refreshed {
        assert!(format!("{error:?}").contains("forbidden"), "{error:?}");
        return false;
    }
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    f.server.store.revoke(&admin, &old.credential_id).unwrap();
    config.credential = next.token;
    true
}
