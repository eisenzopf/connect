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
    LosesTheRenewedLogin,
    RenewsWithFewerRights,
    ConnectsAgain,
}

pub(super) fn case(signal: &str) -> Option<Later> {
    Some(match signal {
        "later-passes-on-and-listens" => Later::PassesItOnAndListens,
        "later-passes-on-and-leaves" => Later::PassesItOnAndLeaves,
        "later-asks-a-colleague" => Later::AsksAColleague,
        "later-renews-the-login" => Later::RenewsTheLogin,
        "later-loses-the-renewed-login" => Later::LosesTheRenewedLogin,
        "later-renews-with-fewer-rights" => Later::RenewsWithFewerRights,
        "later-connects-again" => Later::ConnectsAgain,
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
async fn production_new_agent_of_a_phone_caller_keeps_the_call_when_they_renew_the_login() {
    run("later-renews-the-login").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_loses_the_call_when_the_renewed_login_is_revoked() {
    run("later-loses-the-renewed-login").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_keeps_the_old_login_when_the_new_one_may_not_take_calls(
) {
    run("later-renews-with-fewer-rights").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_is_refused_on_another_connection() {
    run("later-connects-again").await;
}

const COLLEAGUE: usize = 2;

/// Whether the Session still holds this connection. A live one has no row in
/// the database, so a table can't tell.
fn is_live(f: &Fixture, connection: &str) -> bool {
    let store = &f.server.store;
    store
        .held_origin_for_test("native-session", connection)
        .is_ok()
}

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
    // The first agent listens to the new one, so they were told of the key that
    // the new one has just sent to the phone. Only keys from here on count.
    keys::arrive(peers, cid).await;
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
        Later::RenewsTheLogin | Later::LosesTheRenewedLogin => {
            // The old login is revoked as soon as the new one is taken, so
            // everything below rests on the new one.
            let agent = &mut peers[TAKES];
            let config = agent.config.as_mut().unwrap();
            renews_the_sign_in(f, &mut agent.client, config)
                .await
                .expect("the new agent renews the login");
            assert_eq!(
                heard(phone, peers, [&[], &[GIVES], &[]]).await,
                (vec![true, true, false], vec![false, true, false]),
                "the renewed login changed who hears whom"
            );
            assert_eq!(
                keys::pressed(phone, peers, cid, &[GIVES, TAKES]).await,
                ["57", "57", ""]
            );
            if later == Later::LosesTheRenewedLogin {
                let agent = peers[TAKES].id.clone();
                assert!(is_live(f, &agent));
                stopped::happens(f, phone, peers, stopped::What::NewAgent).await;
                let ended = until(|| !is_live(f, &agent));
                with_live_media(peers, Some(TAKES), ended).await;
                hears_nothing(phone, &mut peers[TAKES]).await;
                the_phone_does_not_hear(phone, 0, &mut peers[TAKES]).await;
                peers[TAKES].live = false;
            }
        }
        // The call rests on the right to take it over, so a login without that
        // right can't carry it on. The old login still can.
        Later::RenewsWithFewerRights => {
            let agent = &mut peers[TAKES];
            let config = agent.config.as_ref().unwrap();
            let old = f.server.store.authenticate(&config.credential).unwrap();
            let mut fewer = old.scope.clone();
            fewer.operations.retain(|right| right != "session.handoff");
            assert_eq!(fewer.operations.len() + 1, old.scope.operations.len());
            let until = chrono::Utc::now().timestamp() + 600;
            let store = &f.server.store;
            let next = store.issue(&old.identity_id, fewer, until).unwrap();
            crate::canonical_native_connections::dtmf::bind_fixture_successor(
                f,
                config,
                &next.id,
                "renews-with-fewer-rights",
            );
            let refused = agent.client.refresh_credential(next.token).await;
            let refused = format!("{:?}", refused.unwrap_err());
            assert!(refused.contains("forbidden"), "{refused}");
            assert!(is_live(f, &peers[TAKES].id));
            assert_eq!(
                heard(phone, peers, [&[], &[GIVES], &[]]).await,
                (vec![true, true, false], vec![false, true, false]),
                "a refused login disturbs the call"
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
            let ended = until(|| !is_live(f, &peers[TAKES].id));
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

/// The phone speaks on, and nothing of it reaches a device that lost the call.
async fn hears_nothing(phone: &PeerSip, peer: &mut Peer) {
    let old = Duration::from_millis(200);
    let line = &mut peer.client;
    while tokio::time::timeout(old, line.receive_native_media_datagram())
        .await
        .is_ok_and(|packet| packet.is_ok())
    {}
    let listen = tokio::time::timeout(
        Duration::from_millis(900),
        line.receive_native_media_datagram(),
    );
    let (_, packet) = tokio::join!(phone.rtp(0), listen);
    assert!(
        !packet.is_ok_and(|packet| packet.is_ok()),
        "the phone is heard with a revoked login"
    );
}
