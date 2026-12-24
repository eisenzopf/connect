//! What the new agent of a phone caller does with the call afterwards. Their
//! right to it rests on the last completed handoff alone.
use super::*;
use crate::canonical_native_connections::consultation::groups::operation_watch::{observe, Need};

#[derive(Clone, Copy, PartialEq)]
pub(in super::super) enum Later {
    PassesItOnAndListens,
    PassesItOnAndLeaves,
    AsksAColleague,
}

pub(super) fn case(signal: &str) -> Option<Later> {
    Some(match signal {
        "later-passes-on-and-listens" => Later::PassesItOnAndListens,
        "later-passes-on-and-leaves" => Later::PassesItOnAndLeaves,
        "later-asks-a-colleague" => Later::AsksAColleague,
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

const COLLEAGUE: usize = 2;

/// What each person hears of the phone, and which of them the phone hears.
/// `also` are the people who hear each speaker besides the phone.
async fn heard(phone: &PeerSip, peers: &mut [Peer], also: [&[usize]; 3]) -> (Vec<bool>, Vec<bool>) {
    // Sound from before is still in the sockets.
    stopped::forget_what_arrived(phone, peers).await;
    let by = phone_speaks(phone, peers).await;
    let mut of = Vec::new();
    for (who, also) in also.into_iter().enumerate() {
        of.push(peers[who].live && person_speaks(phone, peers, who, also, "later").await > 0);
    }
    (by.iter().map(|n| *n > 10).collect(), of)
}

pub(super) async fn exercise(
    f: &Fixture,
    phone: &PeerSip,
    peers: &mut Vec<Peer>,
    mut colleague: Peer,
    phone_connection: &str,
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
    }
}
