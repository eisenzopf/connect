//! A handoff of a phone caller, when the caller hangs up or a permission is
//! taken away: while the next agent is prepared, between the journal entry and
//! the switch, and just after the switch. Nothing of it may end as `unknown`.
use super::*;
use operation_watch::{observe, Need};

#[derive(Clone, Copy, PartialEq)]
pub(in super::super) enum What {
    HangsUp,
    /// The credential that lets the server use this phone number.
    EndpointCredential,
    /// The credential of the route the call went out on.
    RouteCredential,
    /// The credential of the person who takes the call.
    NewAgent,
    /// A manager takes the person who takes the call out of the conversation.
    NewAgentRemoved,
    /// The same for the caller.
    CallerRemoved,
    /// The former agent, who still listens, ends the call for everybody.
    Ends,
    /// The former agent leaves the call.
    Leaves,
}
#[derive(Clone, Copy, PartialEq)]
pub(in super::super) enum When {
    /// Before the handoff is asked for.
    Prepared,
    /// The switch is in the journal and has not been made.
    Submitted,
    /// The switch is made and not yet in the journal.
    Switched,
}
#[derive(Clone, Copy, PartialEq)]
pub(in super::super) struct Stop {
    pub(super) what: What,
    pub(super) when: When,
    pub(super) after_private_talk: bool,
    /// Two people are in the call who have no part in the handoff.
    pub(super) beside_others: bool,
}

/// `stopped-<direct|consulted|beside>-<when>-<what>`
pub(super) fn case(signal: &str) -> Option<Stop> {
    let mut words = signal.strip_prefix("stopped-")?.split('-');
    let from = words.next()?;
    let when = match words.next()? {
        "prepared" => When::Prepared,
        "submitted" => When::Submitted,
        "switched" => When::Switched,
        _ => return None,
    };
    let what = match words.next()? {
        "hangup" => What::HangsUp,
        "endpoint" => What::EndpointCredential,
        "route" => What::RouteCredential,
        "agent" => What::NewAgent,
        "agentremoved" => What::NewAgentRemoved,
        "callerremoved" => What::CallerRemoved,
        "ends" => What::Ends,
        "leaves" => What::Leaves,
        _ => return None,
    };
    Some(Stop {
        what,
        when,
        after_private_talk: from == "consulted",
        beside_others: from == "beside",
    })
}

macro_rules! cases {
    ($($name:ident: $signal:literal,)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            run($signal).await;
        }
    )*};
}
cases! {
    production_phone_caller_hangs_up_while_the_next_agent_is_prepared: "stopped-direct-prepared-hangup",
    production_phone_caller_hangs_up_during_the_private_talk_before_a_handoff: "stopped-consulted-prepared-hangup",
    production_phone_caller_hangs_up_before_the_switch_of_a_handoff: "stopped-direct-submitted-hangup",
    production_phone_caller_hangs_up_before_the_switch_after_a_private_talk: "stopped-consulted-submitted-hangup",
    production_phone_caller_hangs_up_just_after_the_switch_of_a_handoff: "stopped-direct-switched-hangup",
    production_phone_caller_hangs_up_just_after_the_switch_after_a_private_talk: "stopped-consulted-switched-hangup",
    production_phone_number_is_withdrawn_before_the_switch_of_a_handoff: "stopped-direct-submitted-endpoint",
    production_phone_route_is_withdrawn_before_the_switch_of_a_handoff: "stopped-direct-submitted-route",
    production_next_agent_is_withdrawn_before_the_switch_of_a_phone_handoff: "stopped-direct-submitted-agent",
    production_phone_number_is_withdrawn_just_after_the_switch_of_a_handoff: "stopped-direct-switched-endpoint",
    production_phone_route_is_withdrawn_just_after_the_switch_of_a_handoff: "stopped-direct-switched-route",
    production_next_agent_is_withdrawn_just_after_the_switch_of_a_phone_handoff: "stopped-direct-switched-agent",
    production_next_agent_is_removed_before_the_switch_of_a_phone_handoff: "stopped-direct-submitted-agentremoved",
    production_phone_caller_is_removed_before_the_switch_of_a_handoff: "stopped-direct-submitted-callerremoved",
    production_next_agent_is_removed_just_after_the_switch_of_a_phone_handoff: "stopped-direct-switched-agentremoved",
    production_phone_caller_is_removed_just_after_the_switch_of_a_handoff: "stopped-direct-switched-callerremoved",
    production_others_keep_their_sound_while_the_next_agent_is_removed_after_the_switch: "stopped-beside-switched-agentremoved",
    production_call_ends_just_after_the_switch_of_a_phone_handoff: "stopped-direct-switched-ends",
    production_former_agent_leaves_just_after_the_switch_of_a_phone_handoff: "stopped-direct-switched-leaves",
}

/// The phone ends its call. Returns when the server has answered.
async fn hang_up(phone: &PeerSip) {
    let dialog = phone.dialog.lock().unwrap().clone().unwrap();
    let sequence = phone
        .info_sequence
        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    let request = format!(
        "BYE sip:connect@{} SIP/2.0\r\nVia: SIP/2.0/UDP {};branch=z9hG4bK-hang-up-{sequence};rport\r\n\
         From: {}\r\nTo: {}\r\nCall-ID: {}\r\nCSeq: {sequence} BYE\r\nMax-Forwards: 70\r\nContent-Length: 0\r\n\r\n",
        dialog.remote, phone.address, dialog.to, dialog.from, dialog.call_id,
    );
    let mut answers = phone.info_responses.clone();
    phone
        .socket
        .send_to(request.as_bytes(), dialog.remote)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        answers.wait_for(|all| all.iter().any(|(answered, _)| *answered == sequence)),
    )
    .await
    .expect("the server answers the BYE")
    .unwrap();
}

/// The connection of one person or of the phone, as the server records it.
pub(super) fn connection_ended(f: &Fixture, connection: &str) -> bool {
    live_row(
        f,
        "SELECT NOT EXISTS(SELECT 1 FROM current_native_connections
          WHERE id=?1 AND state IN ('ready','active'))",
        [connection],
        |r| r.get(0),
    )
}

async fn removes(f: &Fixture, manager: &Peer, cid: &str, participant: &str) {
    let token = &manager.config.as_ref().unwrap().credential;
    let manager = f.server.store.authenticate(token).unwrap().credential_id;
    let store = &f.server.store;
    let request = connect_protocol::membership::MembershipRequest {
        operation_id: "removed-after-the-switch".into(),
        conversation_id: cid.into(),
        expected_revision: store.membership_snapshot(&manager, cid).unwrap().revision,
        change: connect_protocol::membership::MembershipAction::Remove {
            participant_id: participant.into(),
            reason: None,
        },
    };
    let service = &f.server.service;
    service.execute_membership(manager, request).await.unwrap();
}

async fn happens(f: &Fixture, phone: &PeerSip, peers: &[Peer], what: What, at: (&str, &str)) {
    let policy = |field: &str| -> String {
        live_row(
            f,
            "SELECT json_extract(policy_json,?1) FROM issued_initial_telephone_operations",
            [format!("$.{field}")],
            |r| r.get(0),
        )
    };
    let credential = match what {
        What::HangsUp => return hang_up(phone).await,
        What::CallerRemoved => return removes(f, &peers[GIVES], at.0, at.1).await,
        What::NewAgentRemoved => {
            return removes(f, &peers[GIVES], at.0, &peers[TAKES].participant).await
        }
        What::Ends | What::Leaves => unreachable!("sent by the former agent"),
        What::EndpointCredential => policy("endpoint_credential_id"),
        What::RouteCredential => policy("route_credential_id"),
        What::NewAgent => {
            let token = &peers[TAKES].config.as_ref().unwrap().credential;
            f.server.store.authenticate(token).unwrap().credential_id
        }
    };
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap();
    tokio::task::spawn_blocking(move || store.revoke(&admin, &credential))
        .await
        .unwrap()
        .unwrap();
}

/// Everything that arrived until now is read and forgotten, so that a later
/// count holds only what arrived after the stop had its 200 ms.
pub(super) async fn forget_what_arrived(phone: &PeerSip, peers: &mut [Peer]) {
    let mut bytes = [0; 4096];
    while phone.media.try_recv_from(&mut bytes).is_ok() {}
    for peer in peers.iter_mut().filter(|p| p.live && p.handle != 0) {
        let wait = Duration::from_millis(1);
        while tokio::time::timeout(wait, peer.client.receive_native_media_datagram())
            .await
            .is_ok_and(|packet| packet.is_ok())
        {}
    }
}

/// Marked sound of the phone at each person, and of each person at the phone
/// and at the other person.
struct Heard {
    phone_by: Vec<usize>,
    by_phone: [usize; 2],
}
async fn who_hears_whom(phone: &PeerSip, peers: &mut [Peer], private: bool) -> Heard {
    forget_what_arrived(phone, peers).await;
    let phone_by = phone_speaks(phone, peers).await;
    let mut by_phone = [0; 2];
    for (who, other) in [(GIVES, TAKES), (TAKES, GIVES)] {
        if !peers[who].live {
            continue;
        }
        let expected: &[usize] = if private { &[other] } else { &[] };
        by_phone[who] = person_speaks(phone, peers, who, expected, "after-the-stop").await;
    }
    Heard { phone_by, by_phone }
}

/// The places of the two others, where they are in the call.
const LISTENER: usize = 2;
const LATE: usize = 3;

/// The listener speaks, and only the one who asked for that hears it.
async fn others_talk(peers: &mut [Peer], name: &str) {
    probe(peers, LISTENER, &[LATE], name).await;
}

/// The former agent, who still listens, ends the call or leaves it while the
/// switch waits to be recorded. The sound that stops, stops at once. The record
/// of it comes after the handoff's, which is completed all the same.
async fn the_former_agent_goes(
    f: &Fixture,
    // It answers the server's BYE until the server has stopped.
    phone: &PeerSip,
    mut peers: Vec<Peer>,
    mut controller: CanonicalHttpClient,
    (key, operation): (&str, &str),
    (cid, expected): (&str, u64),
    release: impl FnOnce(),
    ends: bool,
) {
    let action = if ends {
        Action::End {
            reason_code: 200,
            reason: "the-former-agent-ends-it".into(),
        }
    } else {
        Action::Leave {
            participant_id: peers[GIVES].participant.clone(),
        }
    };
    let request = Request {
        operation_id: "right-after-the-switch".into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: Some(expected),
        action,
    };
    let asked = request.clone();
    let mut going = tokio::spawn(async move {
        let answer = controller.session_command(asked).await;
        (controller, answer)
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    peers[GIVES].live = false;
    peers[TAKES].live = !ends;
    forget_what_arrived(phone, &mut peers).await;
    if ends {
        let heard = sip_audio(phone, 0, Duration::from_millis(900)).await;
        assert_eq!(heard, 0, "the phone hears someone after the end");
    } else {
        let heard = phone_speaks(phone, &mut peers).await;
        assert!(heard[TAKES] > 10, "the new agent lost the phone: {heard:?}");
        let heard = person_speaks(phone, &mut peers, TAKES, &[], "while-one-leaves").await;
        assert!(heard > 10, "the phone lost the new agent: {heard}");
    }
    let early = tokio::time::timeout(Duration::from_millis(1), &mut going).await;
    assert!(early.is_err(), "recorded before the switch it follows");
    release();
    let done = wait_state(f, key, operation, true).await;
    assert_eq!(done.state, OperationState::Completed, "{done:?}");
    let (mut controller, answer) = going.await.unwrap();
    let connect_protocol::Outcome::SessionControl(control) = answer.unwrap() else {
        panic!("not a change of the Session")
    };
    assert_eq!(control.session.topology_revision, expected + 2);
    assert_eq!(control.session.state == "ended", ends);
    // Asked again in the same words, it is the same answer.
    let again = controller.session_command(request).await.unwrap();
    let connect_protocol::Outcome::SessionControl(again) = again else {
        panic!("not a change of the Session")
    };
    assert_eq!(again.session.topology_revision, expected + 2);
    if ends {
        until(|| phone.methods.lock().unwrap().contains(&Method::Bye)).await;
    } else {
        let heard = phone_speaks(phone, &mut peers).await;
        assert!(heard[TAKES] > 10, "the new agent lost the phone: {heard:?}");
    }
    assert_eq!(phone.unique(), 1, "the phone was called again");
    for peer in &mut peers {
        peer.client.close();
    }
}

pub(super) async fn exercise(
    f: Fixture,
    phone: PeerSip,
    mut peers: Vec<Peer>,
    mut controller: CanonicalHttpClient,
    key: &str,
    command: TransitionCommand,
    (caller, phone_connection): (&str, &str),
    stop: Stop,
) {
    let operation = command.operation_id.clone();
    let expected = command.expected_revision;
    let the_phone_ends = !matches!(
        stop.what,
        What::NewAgent | What::NewAgentRemoved | What::Leaves
    );
    let cid = command.conversation_id.clone();
    let caller = caller.to_owned();
    let leaves = match stop.what {
        What::NewAgent | What::NewAgentRemoved => Some(TAKES),
        What::Leaves => Some(GIVES),
        _ => None,
    };
    let ends = match leaves {
        Some(who) => peers[who].id.clone(),
        None => phone_connection.to_owned(),
    };
    if stop.beside_others {
        // One of the two others listens to the other one.
        let speaker = peers[LISTENER].participant.clone();
        assert!(asks_for_the_phone(&f, &mut peers[LATE], &cid, &speaker).await);
        others_talk(&mut peers, "others-before").await;
    }
    let service = &f.server.service;

    let state = match stop.when {
        When::Prepared => {
            happens(&f, &phone, &peers, stop.what, (&cid, &caller)).await;
            with_live_media(&mut peers, leaves, until(|| connection_ended(&f, &ends))).await;
            match controller.transition(command).await {
                // The caller was gone when it was asked for: nothing is recorded.
                Err(_) => None,
                Ok(_) => {
                    let need = Need::State(OperationState::Failed);
                    let wait = observe(&f, key, &operation, need, Duration::from_secs(15));
                    Some(with_live_media(&mut peers, leaves, wait).await)
                }
            }
        }
        When::Submitted => {
            // Each try meets a really held Session model until this is zero.
            let busy = service.busy_handoff_cuts_for_test().unwrap();
            busy.store(usize::MAX, std::sync::atomic::Ordering::Release);
            controller.transition(command).await.unwrap();
            let submitted = async {
                loop {
                    let now = status(&f, key, &operation).await;
                    if now
                        .effects
                        .first()
                        .is_some_and(|e| e.state == EffectState::Submitting)
                    {
                        break;
                    }
                    assert!(
                        matches!(
                            now.state,
                            OperationState::Accepted | OperationState::Preparing
                        ),
                        "{now:?}"
                    );
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            with_live_media(&mut peers, leaves, submitted).await;
            happens(&f, &phone, &peers, stop.what, (&cid, &caller)).await;
            let need = Need::State(OperationState::Failed);
            let wait = observe(&f, key, &operation, need, Duration::from_secs(15));
            let failed = with_live_media(&mut peers, leaves, wait).await;
            busy.store(0, std::sync::atomic::Ordering::Release);
            Some(failed)
        }
        When::Switched => {
            let pause = service
                .pause_canonical_handoff_recording_for_test(&operation)
                .unwrap();
            controller.transition(command).await.unwrap();
            let switched = tokio::time::timeout(Duration::from_secs(8), pause.entered());
            with_live_media(&mut peers, None, switched).await.unwrap();
            if let What::Ends | What::Leaves = stop.what {
                the_former_agent_goes(
                    &f,
                    &phone,
                    peers,
                    controller,
                    (key, &operation),
                    (&cid, expected),
                    || pause.release(),
                    stop.what == What::Ends,
                )
                .await;
                f.server.shutdown().await.unwrap();
                return;
            }
            happens(&f, &phone, &peers, stop.what, (&cid, &caller)).await;
            // Sound stops before the switch is even in the journal.
            tokio::time::sleep(Duration::from_millis(200)).await;
            peers[TAKES].live = the_phone_ends;
            forget_what_arrived(&phone, &mut peers).await;
            if stop.beside_others {
                others_talk(&mut peers, "others-while-a-roster-waits").await;
            }
            let heard = phone_speaks(&phone, &mut peers).await;
            assert_eq!(heard[TAKES], 0, "the new agent still hears the phone");
            if the_phone_ends {
                assert_eq!(heard[GIVES], 0, "the former agent still hears the phone");
                let heard =
                    person_speaks(&phone, &mut peers, TAKES, &[GIVES], "held-new-agent").await;
                assert_eq!(heard, 0, "the phone still hears the new agent");
            } else {
                assert!(
                    heard[GIVES] > 10,
                    "the former agent lost the phone: {heard:?}"
                );
            }
            pause.release();
            // The switch was made, so it finishes, whoever ended since.
            let wait = wait_state(&f, key, &operation, true);
            Some(with_live_media(&mut peers, leaves, wait).await)
        }
    };
    with_live_media(&mut peers, leaves, until(|| connection_ended(&f, &ends))).await;
    peers[TAKES].live = the_phone_ends;

    if stop.when == When::Switched {
        // The record names the person who is gone. It gives them nothing.
        if stop.beside_others {
            others_talk(&mut peers, "others-after-the-record").await;
        }
        let heard = phone_speaks(&phone, &mut peers).await;
        assert_eq!(heard[TAKES], 0, "the record gave the new agent the phone");
        let done = state.unwrap();
        assert_eq!(done.effects.len(), 1);
        assert_eq!(done.effects[0].state, EffectState::Confirmed);
        assert_eq!(done.state, OperationState::Completed, "{done:?}");
    } else {
        // Nobody's audio changed, except that the one who left is gone. After a
        // private talk the two go on talking; with nobody left to consult, the
        // server gives the caller back to the agent.
        if let Some(failed) = state {
            assert!(failed.result.is_none(), "{failed:?}");
        }
        let private = stop.after_private_talk && the_phone_ends;
        let heard = who_hears_whom(&phone, &mut peers, private).await;
        assert_eq!(heard.phone_by[TAKES], 0, "the next agent hears the phone");
        assert_eq!(heard.by_phone[TAKES], 0, "the phone hears the next agent");
        if the_phone_ends {
            assert_eq!(heard.phone_by[GIVES], 0, "a phone that ended is heard");
            assert_eq!(heard.by_phone[GIVES], 0, "a phone that ended hears");
        } else {
            assert!(heard.phone_by[GIVES] > 10, "the agent lost the phone");
            assert!(heard.by_phone[GIVES] > 10, "the phone lost its agent");
        }
    }
    assert_eq!(phone.unique(), 1, "the phone was called again");
    for peer in &mut peers {
        peer.client.close();
    }
    // It says so if a switch that it recorded was never completed.
    f.server.shutdown().await.unwrap();
}
