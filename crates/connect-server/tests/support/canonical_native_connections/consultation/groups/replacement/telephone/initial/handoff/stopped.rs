//! A handoff of a phone caller, when the caller hangs up or a permission is
//! taken away: while the next agent is prepared, between the journal entry and
//! the switch, and just after the switch. Nothing of it may end as `unknown`.
use super::*;
use operation_watch::{observe, Need};
use std::future::Future;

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
    /// Nobody goes: a second phone of the same invitation is picked up, before
    /// the switch is saved or after it.
    PhoneAnswers {
        saved: bool,
    },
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
    /// Saving what was asked for fails, and nothing else.
    pub(super) unsaved: bool,
}

/// A second phone rings at least until the switch is made.
pub(in super::super) fn another_phone_rings(signal: &str) -> bool {
    case(signal).is_some_and(|stop| matches!(stop.what, What::PhoneAnswers { .. }))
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
        "ends" | "endsunsaved" => What::Ends,
        "leaves" | "leavesunsaved" => What::Leaves,
        "answers" => What::PhoneAnswers { saved: false },
        "answerslater" => What::PhoneAnswers { saved: true },
        _ => return None,
    };
    Some(Stop {
        what,
        when,
        after_private_talk: from == "consulted",
        beside_others: from == "beside",
        unsaved: signal.ends_with("unsaved"),
    })
}

macro_rules! cases {
    ($($name:ident: $signal:expr,)*) => {$(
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
    production_others_keep_their_sound_while_the_former_agent_leaves_after_the_switch: "stopped-beside-switched-leaves",
    production_second_phone_answers_just_after_the_switch_of_a_handoff_and_stays: "stopped-direct-switched-answers",
    production_second_phone_answers_after_the_record_of_a_handoff: "stopped-direct-switched-answerslater",
}
// Only this feature can make a save fail.
#[cfg(feature = "fault-injection")]
cases! {
    production_call_stays_silent_when_saving_its_end_after_the_switch_fails: "stopped-direct-switched-endsunsaved",
    production_former_agent_stays_silent_when_saving_the_leave_after_the_switch_fails: "stopped-direct-switched-leavesunsaved",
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

/// The connection of one person or of the phone has ended. The Session holds a
/// person's live connection, which has no row; the phone's has one.
pub(super) fn connection_ended(f: &Fixture, connection: &str) -> bool {
    let store = &f.server.store;
    let held = store.held_origin_for_test("native-session", connection);
    held.is_err()
        && live_row(
            f,
            "SELECT NOT EXISTS(SELECT 1 FROM current_native_connections
          WHERE id=?1 AND state IN ('ready','active'))",
            [connection],
            |r| r.get(0),
        )
}

async fn removes(f: &Fixture, token: &str, cid: &str, participant: &str) {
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

/// What `happens` does, and a manager who takes somebody out.
async fn stops(f: &Fixture, phone: &PeerSip, peers: &[Peer], what: What, at: (&str, &str)) {
    let manager = &peers[GIVES].config.as_ref().unwrap().credential;
    match what {
        What::CallerRemoved => removes(f, manager, at.0, at.1).await,
        What::NewAgentRemoved => removes(f, manager, at.0, &peers[TAKES].participant).await,
        what => happens(f, phone, peers, what).await,
    }
}

pub(in super::super) async fn happens(f: &Fixture, phone: &PeerSip, peers: &[Peer], what: What) {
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
        What::NewAgentRemoved
        | What::CallerRemoved
        | What::Ends
        | What::Leaves
        | What::PhoneAnswers { .. } => {
            unreachable!("not a hang-up and not a credential")
        }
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
pub(in super::super) async fn forget_what_arrived(phone: &PeerSip, peers: &mut [Peer]) {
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

/// The listener talks for two seconds while somebody is removed or leaves. The
/// one who hears that talk may miss the frame that was on its way at that
/// moment, and no other.
async fn others_talk_across<T>(peers: &mut [Peer], change: impl Future<Output = T>) -> T {
    let change = async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        let asked = tokio::time::Instant::now();
        let done = change.await;
        (asked, tokio::time::Instant::now(), done)
    };
    let talk = probe_sequences(peers, LISTENER, &[LATE], "others-across", true);
    let (heard, (asked, answered, done)) = tokio::join!(talk, change);
    let arrived: std::collections::BTreeMap<_, _> = heard
        .iter()
        .filter(|frame| frame.receiver == LATE && frame.non_silent)
        // A talk of two seconds has about 100 frames. The partial frame at its
        // start or end carries no readable number.
        .filter(|frame| frame.number <= 101)
        .map(|frame| (frame.number, frame.arrived))
        .collect();
    let (first, last) = match (arrived.keys().next(), arrived.keys().next_back()) {
        (Some(first), Some(last)) => (*first, *last),
        _ => panic!("the other one heard nothing"),
    };
    let missed: Vec<_> = (first..last)
        .filter(|number| !arrived.contains_key(number))
        .collect();
    let since = |at: tokio::time::Instant| {
        at.saturating_duration_since(asked).as_secs_f64() * 1e3
            - asked.saturating_duration_since(at).as_secs_f64() * 1e3
    };
    println!(
        "others across the change: frames {first} to {last}, missed {missed:?}, answered after {:.1} ms",
        since(answered)
    );
    assert!(first < 20 && last > 80, "{first} to {last}");
    assert!(missed.len() <= 1, "the change cut others off: {missed:?}");
    if let [number] = missed[..] {
        // It would have come between its neighbours.
        let (before, after) = (arrived[&(number - 1)], arrived[&(number + 1)]);
        let due = before + (after - before) / 2;
        println!(
            "the missed frame was due {:.1} ms after the change",
            since(due)
        );
        let margin = Duration::from_millis(40);
        assert!(
            due + margin >= asked && due <= answered + margin,
            "a frame was lost that was not on its way at the change"
        );
    }
    done
}

/// The next agent is removed while two others talk.
async fn others_talk_across_the_removal(f: &Fixture, peers: &mut [Peer], cid: &str) {
    let manager = peers[GIVES].config.as_ref().unwrap().credential.clone();
    let gone = peers[TAKES].participant.clone();
    // Their device is not read any more: it is about to end.
    peers[TAKES].live = false;
    others_talk_across(peers, removes(f, &manager, cid, &gone)).await;
}

/// This person is out: they hear neither the phone nor anybody else, and
/// nobody hears them. Their device may be closed already, which is as good.
async fn is_silent(phone: &PeerSip, peers: &mut [Peer], who: usize) {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    peers[who].live = false;
    forget_what_arrived(phone, peers).await;
    let wait = Duration::from_millis(1);
    while tokio::time::timeout(wait, peers[who].client.receive_native_media_datagram())
        .await
        .is_ok_and(|packet| packet.is_ok())
    {}
    // They talk, and nobody else does.
    let (handle, ssrc) = (peers[who].handle, audio_probe_ssrc(who));
    for _ in 0..40 {
        let gone = &mut peers[who];
        gone.sequence += 1;
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: handle,
            seq: gone.sequence,
            rtp: RtpMediaPayload {
                payload: [[0x80; 8], [0x00; 8]].concat().repeat(10).into(),
                payload_type: 0,
                sequence_number: gone.sequence as u16,
                timestamp: gone.sequence * 160,
                ssrc,
            },
        })
        .unwrap();
        let _ = gone.client.send_native_media_datagram(&packet);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let heard = sip_audio(phone, 0, Duration::from_millis(200)).await;
    assert_eq!(heard, 0, "the phone hears somebody who is out");
    for (i, peer) in peers.iter_mut().enumerate() {
        if i == who || (peer.live && peer.handle != 0) {
            let heard = loud_frames(peer).await;
            assert_eq!(heard, 0, "{i} hears {who}, who is out");
        }
    }
    // The phone talks.
    phone.rtp(0).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let heard = loud_frames(&mut peers[who]).await;
    assert_eq!(heard, 0, "{who} is out and hears the phone");
}

/// What waits at this device and is not silence.
async fn loud_frames(peer: &mut Peer) -> usize {
    let mut loud = 0;
    let wait = Duration::from_millis(1);
    while let Ok(Ok(bytes)) =
        tokio::time::timeout(wait, peer.client.receive_native_media_datagram()).await
    {
        let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&bytes).unwrap();
        loud += usize::from(
            packet
                .rtp
                .payload
                .iter()
                .any(|b| !matches!(*b, 0xff | 0x7f)),
        );
    }
    loud
}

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
    (ends, beside_others, unsaved): (bool, bool, bool),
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
    #[cfg(feature = "fault-injection")]
    if unsaved {
        let service = &f.server.service;
        let armed = service.fail_session_change_for_test(&request.operation_id);
        armed.unwrap();
    }
    let asked = request.clone();
    let go = async move {
        tokio::spawn(async move {
            let answer = controller.session_command(asked).await;
            (controller, answer)
        })
    };
    let mut going = if beside_others {
        // Their device is not read any more: it is about to be silent.
        peers[GIVES].live = false;
        others_talk_across(&mut peers, go).await
    } else {
        let going = go.await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        going
    };
    peers[GIVES].live = false;
    peers[TAKES].live = !ends;
    forget_what_arrived(phone, &mut peers).await;
    if ends {
        let heard = sip_audio(phone, 0, Duration::from_millis(900)).await;
        assert_eq!(heard, 0, "the phone hears someone after the end");
        for who in [GIVES, TAKES] {
            is_silent(phone, &mut peers, who).await;
        }
    } else {
        is_silent(phone, &mut peers, GIVES).await;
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
    if unsaved {
        let refused = answer.expect_err("the save did not fail");
        println!("the save failed: {refused:?}");
        if ends {
            // Nobody gets sound back, and nobody is left on a silent line.
            until(|| phone.methods.lock().unwrap().contains(&Method::Bye)).await;
            return;
        }
        is_silent(phone, &mut peers, GIVES).await;
        let heard = phone_speaks(phone, &mut peers).await;
        assert!(heard[TAKES] > 10, "the new agent lost the phone: {heard:?}");
        // Asked once more, the leave is saved.
        let mut request = request;
        request.operation_id = "leaves-once-more".into();
        request.expected_revision = Some(expected + 1);
        controller.session_command(request).await.unwrap();
        is_silent(phone, &mut peers, GIVES).await;
        return;
    }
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
        is_silent(phone, &mut peers, GIVES).await;
        let heard = phone_speaks(phone, &mut peers).await;
        assert!(heard[TAKES] > 10, "the new agent lost the phone: {heard:?}");
    }
    assert_eq!(phone.unique(), 1, "the phone was called again");
    for peer in &mut peers {
        peer.client.close();
    }
}

/// Loud frames of the second phone at each person and at the first phone, and
/// what it hears of the new agent and of the first phone.
async fn second_phone_sound(
    first: &PeerSip,
    second: &PeerSip,
    peers: &mut [Peer],
) -> (Vec<usize>, usize, usize, usize) {
    let drain = |phone: &PeerSip| {
        let mut bytes = [0; 4096];
        while phone.media.try_recv_from(&mut bytes).is_ok() {}
    };
    forget_what_arrived(first, peers).await;
    let by_people = phone_speaks(second, peers).await;
    drain(second);
    let of_the_agent = person_speaks(second, peers, TAKES, &[GIVES], "to-the-second-phone").await;
    drain(first);
    let listens = sip_audio(first, 0, Duration::from_millis(1000));
    let (_, by_first) = tokio::join!(second.rtp(0), listens);
    drain(second);
    let listens = sip_audio(second, 0, Duration::from_millis(1000));
    let (_, of_first) = tokio::join!(first.rtp(0), listens);
    (by_people, by_first, of_the_agent, of_first)
}

async fn picks_up(phone: &PeerSip, tag: &str) {
    let (invite, from) = phone.ringing.lock().unwrap().clone().expect("it rings");
    let port = std::str::from_utf8(&invite.body).unwrap();
    let port = port.lines().find_map(|l| l.strip_prefix("m=audio "));
    let port = port.unwrap().split_whitespace().next().unwrap();
    *phone.media_target.lock().unwrap() = Some((from.ip(), port.parse().unwrap()).into());
    assert_eq!(phone.count(Method::Cancel), 0, "it stopped ringing");
    phone.answer(tag).await;
}

/// The second phone is picked up while the switch waits to be recorded, or
/// after the record (`saved`). It is never hung up, and both end up the same.
async fn a_second_phone_answers(
    f: &Fixture,
    first: &PeerSip,
    second: &PeerSip,
    peers: &mut [Peer],
    (key, operation): (&str, &str),
    (cid, first_connection): (&str, &str),
    (saved, release): (bool, impl FnOnce()),
) {
    let mut release = Some(release);
    if saved {
        release.take().unwrap()();
        let done = wait_state(f, key, operation, true).await;
        assert_eq!(done.state, OperationState::Completed, "{done:?}");
    }
    picks_up(second, "second-phone").await;
    // The answer meets the held record, and the call goes on meanwhile.
    let heard = phone_speaks(first, peers).await;
    assert!(heard[TAKES] > 10, "the new agent lost the phone: {heard:?}");
    let heard = person_speaks(first, peers, TAKES, &[GIVES], "while-it-is-answered").await;
    assert!(heard > 10, "the phone lost the new agent: {heard}");
    assert_eq!(second.count(Method::Bye), 0, "hung up before the record");
    if let Some(release) = release {
        release();
        let done = wait_state(f, key, operation, true).await;
        assert_eq!(done.state, OperationState::Completed, "{done:?}");
    }
    let admitted = || {
        live_row(
            f,
            "SELECT count(*) FROM current_native_connections WHERE state IN ('ready','active')
              AND id IN (SELECT o.connection_id FROM issued_initial_telephone_answers a
                         JOIN private_execution_operations o ON o.record_id=a.operation_record_id)",
            [],
            |r| r.get::<_, usize>(0),
        )
    };
    let give_up = tokio::time::Instant::now() + Duration::from_secs(8);
    while admitted() < 2 && tokio::time::Instant::now() < give_up {
        assert_eq!(second.count(Method::Bye), 0, "the second phone was hung up");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(admitted(), 2, "the second phone is not in the call");
    let participant: String = live_row(
        f,
        "SELECT participant_id FROM current_native_connections WHERE id<>?1
          AND id IN (SELECT o.connection_id FROM issued_initial_telephone_answers a
                     JOIN private_execution_operations o ON o.record_id=a.operation_record_id)",
        [first_connection],
        |r| r.get(0),
    );
    let before = second_phone_sound(first, second, peers).await;
    let asked = asks_for_the_phone(f, &mut peers[TAKES], cid, &participant).await;
    let after = second_phone_sound(first, second, peers).await;
    println!(
        "second phone, answered after the record: {saved}; people, the new agent, first phone \
         hear it, it hears the new agent, the first phone: {before:?}; the new agent may ask \
         for it: {asked}, then: {after:?}"
    );
    // The invitation that called it did not count on a new agent: native-handoff.md,
    // "Who hears whom". When it answers makes no difference to that.
    let silent = (vec![0; peers.len()], 0, 0, 0);
    assert_eq!((&before, &after), (&silent, &silent));
    assert!(!asked, "the new agent may ask to hear it");
    let heard = phone_speaks(first, peers).await;
    assert!(heard[TAKES] > 10, "the new agent lost the phone: {heard:?}");
    let heard = person_speaks(first, peers, TAKES, &[GIVES], "beside-the-second-phone").await;
    assert!(heard > 10, "the phone lost the new agent: {heard}");
    for phone in [first, second] {
        assert_eq!(phone.count(Method::Bye), 0, "a phone was hung up");
        assert_eq!(phone.unique(), 1, "a phone was called again");
    }
    for peer in peers {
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
    (stop, rings): (Stop, Option<PeerSip>),
) {
    let operation = command.operation_id.clone();
    let expected = command.expected_revision;
    let the_phone_ends = !matches!(
        stop.what,
        What::NewAgent | What::NewAgentRemoved | What::Leaves | What::PhoneAnswers { .. }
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
    assert!(!connection_ended(&f, &ends), "nobody has left yet");
    if stop.beside_others {
        // One of the two others listens to the other one.
        let speaker = peers[LISTENER].participant.clone();
        assert!(asks_for_the_phone(&f, &mut peers[LATE], &cid, &speaker).await);
        others_talk(&mut peers, "others-before").await;
    }
    let service = &f.server.service;

    let state = match stop.when {
        When::Prepared => {
            stops(&f, &phone, &peers, stop.what, (&cid, &caller)).await;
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
            stops(&f, &phone, &peers, stop.what, (&cid, &caller)).await;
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
            if let Some(second) = rings {
                let saved = stop.what == What::PhoneAnswers { saved: true };
                let call = (cid.as_str(), phone_connection);
                let release = (saved, || pause.release());
                a_second_phone_answers(
                    &f,
                    &phone,
                    &second,
                    &mut peers,
                    (key, &operation),
                    call,
                    release,
                )
                .await;
                f.server.shutdown().await.unwrap();
                return;
            }
            if let What::Ends | What::Leaves = stop.what {
                the_former_agent_goes(
                    &f,
                    &phone,
                    peers,
                    controller,
                    (key, &operation),
                    (&cid, expected),
                    || pause.release(),
                    (stop.what == What::Ends, stop.beside_others, stop.unsaved),
                )
                .await;
                f.server.shutdown().await.unwrap();
                return;
            }
            if stop.beside_others {
                others_talk_across_the_removal(&f, &mut peers, &cid).await;
            } else {
                stops(&f, &phone, &peers, stop.what, (&cid, &caller)).await;
            }
            // Sound stops before the switch is even in the journal. After a
            // removal only one frame may still be on its way.
            let removal = matches!(stop.what, What::NewAgentRemoved | What::CallerRemoved);
            tokio::time::sleep(Duration::from_millis(if removal { 20 } else { 200 })).await;
            peers[TAKES].live = the_phone_ends;
            if stop.what == What::NewAgentRemoved {
                is_silent(&phone, &mut peers, TAKES).await;
            }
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
