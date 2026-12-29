//! Somebody changes their own voice while a new device is prepared.
//!
//! The other person's change ends the move at once as a conflict: the old
//! device keeps the call, the voice that is off reaches nobody, and the same
//! move asked for again completes. The mover's own change does not end it.
use super::*;

struct Prepared {
    host: Host,
    call: Call,
    reader: CanonicalClientConfig,
    new: CanonicalClientConfig,
    endpoint: String,
    target: Option<Target>,
    controller: Controller,
    command: TransitionCommand,
}

/// A two-person call and a new device that has decoded its preparation.
/// With `off_before` the other person's voice is off before the move.
async fn prepared(off_before: bool) -> Prepared {
    let host = start().await;
    let mut call = establish_call(&host).await;
    assert!(hears(&mut call.remote, &mut call.old).await, "before");
    if off_before {
        voice(&mut call.remote, call.cid.clone(), "remote-voice", "mute").await;
    }
    prepared_in(host, call).await
}

/// A new device of the owner that has decoded its preparation for `call`.
async fn prepared_in(host: Host, call: Call) -> Prepared {
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (new, endpoint) = host.device(&host.owner.identity_id, "replace-new", LISTENS);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("voice-changes", &call.cid, revision, &endpoint);
    prepare(&mut controller, &mut target, &command).await;
    Prepared {
        host,
        call,
        reader,
        new,
        endpoint,
        target: Some(target),
        controller,
        command,
    }
}

/// The same with a third person in the call. The owner's old device hears
/// the other person and the third; the third hears the other person.
async fn prepared_with_a_third_person() -> (Prepared, Party) {
    let host = start().await;
    let identity = host
        .server()
        .store
        .create_identity("behaviour-third")
        .unwrap()
        .id;
    let mut call = negotiate_call_with(&host, &[&identity]).await;
    let (config, _) = host.device(&identity, "third", LISTENS);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let cid = call.cid.clone();
    let handle = join_audio(&mut client, &cid, "third-offer", THIRD, "third-voice").await;
    wait_completed(&host, &config.credential, &cid, "third-offer").await;
    let hears_remote = "third-hears-remote";
    subscribe(&mut client, &cid, THIRD, hears_remote, 1, "remote-voice").await;
    let hears_third = "old-hears-third";
    subscribe(
        &mut call.old.client,
        &cid,
        OLD,
        hears_third,
        2,
        "third-voice",
    )
    .await;
    let mut third = Party::new(client, THIRD, handle, 0x7468_6901);
    activate_call_with(&mut call, Some(&mut third)).await;
    assert!(hears(&mut third, &mut call.old).await, "third→old");
    talking(&mut call.remote, &mut call.old, "before the move").await;
    (prepared_in(host, call).await, third)
}

/// The move ended without the new device, and its result says that the call
/// changed under it. Nothing of a completed move is in the result.
fn ended_as_a_conflict(done: &OperationUpdated) {
    let code = done.problem.as_ref().and_then(|p| p["code"].as_str());
    assert_eq!(
        (state_of(done).as_str(), code),
        ("failed", Some("conflict")),
        "{done:?}"
    );
    assert!(done.result.is_none(), "{done:?}");
}

/// Asking for the ended move again under its own name starts nothing and
/// answers with the stored result. Under a new name the same new device
/// takes the call.
async fn asked_again(p: &mut Prepared, first: Party) -> Party {
    let _ = first.client.shutdown().await;
    let _ = p.controller.http.transition(p.command.clone()).await;
    let stored = wait_terminal(&mut p.controller, &p.command).await;
    ended_as_a_conflict(&stored);
    assert_eq!(
        connection_state(&p.reader, &p.call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    let revision = topology_revision(&p.reader, &p.call.cid).await;
    let command = replace_command("voice-changes-again", &p.call.cid, revision, &p.endpoint);
    let mut target = Target::open(&p.new).await;
    prepare(&mut p.controller, &mut target, &command).await;
    let (done, _) =
        switch_while_talking(&mut p.call, &mut target, &mut p.controller, &command).await;
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    let mut second = target.party();
    talking(&mut p.call.remote, &mut second, "after the second move").await;
    second
}

/// The other person switches their own voice off while the new device is
/// prepared, and goes on sending. The move ends as a conflict, the voice
/// reaches neither device until it is on again, and the move asked for
/// again completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voice_switched_off_while_the_new_device_prepares_never_reaches_it() {
    let mut p = prepared(false).await;
    voice(
        &mut p.call.remote,
        p.call.cid.clone(),
        "remote-voice",
        "mute",
    )
    .await;
    let (done, old) = switch_while_talking(
        &mut p.call,
        p.target.as_mut().unwrap(),
        &mut p.controller,
        &p.command,
    )
    .await;
    ended_as_a_conflict(&done);
    let first = voice_stays_off_until_switched_on(
        &mut p.call,
        p.target.take().unwrap().party(),
        old,
        "failed",
    )
    .await;
    let second = asked_again(&mut p, first).await;
    let clients = vec![second.client, p.call.old.client, p.call.remote.client];
    close(p.host, clients).await;
}

/// The other person had their voice off and switches it on while the new
/// device is prepared. The move ends as a conflict, the old device hears
/// the voice without a gap and the new device does not; the move asked for
/// again completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voice_switched_on_while_the_new_device_prepares_ends_the_move_as_a_conflict() {
    let mut p = prepared(true).await;
    voice(
        &mut p.call.remote,
        p.call.cid.clone(),
        "remote-voice",
        "unmute",
    )
    .await;
    let (done, old) = switch_while_talking(
        &mut p.call,
        p.target.as_mut().unwrap(),
        &mut p.controller,
        &p.command,
    )
    .await;
    ended_as_a_conflict(&done);
    let mut first = p.target.take().unwrap().party();
    let at_new = received_so_far(&mut first.client).await;
    assert!(at_new.sound.is_empty(), "the new device received the voice");
    let (_, old_after) = while_talking(&mut p.call.remote, &mut p.call.old, async {
        tokio::time::sleep(Duration::from_millis(800)).await;
    })
    .await;
    eprintln!(
        "CONTRACT-OBSERVATION old device: heard {} then {}, longest gap {:?}",
        old.heard, old_after.heard, old_after.max_gap
    );
    assert!(
        old_after.heard >= 30,
        "old device heard {}",
        old_after.heard
    );
    assert!(
        old_after.max_gap <= Duration::from_millis(200),
        "the old device's sound stopped for {:?}",
        old_after.max_gap
    );
    silent(&mut p.call.remote, &mut first, "the new device hears").await;
    let second = asked_again(&mut p, first).await;
    let clients = vec![second.client, p.call.old.client, p.call.remote.client];
    close(p.host, clients).await;
}

/// The new device says nothing more after it was prepared. The other
/// person's voice change alone ends the move, at once and as a conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voice_change_ends_the_move_without_a_word_from_the_new_device() {
    for action in ["mute", "unmute"] {
        let mut p = prepared(action == "unmute").await;
        voice(
            &mut p.call.remote,
            p.call.cid.clone(),
            "remote-voice",
            action,
        )
        .await;
        let changed = Instant::now();
        let done = wait_terminal(&mut p.controller, &p.command).await;
        eprintln!(
            "CONTRACT-OBSERVATION {action}: the move ended {} {:?} after {:?}",
            state_of(&done),
            done.problem,
            changed.elapsed()
        );
        ended_as_a_conflict(&done);
        assert!(
            changed.elapsed() < Duration::from_secs(2),
            "{action}: the move ended only after {:?}",
            changed.elapsed()
        );
        assert_eq!(
            connection_state(&p.reader, &p.call.cid, OLD).await,
            Some(("ready".into(), 1))
        );
        let mut never = p.target.take().unwrap().party();
        if action == "mute" {
            voice(
                &mut p.call.remote,
                p.call.cid.clone(),
                "remote-voice",
                "unmute",
            )
            .await;
        }
        talking(&mut p.call.remote, &mut p.call.old, action).await;
        silent(&mut p.call.remote, &mut never, action).await;
        let clients = vec![never.client, p.call.old.client, p.call.remote.client];
        close(p.host, clients).await;
    }
}

/// The person who moves switches their own voice off on the old device while
/// the new one is prepared. The move completes, the voice stays off on the
/// new device, and that device hears the other person.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_movers_voice_switched_off_while_the_new_device_prepares_stays_off() {
    let mut p = prepared(false).await;
    voice(&mut p.call.old, p.call.cid.clone(), "old-voice", "mute").await;
    let (done, _) = switch_while_talking(
        &mut p.call,
        p.target.as_mut().unwrap(),
        &mut p.controller,
        &p.command,
    )
    .await;
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    let mut new = p.target.take().unwrap().party();
    silent(
        &mut new,
        &mut p.call.remote,
        "a voice switched off is heard",
    )
    .await;
    silent(
        &mut p.call.old,
        &mut p.call.remote,
        "the old device is heard",
    )
    .await;
    drain(&mut new).await;
    assert!(hears(&mut p.call.remote, &mut new).await, "remote→new");
    let clients = vec![new.client, p.call.old.client, p.call.remote.client];
    close(p.host, clients).await;
}

/// A third person is talking to the old device while the other person
/// switches their voice off and the move ends as a conflict. The old device
/// hears the third person all the way through, without a gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_third_persons_sound_is_unbroken_at_the_old_device_across_the_change() {
    let (mut p, mut third) = prepared_with_a_third_person().await;
    drain(&mut p.call.old).await;
    let cid = p.call.cid.clone();
    let tail = Duration::from_secs(1);
    let (done, old) = while_talking_with_tail(&mut third, &mut p.call.old, tail, async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        voice(&mut p.call.remote, cid, "remote-voice", "mute").await;
        wait_terminal(&mut p.controller, &p.command).await
    })
    .await;
    eprintln!(
        "CONTRACT-OBSERVATION third→old across the change: heard {}, longest gap {:?}",
        old.heard, old.max_gap
    );
    ended_as_a_conflict(&done);
    assert!(old.heard >= 50, "the old device heard {}", old.heard);
    assert!(
        old.max_gap <= Duration::from_millis(200),
        "the third person's sound stopped for {:?}",
        old.max_gap
    );
    let mut never = p.target.take().unwrap().party();
    silent(&mut third, &mut never, "the new device hears the third").await;
    let clients = vec![
        never.client,
        third.client,
        p.call.old.client,
        p.call.remote.client,
    ];
    close(p.host, clients).await;
}

/// The other person's voice change and the new device's ready word arrive
/// together. Whichever is first, the move has a definite end at once:
/// completed with the voice off on the new device, or a conflict with the
/// old device keeping the call. The voice reaches nobody until it is on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voice_change_at_the_switch_leaves_the_move_with_a_definite_end() {
    let mut ends = Vec::new();
    for _ in 0..4 {
        let mut p = prepared(false).await;
        let cid = p.call.cid.clone();
        let asked = Instant::now();
        let (ready, ()) = tokio::join!(
            p.target.as_mut().unwrap().confirm_ready(),
            voice(&mut p.call.remote, cid.clone(), "remote-voice", "mute"),
        );
        let done = wait_terminal(&mut p.controller, &p.command).await;
        let end = state_of(&done);
        eprintln!(
            "CONTRACT-OBSERVATION at the switch: ready {:?}, the move ended {end} {:?} after {:?}",
            ready.err(),
            done.problem,
            asked.elapsed()
        );
        assert!(
            asked.elapsed() < Duration::from_secs(2),
            "{:?}",
            asked.elapsed()
        );
        // A change that meets the switch itself may be told as the switch
        // refused. Either way the move is over and says so.
        let code = done.problem.as_ref().and_then(|p| p["code"].as_str());
        assert!(
            matches!(
                (end.as_str(), code),
                ("completed", None) | ("failed", Some("conflict" | "refused"))
            ),
            "{done:?}"
        );
        let mut new = p.target.take().unwrap().party();
        silent(
            &mut p.call.remote,
            &mut new,
            "a voice switched off, new device",
        )
        .await;
        silent(
            &mut p.call.remote,
            &mut p.call.old,
            "a voice switched off, old device",
        )
        .await;
        voice(&mut p.call.remote, cid, "remote-voice", "unmute").await;
        let (holds, other) = if end == "completed" {
            (&mut new, &mut p.call.old)
        } else {
            (&mut p.call.old, &mut new)
        };
        talking(&mut p.call.remote, holds, &format!("{end}, voice on again")).await;
        silent(
            &mut p.call.remote,
            other,
            &format!("{end}, the other device"),
        )
        .await;
        ends.push(end);
        let clients = vec![new.client, p.call.old.client, p.call.remote.client];
        close(p.host, clients).await;
    }
    eprintln!("CONTRACT-OBSERVATION at the switch, four rounds: {ends:?}");
}

/// The ID of the second call's Session. One server knows a Session ID once.
const OTHER: &str = "other-session";

/// Switch a voice of the second call off or on.
async fn other_voice(party: &mut Party, cid: &str, stream: &str, action: &str) {
    let (_, revision) = own_connection(party, cid).await;
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(OTHER.into()),
        connection_id: Some(party.connection.clone()),
        operation_id: Some(format!("{stream}-{action}")),
        expected_revision: revision,
    };
    let payload = json!({"action":action,"streams":[stream]});
    let done = party
        .client
        .request_value("connection.update", payload, scope);
    done.await.unwrap().ack().unwrap();
}

/// A second call on the same server between two other people, both talking.
async fn another_call(host: &Host) -> (Party, Party, String) {
    use connect_client::canonical::CanonicalHttpClient;
    use connect_client::session_control::{Action, Request};
    let person = |name| host.server().store.create_identity(name).unwrap().id;
    let (first, second) = (person("behaviour-other-a"), person("behaviour-other-b"));
    let (first_config, _) = host.device(&first, "other-a-device", OWNER_OPS);
    let (second_config, _) = host.device(&second, "other-b-device", OWNER_OPS);
    let mut a = CanonicalClient::open(first_config.clone()).await.unwrap();
    let mut input = connect_client::conversations::CreateRequest::persistent(vec![second.clone()]);
    input.tenant_id = Some(TENANT.into());
    let room = a.create_conversation("other-room", input).await.unwrap();
    let invited: Vec<_> = room
        .participants
        .iter()
        .filter(|p| p.identity_id == second)
        .map(|p| p.participant_id.clone())
        .collect();
    assert_eq!(invited.len(), 1);
    let media = json!({"audio":["g.711-mu"]});
    let command = |operation: &str, expected_revision, action| Request {
        operation_id: operation.into(),
        conversation_id: room.id.clone(),
        session_id: OTHER.into(),
        by_participant: None,
        expected_revision,
        action,
    };
    let invite = Action::Invite {
        participants: invited,
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: media.clone(),
    };
    a.session_command(command("other-invite", None, invite))
        .await
        .unwrap();
    let key = host.issue(&second, &[]);
    let mut accept = CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap();
    let accepted = Action::Accept {
        capabilities: media,
    };
    accept
        .session_command(command("other-accept", Some(0), accepted))
        .await
        .unwrap();
    let told = receive_control(&mut a).await.unwrap();
    assert_eq!(told.kind(), "session.accept", "{:?}", told.original());
    let cid = room.id.clone();
    let mut b = CanonicalClient::open(second_config.clone()).await.unwrap();
    let room = (cid.as_str(), OTHER);
    let a_handle = join_audio_in(&mut a, room, "other-a-offer", "other-a", "a-voice").await;
    let b_handle = join_audio_in(&mut b, room, "other-b-offer", "other-b", "b-voice").await;
    wait_completed(host, &first_config.credential, &cid, "other-a-offer").await;
    wait_completed(host, &second_config.credential, &cid, "other-b-offer").await;
    let can = pcmu_capabilities();
    for (client, connection, operation, stream) in [
        (&mut a, "other-a", "a-hears-b", "b-voice"),
        (&mut b, "other-b", "b-hears-a", "a-voice"),
    ] {
        let one = (
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":stream}]}),
        );
        select_streams_in(client, (&cid, OTHER, connection), operation, 1, one, &can).await;
    }
    let mut a = Party::new(a, "other-a", a_handle, 0x6f74_6101);
    let mut b = Party::new(b, "other-b", b_handle, 0x6f74_6201);
    // A call starts once both are sending.
    for _ in 0..50 {
        a.speak().unwrap();
        b.speak().unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    talking(&mut a, &mut b, "the other call").await;
    (a, b, cid)
}

/// Somebody in ANOTHER call on the same server switches their voice off and
/// on while this call's new device is prepared. That neither ends nor holds
/// up this move: it completes at the new device's ready word.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voice_change_in_another_call_does_not_end_the_move() {
    let mut p = prepared(false).await;
    let (mut a, mut b, other) = another_call(&p.host).await;
    other_voice(&mut b, &other, "b-voice", "mute").await;
    silent(&mut b, &mut a, "the other call, voice off").await;
    other_voice(&mut b, &other, "b-voice", "unmute").await;
    let seen = connection_state(&p.reader, &p.call.cid, OLD).await;
    assert_eq!(seen, Some(("ready".into(), 1)));
    let asked = Instant::now();
    let (done, _) = switch_while_talking(
        &mut p.call,
        p.target.as_mut().unwrap(),
        &mut p.controller,
        &p.command,
    )
    .await;
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    assert!(
        asked.elapsed() < Duration::from_secs(2),
        "the move was held up for {:?}",
        asked.elapsed()
    );
    let mut new = p.target.take().unwrap().party();
    talking(&mut p.call.remote, &mut new, "after the move").await;
    talking(&mut a, &mut b, "the other call afterwards").await;
    let clients = vec![
        new.client,
        a.client,
        b.client,
        p.call.old.client,
        p.call.remote.client,
    ];
    close(p.host, clients).await;
}
