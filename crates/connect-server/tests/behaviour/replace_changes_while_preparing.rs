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
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (new, endpoint) = host.device(&host.owner.identity_id, "replace-new", LISTENS);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    assert!(hears(&mut call.remote, &mut call.old).await, "before");
    if off_before {
        voice(&mut call.remote, call.cid.clone(), "remote-voice", "mute").await;
    }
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
