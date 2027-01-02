//! Moving a call that has a third person in it. The new device hears exactly
//! the people it may hear, and losing one person's access stops that person
//! only.
use super::*;

#[path = "numbered_sound.rs"]
mod numbered_sound;

const THIRD: &str = "replace-third";

struct Room {
    host: Host,
    call: Call,
    third: Party,
    third_identity: String,
    third_config: CanonicalClientConfig,
    third_expires: Instant,
    reader: CanonicalClientConfig,
    new: Device,
    controller: Controller,
    /// A connected device of someone who is not in the call.
    outsider: CanonicalClient,
    outsider_token: String,
}

/// Everyone hears the remote person. The owner's device also hears the third
/// person, whose credential is valid for `seconds`.
async fn room(seconds: i64) -> Room {
    room_where(seconds, false).await
}

/// The remote person, who stays where they are, may also have chosen to hear
/// the third.
async fn room_where(seconds: i64, remote_hears_third: bool) -> Room {
    // RUST_LOG=warn shows why the server refused a step.
    if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_test_writer()
            .try_init();
    }
    let host = Host::start("EdDSA").await;
    let person = |name| host.server().store.create_identity(name).unwrap().id;
    let third_identity = person("behaviour-third");
    let mut call = negotiate_call_with(&host, &[&third_identity]).await;
    let (config, _) = host.device_for(&third_identity, "third", &["stream.subscribe"], seconds);
    let third_expires = Instant::now() + Duration::from_secs(seconds as u64 + 1);
    let mut client = CanonicalClient::open(config.clone()).await.unwrap();
    let cid = call.cid.clone();
    let handle = join_audio(&mut client, &cid, "third-offer", THIRD, "third-voice").await;
    wait_completed(&host, &config.credential, &cid, "third-offer").await;
    subscribe(
        &mut client,
        &cid,
        THIRD,
        "third-hears-remote",
        1,
        "remote-voice",
    )
    .await;
    subscribe(
        &mut call.old.client,
        &cid,
        OLD,
        "old-hears-third",
        2,
        "third-voice",
    )
    .await;
    if remote_hears_third {
        subscribe(
            &mut call.remote.client,
            &cid,
            REMOTE,
            "remote-hears-third",
            2,
            "third-voice",
        )
        .await;
    }
    let mut third = Party::new(client, THIRD, handle, 0x7468_6901);
    activate_call_with(&mut call, Some(&mut third)).await;
    assert_eq!(
        hears(&mut third, &mut call.remote).await,
        remote_hears_third,
        "third→remote"
    );
    assert!(hears(&mut call.remote, &mut third).await, "remote→third");
    assert!(hears(&mut third, &mut call.old).await, "third→old");
    talking(&mut call.remote, &mut call.old, "before the move").await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let new = device(&host, "replace-new", &["stream.subscribe"]);
    let controller = Controller::open(&host, REPLACE_OPS).await;
    let (outside, _) = host.device(&person("behaviour-outsider"), "outsider", &[]);
    let outsider = CanonicalClient::open(outside.clone()).await.unwrap();
    Room {
        host,
        call,
        third,
        third_identity,
        third_config: config,
        third_expires,
        reader,
        new,
        controller,
        outsider,
        outsider_token: outside.credential,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Loss {
    /// The third person's credential is revoked.
    Revoked,
    /// The third person's credential runs out.
    Expired,
    /// The new device may no longer listen.
    Deaf,
}

/// Long enough to reach the step under test, short enough to wait for.
const SHORT: i64 = 40;

impl Room {
    async fn lose(&self, loss: Loss) {
        let store = self.host.server().store.clone();
        match loss {
            Loss::Revoked => self.host.revoke(&self.third_config.credential).await,
            Loss::Expired => {
                assert!(
                    Instant::now() < self.third_expires,
                    "the credential ran out too early"
                );
                tokio::time::sleep_until(self.third_expires).await;
            }
            Loss::Deaf => {
                let (token, admin) = (self.new.config.credential.clone(), self.host.admin.clone());
                tokio::task::spawn_blocking(move || {
                    let actor = store.authenticate(&token).unwrap();
                    let admin = store.authenticate(&admin).unwrap();
                    let mut operations = actor.scope.operations.clone();
                    operations.retain(|o| o != "stream.subscribe");
                    store
                        .set_credential_operations_for_test(
                            &admin,
                            &actor.identity_id,
                            &actor.credential_id,
                            &operations,
                        )
                        .unwrap();
                })
                .await
                .unwrap();
            }
        }
    }

    async fn close(self, moved: Party) {
        for client in [
            moved.client,
            self.call.old.client,
            self.call.remote.client,
            self.third.client,
            self.outsider,
        ] {
            let _ = client.shutdown().await;
        }
        self.host.finish().await;
    }

    async fn command(&self, id: &str) -> TransitionCommand {
        let revision = topology_revision(&self.reader, &self.call.cid).await;
        replace_command(id, &self.call.cid, revision, &self.new.endpoint)
    }

    /// Who hears whom once `loss` took effect. `device` is the owner's
    /// device that holds the call.
    async fn check(&mut self, device: &mut Party, loss: Loss, case: &str) {
        silent(&mut self.third, device, &format!("{case}: third is heard")).await;
        let remote = &mut self.call.remote;
        if loss == Loss::Deaf {
            silent(remote, device, &format!("{case}: the deaf device hears")).await;
        } else {
            drain(device).await;
            assert!(hears(remote, device).await, "{case}: remote→device");
        }
        drain(remote).await;
        assert!(hears(device, remote).await, "{case}: device→remote");
        if loss == Loss::Deaf {
            drain(&mut self.third).await;
            assert!(hears(remote, &mut self.third).await, "{case}: remote→third");
        }
    }
}

/// Complete one move while the remote person keeps talking to the old device.
async fn move_call(room: &mut Room) -> Party {
    let command = room.command("three-person-move").await;
    let mut target = Target::open(&room.new.config).await;
    let (done, during) = while_talking(&mut room.call.remote, &mut room.call.old, async {
        prepare(&mut room.controller, &mut target, &command).await;
        target.confirm_ready().await.unwrap();
        wait_terminal(&mut room.controller, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "completed", "{done:?}");
    assert!(during.max_gap <= MAX_PRE_CUT_GAP, "{:?}", during.max_gap);
    target.party()
}

/// The new device takes over both the people the old one heard, and nobody
/// else changes. An outsider's revocation disturbs none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_with_a_third_person_keeps_exactly_the_same_listeners() {
    let mut room = room(600).await;
    let mut moved = move_call(&mut room).await;
    talking(&mut room.call.remote, &mut moved, "after the move").await;
    assert!(hears(&mut room.third, &mut moved).await, "third→moved");
    assert!(
        hears(&mut room.call.remote, &mut room.third).await,
        "remote→third"
    );
    // The third person never subscribed to the owner, nor the remote person
    // to the third, and the old device is out of the call.
    silent(&mut moved, &mut room.third, "moved→third").await;
    silent(&mut room.third, &mut room.call.remote, "third→remote").await;
    silent(&mut room.call.remote, &mut room.call.old, "remote→old").await;
    silent(&mut room.third, &mut room.call.old, "third→old").await;

    drain(&mut moved).await;
    let ((), during) = while_talking_with_tail(
        &mut room.call.remote,
        &mut moved,
        Duration::from_secs(1),
        room.host.revoke(&room.outsider_token),
    )
    .await;
    assert!(during.heard >= 10, "{}", during.heard);
    assert!(during.max_gap <= MAX_PRE_CUT_GAP, "{:?}", during.max_gap);
    assert!(hears(&mut room.third, &mut moved).await, "third→moved");
    room.close(moved).await;
}

/// Somebody who is not moving keeps hearing a third person they had chosen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_person_who_stays_still_hears_the_third_after_a_move() {
    let mut room = room_where(600, true).await;
    let mut moved = move_call(&mut room).await;
    talking(&mut room.call.remote, &mut moved, "after the move").await;
    drain(&mut room.call.remote).await;
    assert!(
        hears(&mut room.third, &mut room.call.remote).await,
        "third→remote"
    );
    assert!(hears(&mut room.third, &mut moved).await, "third→moved");
    assert!(
        hears(&mut room.call.remote, &mut room.third).await,
        "remote→third"
    );
    silent(&mut moved, &mut room.third, "moved→third").await;
    room.close(moved).await;
}

/// The participant behind this connection, as anyone in the call reads it.
async fn participant_of(room: &mut Room, connection: &str) -> String {
    use connect_protocol::events::SnapshotItem;
    let query = serde_json::from_value(serde_json::json!({"limit":100})).unwrap();
    let cid = room.call.cid.clone();
    let client = &mut room.call.old.client;
    let page = client.conversation_snapshot(&cid, query).await.unwrap();
    page.items
        .into_iter()
        .find_map(|item| match serde_json::from_value(item).unwrap() {
            SnapshotItem::Connection(c) if c.connection_id == connection => Some(c.participant_id),
            _ => None,
        })
        .unwrap()
}

/// Somebody else in the call may only listen at this moment. Both the others
/// had chosen to hear them. The move goes on, and the muted person is heard
/// again by everybody who chose them as soon as they may speak.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_muted_third_person_does_not_stop_a_move_and_is_heard_again_after_it() {
    let mut room = room_where(600, true).await;
    let person = participant_of(&mut room, THIRD).await;
    let cid = room.call.cid.clone();
    only_listens(&room.host, &room.reader, &cid, person.clone()).await;
    silent(&mut room.third, &mut room.call.remote, "muted before").await;
    let mut moved = move_call(&mut room).await;
    talking(&mut room.call.remote, &mut moved, "after the move").await;
    silent(&mut room.third, &mut room.call.remote, "muted→remote").await;
    silent(&mut room.third, &mut moved, "muted→moved").await;
    drain(&mut room.third).await;
    assert!(
        hears(&mut room.call.remote, &mut room.third).await,
        "remote→muted"
    );
    give_role(&room.host, &room.reader, &cid, person, "speaker").await;
    for listener in [&mut room.call.remote, &mut moved] {
        let mut heard = false;
        for _ in 0..3 {
            drain(listener).await;
            heard |= hears(&mut room.third, listener).await;
        }
        assert!(heard, "the third again at {}", listener.connection);
    }
    room.close(moved).await;
}

/// The one who moves may only listen at this moment, and the person who stays
/// had chosen them as a person and not one device of theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_muted_person_who_was_chosen_as_a_person_moves_and_is_heard_again() {
    let mut room = room(600).await;
    let cid = room.call.cid.clone();
    let owner = room.call.owner_participant.clone();
    let revision = listening_revision(&room.reader, &cid, REMOTE).await;
    subscribe_to(
        &mut room.call.remote.client,
        &cid,
        REMOTE,
        "remote-chose-the-person",
        revision,
        &serde_json::json!([{"from_participant":owner,"kinds":["audio"]}]),
        &pcmu_capabilities(),
    )
    .await;
    only_listens(&room.host, &room.reader, &cid, owner.clone()).await;
    let mut moved = move_call(&mut room).await;
    silent(&mut moved, &mut room.call.remote, "muted→remote").await;
    drain(&mut moved).await;
    assert!(
        hears(&mut room.call.remote, &mut moved).await,
        "remote→muted"
    );
    give_role(&room.host, &room.reader, &cid, owner, "speaker").await;
    let mut heard = false;
    for _ in 0..3 {
        drain(&mut room.call.remote).await;
        heard |= hears(&mut moved, &mut room.call.remote).await;
    }
    assert!(heard, "the moved person again");
    silent(&mut room.call.old, &mut room.call.remote, "old→remote").await;
    room.close(moved).await;
}

/// The new device leaves the call and its owner joins again on a third one.
/// The people who stayed hear each other all the time, and the owner again
/// once they are back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn someone_whose_new_device_left_joins_again_and_everyone_hears_everyone() {
    let mut room = room_where(600, true).await;
    let cid = room.call.cid.clone();
    let moved = move_call(&mut room).await;
    talking(&mut room.call.remote, &mut room.third, "after the move").await;
    let left = moved.connection.clone();
    let _ = moved.client.shutdown().await;
    let until = Instant::now() + Duration::from_secs(10);
    while connection_state(&room.reader, &cid, &left)
        .await
        .is_some_and(|(state, _)| state != "retired")
    {
        assert!(Instant::now() < until, "the new device never left");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    talking(&mut room.call.remote, &mut room.third, "without the owner").await;

    let mut back = come_back(&room.host, &cid).await;
    hear_each_other(
        &room.reader,
        &cid,
        (&mut back, "back-voice"),
        (&mut room.call.remote, "remote-voice"),
    )
    .await;
    hear_each_other(
        &room.reader,
        &cid,
        (&mut back, "back-voice"),
        (&mut room.third, "third-voice"),
    )
    .await;
    talking(&mut room.call.remote, &mut back, "back again").await;
    talking(&mut room.third, &mut back, "back again").await;
    talking(&mut room.call.remote, &mut room.third, "all three").await;
    silent(&mut room.call.remote, &mut room.call.old, "remote→old").await;
    silent(&mut room.call.old, &mut room.call.remote, "old→remote").await;
    room.close(back).await;
}

/// Take the right to listen away from the device with this credential.
async fn lost_after_the_move(loss: Loss) {
    let mut room = room(if loss == Loss::Expired { SHORT } else { 600 }).await;
    let mut moved = move_call(&mut room).await;
    assert!(hears(&mut room.third, &mut moved).await, "third→moved");
    room.lose(loss).await;
    room.check(&mut moved, loss, &format!("{loss:?} after the move"))
        .await;
    room.close(moved).await;
}

/// The loss arrives when the new device has decoded audio but does not hold
/// the call. Whether or not the move then completes, nobody hears more than
/// they may.
async fn lost_during_the_move(loss: Loss) {
    let mut room = room(if loss == Loss::Expired { SHORT } else { 600 }).await;
    let command = room.command("three-person-loss").await;
    let mut target = Target::open(&room.new.config).await;
    prepare(&mut room.controller, &mut target, &command).await;
    room.lose(loss).await;
    // The server may still be working the loss in. "not-ready" asks the
    // device to confirm again.
    let asked = Instant::now();
    loop {
        match target.confirm_ready().await {
            Err(connect_client::ClientError::Application(error))
                if error.code == "not-ready" && asked.elapsed() < Duration::from_secs(5) =>
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ready => {
                eprintln!(
                    "CONTRACT-OBSERVATION ready after {:?}: {:?}",
                    asked.elapsed(),
                    ready.as_ref().err()
                );
                break;
            }
        }
    }
    let done = wait_terminal(&mut room.controller, &command).await;
    let case = format!("{loss:?} during the move, {}", state_of(&done));
    eprintln!("CONTRACT-OBSERVATION {case} {:?}", done.problem);
    let mut new = target.party();
    if state_of(&done) == "completed" {
        assert_ne!(
            loss,
            Loss::Deaf,
            "a device that may not listen took the call"
        );
        room.check(&mut new, loss, &case).await;
        silent(&mut room.call.remote, &mut room.call.old, &case).await;
    } else {
        silent(&mut room.call.remote, &mut new, &case).await;
        silent(&mut new, &mut room.call.remote, &case).await;
        talking(&mut room.call.remote, &mut room.call.old, &case).await;
        drain(&mut room.call.old).await;
        // The old device's own access never changed.
        assert_eq!(
            hears(&mut room.third, &mut room.call.old).await,
            loss == Loss::Deaf,
            "{case}: third→old"
        );
    }
    room.close(new).await;
}

macro_rules! third_person {
    ($($name:ident: $run:ident $loss:ident),+ $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            $run(Loss::$loss).await;
        }
    )+};
}
third_person! {
    a_revoked_third_person_is_not_heard_after_the_move: lost_after_the_move Revoked,
    an_expired_third_person_is_not_heard_after_the_move: lost_after_the_move Expired,
    a_third_person_revoked_during_the_move_is_not_heard: lost_during_the_move Revoked,
    a_third_person_who_expires_during_the_move_is_not_heard: lost_during_the_move Expired,
    a_new_device_that_loses_listening_during_the_move_never_takes_the_call: lost_during_the_move Deaf,
}

/// After a move the third person is removed, and the Store takes three frames
/// to settle what it has saved. The moved device and the remote person lose no
/// sound of each other meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_after_a_move_costs_those_who_stay_no_sound() {
    use numbered_sound::*;
    let mut room = room(600).await;
    let mut moved = move_call(&mut room).await;
    talking(&mut room.call.remote, &mut moved, "after the move").await;
    drain(&mut moved).await;
    drain(&mut room.call.remote).await;

    let mut both = [&mut moved, &mut room.call.remote];
    let mut heard = [Vec::new(), Vec::new()];
    let talk = async {
        let mut sent = 0;
        let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
        let until = Instant::now() + Duration::from_millis(20 * FRAMES as u64 + 500);
        loop {
            let [one, two] = &mut both;
            let (who, bytes) = tokio::select! {
                _ = tokio::time::sleep_until(until) => break,
                _ = tick.tick() => {
                    if sent < FRAMES {
                        send_numbered(one, sent);
                        send_numbered(two, sent);
                        sent += 1;
                    }
                    continue;
                }
                bytes = one.client.receive_native_media_datagram() => (0, bytes),
                bytes = two.client.receive_native_media_datagram() => (1, bytes),
            };
            heard[who].extend(heard_number(&bytes.unwrap()));
        }
    };
    let removal = removed_slowly(&room.host, &room.call.cid, &room.third_identity);
    tokio::join!(talk, removal);
    let [by_moved, by_remote] = heard;
    assert_all_heard([
        ("the moved device", by_moved),
        ("the remote person", by_remote),
    ]);
    room.close(moved).await;
}
