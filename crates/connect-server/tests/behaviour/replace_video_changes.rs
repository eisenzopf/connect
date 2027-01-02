//! Somebody's rights or choices change while a video call moves to another
//! device. Only what changed is left out. Nobody is heard, seen or shown to
//! anybody by the move who was not before it.
use super::*;

/// When the change arrives.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Moment {
    /// The new device has decoded its private sound and picture.
    Decoded,
    /// The same, and it is looked at once more while the streams are switched
    /// and nothing is saved.
    Between,
    /// It has said so, and the switch waits for its turn.
    Turn,
    /// The owner is sealing the switch and has not yet published its routes.
    /// Only the login of the person who stays can be taken there.
    Sealing,
    /// The streams are switched and nothing is saved.
    Switched,
    /// The result is saved, and the ordinary routes do not yet hold the call.
    Saved,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    /// This person's credential is revoked.
    Revoked(usize),
    /// The first person gives up the camera of the second and keeps the sound.
    Unwatches(usize, usize),
    /// The first person gives up the sound of the second and keeps the camera.
    Unhears(usize, usize),
    /// This person may only listen and watch from now on.
    Observes(usize),
    /// This person ends their own part in the call.
    Leaves(usize),
    /// The owner takes this person out of the call.
    IsSentAway(usize),
    /// The owner removes this person from the conversation.
    IsRemoved(usize),
    /// This person switches the camera off.
    Darkens(usize),
    /// The first person chooses the camera of the second.
    Watches(usize, usize),
    /// This person may no longer receive anything. Their access goes on and
    /// their connection stays. What it was allowed before counts no more, so
    /// it does not send either until they sign in again.
    IsDeaf(usize),
    /// The new device may no longer receive anything.
    NewDeviceIsDeaf,
}

/// Who is heard or seen, and by whom.
type Edge = (usize, usize);
const EVERYBODY: [Edge; 6] = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)];
/// As above, but the mover watches only the person whom the command names.
const PICTURES: [Edge; 5] = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 1)];

impl Host {
    /// Take the right to receive from a credential that stays valid.
    async fn may_not_receive(&self, credential: &str) {
        let store = self.server().store.clone();
        let (token, admin) = (credential.to_owned(), self.admin.clone());
        tokio::task::spawn_blocking(move || {
            let actor = store.authenticate(&token).unwrap();
            let admin = store.authenticate(&admin).unwrap();
            let mut may = actor.scope.operations.clone();
            may.retain(|operation| operation != "stream.subscribe");
            let (who, which) = (&actor.identity_id, &actor.credential_id);
            store
                .set_credential_operations_for_test(&admin, who, which, &may)
                .unwrap();
        })
        .await
        .unwrap();
    }
}

impl Room {
    /// Make the change, and write down who hears and sees whom after it.
    async fn change(&mut self, change: Change, next: Option<&Next>) {
        match change {
            Change::Revoked(who) => {
                self.host.revoke(&self.people[who].credential).await;
                self.nobody_hears_or_sees(who);
            }
            Change::Unwatches(who, whom) => {
                let stream = self.people[whom].camera.clone();
                self.unsubscribe(who, &stream).await;
                self.sight.remove(&(whom, who));
            }
            Change::Unhears(who, whom) => {
                let stream = self.people[whom].voice.clone();
                self.unsubscribe(who, &stream).await;
                self.sound.remove(&(whom, who));
            }
            Change::Observes(who) => {
                let person = self.people[who].participant.clone();
                only_listens(&self.host, &self.reader, &self.cid, person).await;
                self.sound.retain(|(from, _)| *from != who);
                self.sight.retain(|(from, _)| *from != who);
            }
            Change::Leaves(who) => {
                let scope = self.own_scope(who, "video-leaves", None);
                let reason = json!({"reason_code":1000,"reason":"finished"});
                self.people[who]
                    .party
                    .client
                    .send_value("connection.end", reason, scope)
                    .await
                    .unwrap();
                self.sound.retain(|(from, to)| ![*from, *to].contains(&who));
                self.sight.retain(|(from, to)| ![*from, *to].contains(&who));
            }
            Change::IsSentAway(who) => {
                let person = self.people[who].participant.clone();
                let key = self
                    .host
                    .issue(&self.host.owner.identity_id, &["session.update"]);
                let revision = topology_revision(&self.reader, &self.cid).await;
                connect_client::canonical::CanonicalHttpClient::open(
                    self.host.http_config(&key.token),
                )
                .await
                .unwrap()
                .session_command(connect_client::session_control::Request {
                    operation_id: "video-sent-away".into(),
                    conversation_id: self.cid.clone(),
                    session_id: SESSION.into(),
                    by_participant: None,
                    expected_revision: Some(revision),
                    action: connect_client::session_control::Action::Leave {
                        participant_id: person,
                    },
                })
                .await
                .unwrap();
                self.sound.retain(|(from, to)| ![*from, *to].contains(&who));
                self.sight.retain(|(from, to)| ![*from, *to].contains(&who));
            }
            Change::IsRemoved(who) => {
                let person = self.people[who].participant.clone();
                let owner = &self.host.owner.identity_id;
                let key = self.host.issue(owner, &["conversation.participant.remove"]);
                let limit = serde_json::from_value(json!({"limit":100})).unwrap();
                let client = &mut self.people[who].party.client;
                let page = client.conversation_snapshot(&self.cid, limit).await;
                let revision = page.unwrap().revision;
                let removal = json!({"type":"conversation.participant.remove",
                    "payload":{"participant_id":person,"reason":"removed"}});
                connect_client::canonical::CanonicalHttpClient::open(
                    self.host.http_config(&key.token),
                )
                .await
                .unwrap()
                .participant_change(
                    &self.cid,
                    "video-removed",
                    Some(revision),
                    serde_json::from_value(removal).unwrap(),
                )
                .await
                .unwrap();
                self.sound.retain(|(from, to)| ![*from, *to].contains(&who));
                self.sight.retain(|(from, to)| ![*from, *to].contains(&who));
            }
            Change::Darkens(who) => {
                let told = self.darkens(who, "video-darkens").await;
                eprintln!("CONTRACT-OBSERVATION the camera goes off: {told}");
            }
            Change::Watches(who, whom) => {
                let stream = self.people[whom].camera.clone();
                let wanted = json!({"subscriptions":[{"strm_id":stream}]});
                let offer = self.selects(who, ("stream.subscribe", wanted)).await;
                let port = handle(&offer.expect("a camera needs a new stream"), &stream);
                self.people[who].watches.insert(whom, port);
                self.sight.insert((whom, who));
            }
            Change::IsDeaf(who) => {
                let credential = &self.people[who].credential;
                self.host.may_not_receive(credential).await;
                self.sound.retain(|(from, to)| ![*from, *to].contains(&who));
                self.sight.retain(|(from, to)| ![*from, *to].contains(&who));
            }
            Change::NewDeviceIsDeaf => {
                let next = next.expect("a device that is being prepared");
                self.host.may_not_receive(&next.credential).await;
            }
        }
    }

    /// Ask to switch this person's camera off, and say what became of it.
    /// Only a confirmed change counts as dark. One that met the switch has
    /// to say that it changed nothing.
    async fn darkens(&mut self, who: usize, operation: &str) -> String {
        let revision = self.stream_revision(who).await;
        let scope = self.own_scope(who, operation, Some(revision));
        let payload = json!({"action":"mute","streams":[self.people[who].camera]});
        let client = &mut self.people[who].party.client;
        let muted = client
            .request_value("connection.update", payload, scope)
            .await
            .unwrap();
        let told = muted.frames.iter().find_map(|frame| match frame.payload() {
            rvoip_uctp::v2::payloads::Payload::OperationUpdated(done) => Some(state_of(done)),
            _ => None,
        });
        let told = told.unwrap_or_else(|| "not accepted".into());
        assert!(
            matches!(told.as_str(), "completed" | "failed" | "not accepted"),
            "{told}"
        );
        if told == "completed" {
            self.sight.retain(|(from, _)| *from != who);
        }
        told
    }

    /// The same hang-up, asked again, has the answer it had: it is done.
    async fn was_told_of_the_end(&mut self, who: usize) {
        let scope = self.own_scope(who, "video-leaves", None);
        let reason = json!({"reason_code":1000,"reason":"finished"});
        let client = &mut self.people[who].party.client;
        let again = client.request_value("connection.end", reason, scope).await;
        let again = again.expect("an answer to the repeated hang-up");
        let told = again.frames.iter().find_map(|frame| match frame.payload() {
            rvoip_uctp::v2::payloads::Payload::OperationUpdated(done) => Some(state_of(done)),
            _ => None,
        });
        assert_eq!(told.as_deref(), Some("completed"), "{:?}", again.frames);
    }

    /// Neither does this person hear or see anybody.
    fn nobody_hears_or_sees(&mut self, who: usize) {
        self.sound.retain(|(from, to)| ![*from, *to].contains(&who));
        self.sight.retain(|(from, to)| ![*from, *to].contains(&who));
    }

    fn own_scope(&self, who: usize, operation: &str, revision: Option<u64>) -> CommandScope {
        CommandScope {
            conversation_id: Some(self.cid.clone()),
            session_id: Some(SESSION.into()),
            connection_id: Some(self.people[who].party.connection.clone()),
            operation_id: Some(operation.into()),
            expected_revision: revision,
        }
    }

    /// A move is a step on the connection of everybody whom it carries along,
    /// so a device reads where its own connection stands.
    async fn stream_revision(&mut self, who: usize) -> u64 {
        use connect_protocol::events::SnapshotItem;
        let party = &mut self.people[who].party;
        let limit = serde_json::from_value(json!({"limit":100})).unwrap();
        let page = party.client.conversation_snapshot(&self.cid, limit).await;
        page.unwrap()
            .items
            .into_iter()
            .find_map(|item| match serde_json::from_value(item).unwrap() {
                SnapshotItem::Connection(c) if c.connection_id == party.connection => {
                    c.stream_revision
                }
                _ => None,
            })
            .expect("the revision of this person's own connection")
    }

    async fn selects(&mut self, who: usize, selection: (&str, Value)) -> Option<Envelope> {
        let revision = self.stream_revision(who).await;
        let party = &mut self.people[who].party;
        let connection = party.connection.clone();
        select_streams(
            &mut party.client,
            &self.cid,
            &connection,
            &format!("{}-{revision}", selection.0),
            revision,
            selection,
            &can(),
        )
        .await
    }

    async fn unsubscribe(&mut self, who: usize, stream: &str) {
        let gone = json!({"strm_ids":[stream]});
        self.selects(who, ("stream.unsubscribe", gone)).await;
    }

    /// Move the first person, change something at `moment`, and return how the
    /// move ended. If it did not complete, the old device still has the call.
    async fn move_through(&mut self, retained: usize, moment: Moment, change: Change) -> String {
        let (mut next, command) = self.begin("video-next", retained).await;
        self.controller
            .http
            .transition(command.clone())
            .await
            .unwrap();
        let prepared = wait_preparing(&mut self.controller, &command).await;
        let record = prepared.record_id.clone().unwrap();
        // The new device is shown its private picture once the one it will
        // watch arrives.
        let (ready, _) =
            while_talking(self.people.iter_mut(), next.decode(&command, &prepared)).await;
        let service = self.host.server().service.clone();
        match moment {
            Moment::Decoded => {
                self.change(change, Some(&next)).await;
                confirm(&mut next, &ready).await;
            }
            Moment::Turn => {
                let (room, next) = (&mut *self, &mut next);
                let turn = move || async move {
                    confirm(next, &ready).await;
                    // Long enough for the switch to come and stand in line.
                    next.keep_talking(Duration::from_millis(300)).await;
                    room.change(change, Some(next)).await;
                };
                service
                    .with_canonical_replacement_coordinator_for_test(&[SESSION], turn)
                    .await
                    .unwrap();
            }
            Moment::Sealing => {
                assert_eq!(change, Change::Revoked(retained));
                let revoke = self.host.revocation(&self.people[retained].credential);
                let faults = service.switch_faults_for_test().unwrap();
                faults.revoke_while_sealing(revoke);
                confirm(&mut next, &ready).await;
                self.nobody_hears_or_sees(retained);
            }
            Moment::Between | Moment::Switched | Moment::Saved => {
                if moment == Moment::Between {
                    self.change(change, Some(&next)).await;
                }
                let pause = match moment {
                    Moment::Saved => service
                        .pause_canonical_replacement_ordinary_promotion_for_test(record.as_str()),
                    _ => service.pause_canonical_replacement_projection_for_test(record.as_str()),
                }
                .unwrap();
                confirm(&mut next, &ready).await;
                tokio::time::timeout(Duration::from_secs(8), pause.entered())
                    .await
                    .expect("the streams were never switched");
                if moment == Moment::Between {
                    self.nobody_else_receives(&mut next).await;
                } else {
                    self.change(change, Some(&next)).await;
                }
                pause.release();
                tokio::time::timeout(Duration::from_secs(8), pause.left())
                    .await
                    .expect("the move did not go on");
            }
        }
        let ended = async {
            tokio::select! {
                done = wait_terminal(&mut self.controller, &command) => done,
                () = next.keep_talking(Duration::from_secs(20)) => panic!("the move never ended"),
            }
        };
        let (done, _) = while_talking(self.people.iter_mut(), ended).await;
        let end = state_of(&done);
        if let Change::Darkens(who) = change {
            if self.sight.iter().any(|(from, _)| *from == who) {
                let told = self.darkens(who, "video-darkens-again").await;
                assert_eq!(told, "completed", "after the move");
            }
        }
        if let (Change::Leaves(who), true) = (change, end == "completed") {
            self.was_told_of_the_end(who).await;
        }
        eprintln!(
            "CONTRACT-OBSERVATION {change:?} {moment:?}: {end} {:?}",
            done.problem
        );
        let mut new = next.person(&self.sight);
        if end == "completed" {
            let old = &mut self.people[MOVER];
            new.participant = old.participant.clone();
            std::mem::swap(old, &mut new);
        }
        self.retired.push(new);
        end
    }
}

impl Room {
    /// The new device holds the call and nothing is saved yet. Everybody who
    /// may not hear or see the mover receives nothing of it.
    async fn nobody_else_receives(&mut self, next: &mut Next) {
        let mut got = Vec::new();
        // What was on its way before the change is taken first and not counted.
        for time in [200, 600].map(Duration::from_millis) {
            let stop = AtomicBool::new(false);
            let people = self.people.iter_mut().skip(1);
            let listening = people.map(|person| person.take_part(false, &stop));
            (got, _) = tokio::join!(futures_util::future::join_all(listening), async {
                next.keep_talking(time).await;
                stop.store(true, Ordering::Release);
            });
        }
        for (who, got) in (1..).zip(&got) {
            let sees = self.sight.contains(&(MOVER, who));
            let hears = self.sound.contains(&(MOVER, who));
            assert!(hears || got.sound == 0, "{who} hears: {}", got.sound);
            assert!(sees || got.pictures.is_empty(), "{who}: {:?}", got.pictures);
        }
    }
}

/// "not-ready" asks the device to say it again: the server is still working
/// the change in.
async fn confirm(next: &mut Next, ready: &NativeReplacementReady) {
    let asked = Instant::now();
    loop {
        match next.client.confirm_native_replacement_ready(ready).await {
            Err(connect_client::ClientError::Application(error))
                if error.code == "not-ready" && asked.elapsed() < Duration::from_secs(5) =>
            {
                next.keep_talking(Duration::from_millis(60)).await;
            }
            Err(error) => {
                eprintln!("CONTRACT-OBSERVATION ready refused: {error:?}");
                return;
            }
            Ok(_) => return,
        }
    }
}

/// The move completes for everybody else.
async fn completes(sound: &[Edge], sight: &[Edge], moment: Moment, change: Change) {
    let end = moves(sound, sight, moment, change).await;
    assert_eq!(end, "completed", "{change:?} {moment:?}");
}

/// The new device already plays somebody's sound to itself, which is prepared
/// once and names everybody in it. Losing one of them can end the move, with
/// sound alone as well. The old device then keeps the call. Whether or not the
/// move completes, nobody hears or sees more than they may.
async fn ends_either_way(sound: &[Edge], sight: &[Edge], moment: Moment, change: Change) {
    moves(sound, sight, moment, change).await;
}

/// The right to move is bound to who is in the call and in which role
/// (contracts/device-replacement.md). Such a change calls off a move that is
/// still being prepared. The old device keeps the call, and the same person
/// can ask again at once.
async fn is_called_off(sound: &[Edge], sight: &[Edge], moment: Moment, change: Change) {
    let mut room = Room::open(3, sound, sight).await;
    let end = room.move_through(1, moment, change).await;
    assert_eq!(end, "failed", "{change:?} {moment:?}");
    room.check(&format!("{change:?} {moment:?}, called off"))
        .await;
    room.move_to("video-again", 1, Asks::Http).await;
    room.check(&format!("{change:?} {moment:?}, moved again"))
        .await;
    room.close().await;
}

async fn moves(sound: &[Edge], sight: &[Edge], moment: Moment, change: Change) -> String {
    let mut room = Room::open(3, sound, sight).await;
    let end = room.move_through(1, moment, change).await;
    room.check(&format!("{change:?} {moment:?}, {end}")).await;
    room.close().await;
    end
}

/// The person who moves is a guest here and is sent away while the new device
/// already holds the call. Neither device of theirs serves anybody then,
/// however the move is recorded. Everybody else goes on hearing and seeing
/// each other, the person whom the move named as well.
async fn the_others_go_on(sound: &[Edge], sight: &[Edge], moment: Moment, change: Change) {
    let mut room = Room::open_as(false, 3, sound, sight).await;
    let end = room.move_through(1, moment, change).await;
    room.check(&format!("{change:?} {moment:?}, {end}")).await;
    // The stop of such a move cannot be recorded yet, and a server that
    // stops says so. It may report that one result, and nothing else.
    let Room {
        people,
        retired,
        signed,
        mut host,
        ..
    } = room;
    for person in people.into_iter().chain(retired) {
        let _ = person.party.client.shutdown().await;
    }
    let _ = signed.shutdown().await;
    host.restart_unsettled().await;
    host.finish().await;
}

macro_rules! changes {
    ($($name:ident: $run:ident $sound:ident $sight:ident $moment:ident $change:expr),+ $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            $run(&$sound, &$sight, Moment::$moment, $change).await;
        }
    )+};
}
/// Everybody sees the mover except the third person.
const WITHOUT_ONE: [Edge; 4] = [(0, 1), (1, 0), (1, 2), (2, 1)];
/// Only the mover hears the third person.
const FOR_THE_MOVER: [Edge; 5] = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0)];
/// Nobody sees the third person.
const DARK: [Edge; 4] = [(0, 1), (0, 2), (1, 0), (1, 2)];
/// The third person hears and sees the mover, who does not hear them.
const UNHEARD: [Edge; 5] = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 1)];
changes! {
    the_others_go_on_together_when_the_mover_is_sent_away_right_after_the_switch:
        the_others_go_on EVERYBODY PICTURES Switched Change::IsSentAway(MOVER),
    the_others_go_on_together_when_the_mover_is_sent_away_after_the_result_is_saved:
        the_others_go_on EVERYBODY PICTURES Saved Change::IsSentAway(MOVER),
    a_viewer_who_is_revoked_sees_nothing_of_the_new_camera:
        completes UNHEARD PICTURES Decoded Change::Revoked(2),
    a_viewer_whom_the_mover_hears_is_revoked_while_the_new_device_prepares:
        ends_either_way EVERYBODY PICTURES Decoded Change::Revoked(2),
    a_viewer_revoked_in_the_turn_of_the_switch_sees_nothing:
        completes EVERYBODY PICTURES Turn Change::Revoked(2),
    a_viewer_revoked_right_after_the_switch_sees_nothing:
        completes EVERYBODY PICTURES Switched Change::Revoked(2),
    a_viewer_revoked_after_the_result_is_saved_sees_nothing:
        completes EVERYBODY PICTURES Saved Change::Revoked(2),
    a_viewer_who_may_no_longer_receive_sees_nothing_of_the_new_camera:
        completes UNHEARD PICTURES Between Change::IsDeaf(2),
    a_viewer_who_loses_that_right_right_after_the_switch_sees_nothing:
        completes EVERYBODY PICTURES Switched Change::IsDeaf(2),
    somebody_who_gave_up_the_camera_keeps_the_sound:
        completes EVERYBODY PICTURES Decoded Change::Unwatches(2, 0),
    somebody_who_gave_up_the_sound_keeps_the_camera:
        completes EVERYBODY PICTURES Decoded Change::Unhears(2, 0),
    a_speaker_who_becomes_an_observer_keeps_what_they_receive:
        is_called_off FOR_THE_MOVER DARK Decoded Change::Observes(2),
    a_speaker_whom_the_mover_hears_becomes_an_observer:
        ends_either_way EVERYBODY PICTURES Decoded Change::Observes(2),
    somebody_leaves_while_the_call_moves:
        ends_either_way UNHEARD PICTURES Decoded Change::Leaves(2),
    somebody_whom_the_mover_hears_leaves:
        is_called_off EVERYBODY PICTURES Decoded Change::Leaves(2),
    a_speaker_becomes_an_observer_in_the_turn_of_the_switch:
        ends_either_way EVERYBODY PICTURES Turn Change::Observes(2),
    somebody_leaves_in_the_turn_of_the_switch:
        ends_either_way EVERYBODY PICTURES Turn Change::Leaves(2),
    somebody_who_hangs_up_right_after_the_switch_is_gone:
        completes EVERYBODY PICTURES Switched Change::Leaves(2),
    somebody_who_hangs_up_after_the_result_is_saved_is_gone:
        completes EVERYBODY PICTURES Saved Change::Leaves(2),
    the_other_person_hangs_up_right_after_the_switch_and_is_gone:
        completes EVERYBODY PICTURES Switched Change::Leaves(1),
    the_other_person_hangs_up_after_the_result_is_saved_and_is_gone:
        completes EVERYBODY PICTURES Saved Change::Leaves(1),
    the_other_person_becomes_an_observer_in_the_turn_of_the_switch:
        ends_either_way EVERYBODY PICTURES Turn Change::Observes(1),
    the_other_persons_camera_goes_off_in_the_turn_of_the_switch:
        ends_either_way EVERYBODY PICTURES Turn Change::Darkens(1),
    the_other_persons_camera_goes_off_right_after_the_switch:
        completes EVERYBODY PICTURES Switched Change::Darkens(1),
    the_other_persons_camera_goes_off_after_the_result_is_saved:
        completes EVERYBODY PICTURES Saved Change::Darkens(1),
    somebody_who_chose_the_camera_during_the_move_sees_the_new_one:
        completes EVERYBODY WITHOUT_ONE Decoded Change::Watches(2, 0),
}

/// A packet that arrives while the owner seals the switch is let in, and the
/// next one of the same stream is not once its sender's login is revoked, in
/// that same turn and before its routes are published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_login_revoked_while_a_move_is_being_sealed_sends_nothing_more() {
    let mut room = Room::open(3, &EVERYBODY, &PICTURES).await;
    let end = room
        .move_through(1, Moment::Sealing, Change::Revoked(1))
        .await;
    let faults = room.host.server().service.switch_faults_for_test().unwrap();
    let sealed = faults.sealed();
    assert_eq!(sealed.len(), 1, "{sealed:?}");
    let of_the_revoked = |packets: &[connect_service::Arriving]| {
        let theirs = packets.iter().filter(|packet| !packet.from_new_device);
        theirs.map(|packet| packet.admitted).collect::<Vec<_>>()
    };
    let after = sealed[0].after_revocation.as_ref().unwrap();
    assert_eq!(of_the_revoked(&sealed[0].packets), [true; 2], "{sealed:?}");
    assert_eq!(of_the_revoked(after), [false; 2], "{sealed:?}");
    room.check(&format!("revoked while sealing, {end}")).await;
    room.close().await;
}

/// Nobody notices that a move was called off. It ends when the change comes
/// and not at its own deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_is_called_off_interrupts_nobody() {
    let mut room = Room::open(3, &EVERYBODY, &PICTURES).await;
    let (mut next, command) = room.begin("video-next", 1).await;
    let person = room.people[2].participant.clone();
    let (controller, people) = (&mut room.controller, room.people.iter_mut());
    let (host, reader, cid) = (&room.host, &room.reader, &room.cid);
    let work = async {
        controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(controller, &command).await;
        next.decode(&command, &prepared).await;
        only_listens(host, reader, cid, person).await;
        let changed = Instant::now();
        let done = wait_terminal(controller, &command).await;
        let ended = changed.elapsed();
        next.keep_talking(Duration::from_millis(500)).await;
        (done, ended)
    };
    let ((done, ended), got) = while_talking(people, work).await;
    assert_eq!(state_of(&done), "failed", "{done:?}");
    assert!(ended < Duration::from_secs(2), "it ended after {ended:?}");
    for (who, got) in got.iter().enumerate() {
        assert!(got.sound > 0, "{who} heard nothing");
        assert!(got.gap <= MAX_PRE_CUT_GAP, "{who}: {:?}", got.gap);
    }
    room.sound.retain(|(from, _)| *from != 2);
    room.sight.retain(|(from, _)| *from != 2);
    room.retired.push(next.person(&room.sight));
    room.check("called off").await;
    room.close().await;
}

/// A move has thirty seconds from the moment it is asked for. Waiting for
/// somebody else's change does not give it more. The new device said in time
/// that it is ready, the switch is refused because another person's own change
/// is under way, and that change goes on until the time is over. The move
/// ends without the call. The old device keeps it, nobody hears or sees the
/// new one, and the same person can move at once afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_waits_for_somebody_elses_change_past_its_time_never_takes_the_call() {
    let end = waits_for_somebody_elses_change(TIME_OF_A_MOVE + Duration::from_secs(1)).await;
    assert_ne!(end, "completed");
}

/// The same wait, ended well within the time: the move takes the call. So it
/// is the time that ends the one above, and not the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_waits_for_somebody_elses_change_within_its_time_takes_the_call() {
    let end = waits_for_somebody_elses_change(TIME_OF_A_MOVE * 2 / 5).await;
    assert_eq!(end, "completed");
}

const TIME_OF_A_MOVE: Duration = Duration::from_secs(30);

/// The switch of a move is refused because another person's own change is
/// under way, until `until` after the move was asked. Says how the move ended.
async fn waits_for_somebody_elses_change(until: Duration) -> String {
    let mut room = Room::open(3, &EVERYBODY, &PICTURES).await;
    let service = room.host.server().service.clone();
    let hold = service
        .switch_faults_for_test()
        .unwrap()
        .hold_next_busy_cut();
    let (mut next, command) = room.begin("video-next", 1).await;
    let asked = Instant::now();
    room.controller
        .http
        .transition(command.clone())
        .await
        .unwrap();
    let prepared = wait_preparing(&mut room.controller, &command).await;
    let (ready, _) = while_talking(room.people.iter_mut(), next.decode(&command, &prepared)).await;
    let waits = async {
        confirm(&mut next, &ready).await;
        tokio::select! {
            () = hold.at_cut() => {}
            () = next.keep_talking(Duration::from_secs(10)) => panic!("no first try to switch"),
        }
        let stood = asked.elapsed();
        assert!(
            stood < TIME_OF_A_MOVE / 3,
            "at the switch only after {stood:?}"
        );
        let held = service
            .hold_media_transition_for_test(SESSION, NAMES[2])
            .unwrap();
        hold.try_the_cut();
        tokio::select! {
            () = hold.found_busy() => {}
            () = next.keep_talking(Duration::from_secs(2)) => {
                panic!("the held change did not meet the first try to switch")
            }
        }
        while asked.elapsed() < until {
            next.keep_talking(Duration::from_millis(500)).await;
        }
        drop(held);
        hold.release();
        Instant::now()
    };
    let (released, got) = while_talking(room.people.iter_mut(), waits).await;
    for (who, got) in got.iter().enumerate() {
        assert!(got.sound > 0, "{who} heard nothing while the move waited");
        assert!(got.gap <= MAX_PRE_CUT_GAP, "{who}: {:?}", got.gap);
    }
    let ended = async {
        tokio::select! {
            done = wait_terminal(&mut room.controller, &command) => done,
            () = next.keep_talking(Duration::from_secs(20)) => panic!("the move never ended"),
        }
    };
    let (done, _) = while_talking(room.people.iter_mut(), ended).await;
    eprintln!(
        "CONTRACT-OBSERVATION waited {until:?}: {} {:?}, {:?} after the change was over, {:?} after it was asked",
        state_of(&done),
        done.problem,
        released.elapsed(),
        asked.elapsed()
    );
    let end = state_of(&done);
    if end == "completed" {
        let old = std::mem::replace(&mut room.people[MOVER], next.person(&room.sight));
        room.people[MOVER].participant = old.participant.clone();
        room.retired.push(old);
    } else {
        room.retired.push(next.person(&room.sight));
    }
    room.check(&format!("waited {until:?}, {end}")).await;
    room.move_to("video-again", 1, Asks::Http).await;
    room.check(&format!("waited {until:?}, moved again")).await;
    room.close().await;
    end
}

/// The new device lost its own right: nobody is moved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_device_that_may_not_receive_never_takes_a_video_call() {
    let mut room = Room::open(3, &EVERYBODY, &PICTURES).await;
    let end = room
        .move_through(1, Moment::Decoded, Change::NewDeviceIsDeaf)
        .await;
    assert_ne!(end, "completed");
    room.check("the new device is deaf").await;
    room.close().await;
}

/// The new device may reach the person who stays, and not the third person.
/// It cannot take the call over and nobody notices. The same device moves the
/// call once it may reach everybody.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_device_that_may_not_reach_everybody_never_takes_a_video_call() {
    for everybody in [false, true] {
        let mut room = Room::open(3, &EVERYBODY, &PICTURES).await;
        let owner = room.host.owner.identity_id.clone();
        let mut reaches = vec![owner.clone(), room.host.peer.identity_id.clone()];
        if everybody {
            reaches.push(room.people[2].identity.clone());
        }
        let device = room.host.device_that_reaches(
            &owner,
            "video-next",
            &["stream.subscribe"],
            600,
            &["audio", "video"],
            reaches,
        );
        let (mut next, command) = room.begin_with("video-next", 1, device, &[1]).await;
        let controller = &mut room.controller;
        controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(controller, &command).await;
        let work = async {
            next.prepare(&command, &prepared).await;
            tokio::select! {
                done = wait_terminal(controller, &command) => done,
                () = next.keep_talking(Duration::from_secs(20)) => panic!("it never ended"),
            }
        };
        let (done, _) = while_talking(room.people.iter_mut(), work).await;
        let ended = if everybody { "completed" } else { "failed" };
        assert_eq!(state_of(&done), ended, "{done:?}");
        let mut new = next.person(&room.sight);
        if everybody {
            new.participant = room.people[MOVER].participant.clone();
            std::mem::swap(&mut room.people[MOVER], &mut new);
        }
        room.retired.push(new);
        room.check(&format!("reaches everybody: {everybody}")).await;
        room.close().await;
    }
}

/// The two people of a move had chosen each other. If the one who
/// stays gives that up during the move, the move may not go on as if the
/// choice had never been there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_person_who_stays_gives_up_the_mover_during_the_move() {
    let two: (&[Edge], &[Edge]) = (&[(0, 1), (1, 0)], &[(0, 1), (1, 0)]);
    // Somebody else who still hears the mover does not make up for it.
    for (people, (sound, sight)) in [(2, two), (3, (&EVERYBODY, &PICTURES))] {
        for change in [Change::Unwatches(1, 0), Change::Unhears(1, 0)] {
            let mut room = Room::open(people, sound, sight).await;
            let end = room.move_through(1, Moment::Decoded, change).await;
            assert_ne!(end, "completed", "{people} people, {change:?}");
            room.check(&format!("{people} people, {change:?}")).await;
            room.close().await;
        }
    }
}

/// The person who moves gives up somebody's sound or camera on the old
/// device while the new one is ready to take the call. The new device was
/// prepared with the choice as it was, so it may not take the call as
/// prepared: its readiness is refused and nothing is switched. The old device
/// keeps the call with the choice as it is now, and when the move is called
/// off nobody hears or sees more than they chose.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_person_who_moves_gives_up_somebody_during_the_move() {
    let two: (&[Edge], &[Edge]) = (&[(0, 1), (1, 0)], &[(0, 1), (1, 0)]);
    for (people, (sound, sight)) in [(2, two), (3, (&EVERYBODY, &PICTURES))] {
        for change in [Change::Unwatches(MOVER, 1), Change::Unhears(MOVER, 1)] {
            let case = format!("{people} people, {change:?}");
            let mut room = Room::open(people, sound, sight).await;
            let (mut next, command) = room.begin("video-next", 1).await;
            room.controller
                .http
                .transition(command.clone())
                .await
                .unwrap();
            let prepared = wait_preparing(&mut room.controller, &command).await;
            let (ready, _) =
                while_talking(room.people.iter_mut(), next.decode(&command, &prepared)).await;
            room.change(change, Some(&next)).await;
            // Giving up a camera leaves the proof not ready; giving up the
            // sound takes away what the proof stood on, and it is forbidden.
            let refused = next.client.confirm_native_replacement_ready(&ready).await;
            let Err(connect_client::ClientError::Application(refusal)) = &refused else {
                panic!("{case}: the new device took the call as prepared: {refused:?}")
            };
            let open = room.controller.status(&command).await.unwrap();
            assert!(open.result.is_none(), "{case}");
            // Without the camera the move stays open, unready, until it is
            // called off or runs out. Without the sound it has failed.
            let seen = (refusal.code.as_str(), state_of(&open));
            match change {
                Change::Unwatches(..) => {
                    assert_eq!(seen, ("not-ready", "preparing".into()), "{case}")
                }
                _ => assert_eq!(seen, ("forbidden", "failed".into()), "{case}"),
            }
            eprintln!(
                "CONTRACT-OBSERVATION {case}: ready answered {}, the move is {}",
                refusal.code,
                state_of(&open)
            );
            if state_of(&open) == "preparing" {
                room.controller
                    .http
                    .request_value(
                        "operation.cancel",
                        serde_json::json!({"operation_id":command.operation_id}),
                        connect_client::canonical::CommandScope {
                            operation_id: Some("video-next-called-off".into()),
                            connection_id: command.connection_id.clone(),
                            ..source_scope(&room.cid)
                        },
                    )
                    .await
                    .unwrap()
                    .ack()
                    .unwrap();
            }
            let (done, _) = while_talking(
                room.people.iter_mut(),
                wait_terminal(&mut room.controller, &command),
            )
            .await;
            let end = if matches!(change, Change::Unwatches(..)) {
                "cancelled"
            } else {
                "failed"
            };
            assert_eq!(state_of(&done), end, "{case}");
            assert!(done.result.is_none(), "{case}");
            assert_eq!(done.record_id, prepared.record_id, "{case}");
            let new = next.person(&room.sight);
            room.retired.push(new);
            room.check(&case).await;
            room.close().await;
        }
    }
}

/// Once the result is saved the ordinary rules hold again for the people who
/// came along: whoever gave up a camera can choose it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_the_move_everybody_is_under_the_ordinary_rules_again() {
    // The same as in a call that never moved.
    for moved in [false, true] {
        let mut room = Room::open(3, &EVERYBODY, &PICTURES).await;
        let gone = Change::Unwatches(2, MOVER);
        if moved {
            let end = room.move_through(1, Moment::Decoded, gone).await;
            assert_eq!(end, "completed");
        } else {
            let camera = room.people[MOVER].camera.clone();
            room.unsubscribe(2, &camera).await;
            room.sight.remove(&(MOVER, 2));
        }
        room.check(&format!("given up, moved: {moved}")).await;
        let camera = room.people[MOVER].camera.clone();
        let wanted = json!({"subscriptions":[{"strm_id":camera}]});
        let wanted = ("stream.subscribe", wanted);
        if let Some(offer) = room.selects(2, wanted).await {
            let port = handle(&offer, &camera);
            room.people[2].watches.insert(MOVER, port);
        }
        room.sight.insert((MOVER, 2));
        room.check(&format!("chosen again, moved: {moved}")).await;
        room.close().await;
    }
}

/// The mover's only listener and viewer, who is not the person named by the
/// move, gives up both after the move and chooses both again. Between the two
/// nobody receives the mover at all. The mover is then heard and seen again.
/// The viewer's own stream keeps the name under which it was chosen, so the
/// camera ends by that name and by the one it has now.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_only_listener_of_a_moved_device_can_leave_it_and_come_back() {
    for by_present_name in [true, false] {
        let mut room = Room::open(4, &RING, &RING).await;
        let chosen = room.people[MOVER].camera.clone();
        room.move_to("video-next", 3, Asks::Http).await;
        room.check("moved").await;
        let mover = &room.people[MOVER];
        let (voice, camera) = (mover.voice.clone(), mover.camera.clone());
        assert_ne!(chosen, camera);
        // Whoever chooses what they already watch gets no second picture.
        let wanted = json!({"subscriptions":[{"strm_id":voice},{"strm_id":camera}]});
        let again = room.selects(1, ("stream.subscribe", wanted.clone())).await;
        assert!(again.is_none(), "a second stream for the same camera");
        room.check("chosen twice").await;
        let name = if by_present_name { &camera } else { &chosen };
        let gone = json!({"strm_ids":[voice, name]});
        room.selects(1, ("stream.unsubscribe", gone)).await;
        room.sound.remove(&(MOVER, 1));
        room.sight.remove(&(MOVER, 1));
        room.check(&format!("given up, by the present name: {by_present_name}"))
            .await;
        if let Some(offer) = room.selects(1, ("stream.subscribe", wanted)).await {
            let port = handle(&offer, &camera);
            room.people[1].watches.insert(MOVER, port);
        }
        room.sound.insert((MOVER, 1));
        room.sight.insert((MOVER, 1));
        room.check("chosen again").await;
        room.close().await;
    }
}

/// The mover's only listener and viewer leaves the call, and somebody who did
/// not come along with the move chooses the mover then. Nothing that the move
/// gave to the person who left may decide about the newcomer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn somebody_else_can_choose_a_moved_device_whose_only_listener_left() {
    // The same as in a call that never moved.
    for moved in [false, true] {
        let mut room = Room::open(4, &RING, &RING).await;
        if moved {
            room.move_to("video-next", 3, Asks::Http).await;
            room.check("moved").await;
        }
        room.change(Change::Leaves(1), None).await;
        room.check(&format!("left, moved: {moved}")).await;
        let mover = &room.people[MOVER];
        let (voice, camera) = (mover.voice.clone(), mover.camera.clone());
        let wanted = json!({"subscriptions":[{"strm_id":voice},{"strm_id":camera}]});
        if let Some(offer) = room.selects(2, ("stream.subscribe", wanted)).await {
            let port = handle(&offer, &camera);
            room.people[2].watches.insert(MOVER, port);
        }
        room.sound.insert((MOVER, 2));
        room.sight.insert((MOVER, 2));
        room.check(&format!("chosen by somebody else, moved: {moved}"))
            .await;
        room.close().await;
    }
}

/// After a move, whatever ends a picture ends it, also for a viewer whose own
/// stream still has the name of the old camera: exactly as in a call that never
/// moved.
async fn ends_after_the_move(change: Change) {
    // Nobody removes the owner, so a guest moves where that is asked.
    let guest = matches!(change, Change::IsRemoved(MOVER) | Change::Observes(MOVER));
    for moved in [false, true] {
        let mut room = Room::open_as(!guest, 3, &EVERYBODY, &PICTURES).await;
        if moved {
            room.move_to("video-next", 1, Asks::Http).await;
            room.check("moved").await;
        }
        room.change(change, None).await;
        room.check(&format!("{change:?}, moved: {moved}")).await;
        room.close().await;
    }
}

macro_rules! ends_after_the_move {
    ($($name:ident: $change:expr),+ $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            ends_after_the_move($change).await;
        }
    )+};
}

ends_after_the_move! {
    a_viewer_revoked_after_the_move_sees_nothing: Change::Revoked(2),
    a_moved_person_revoked_after_the_move_is_not_seen: Change::Revoked(MOVER),
    a_moved_person_who_leaves_after_the_move_is_not_seen: Change::Leaves(MOVER),
    a_moved_person_sent_away_after_the_move_is_not_seen: Change::IsSentAway(MOVER),
    a_moved_guest_removed_after_the_move_is_not_seen: Change::IsRemoved(MOVER),
    a_moved_guest_who_may_only_listen_after_the_move_is_not_seen: Change::Observes(MOVER),
    a_viewer_removed_after_the_move_sees_nothing: Change::IsRemoved(2),
    a_camera_switched_off_after_the_move_is_not_seen: Change::Darkens(MOVER),
    a_viewer_who_gives_up_the_moved_camera_does_not_see_it: Change::Unwatches(2, MOVER),
}

/// Whoever loses the right to receive after a move receives nothing, exactly
/// as in a call that never moved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whoever_becomes_deaf_after_the_move_receives_nothing() {
    for moved in [false, true] {
        let mut room = Room::open(3, &EVERYBODY, &PICTURES).await;
        if moved {
            room.move_to("video-next", 1, Asks::Http).await;
        }
        room.host.may_not_receive(&room.people[2].credential).await;
        room.sound.retain(|(from, to)| ![*from, *to].contains(&2));
        room.sight.retain(|(from, to)| ![*from, *to].contains(&2));
        room.check(&format!("deaf, moved: {moved}")).await;
        room.close().await;
    }
}

/// A camera that is off stays off on the new device, for every viewer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_muted_camera_stays_dark_after_the_move() {
    let mut room = Room::open(3, &EVERYBODY, &PICTURES).await;
    let scope = room.own_scope(MOVER, "video-mutes", Some(2));
    let payload = json!({"action":"mute","streams":[room.people[MOVER].camera]});
    let party = &mut room.people[MOVER].party;
    let muted = party
        .client
        .request_value("connection.update", payload, scope)
        .await
        .unwrap();
    muted.ack().unwrap();
    room.sight.retain(|(from, _)| *from != MOVER);
    room.check("muted").await;
    let watched = [(0, 1), (0, 2)];
    // The command maps the camera although nobody can see it now.
    room.move_to("video-next", 1, Asks::Http).await;
    room.check("muted, after the move").await;
    assert!(watched.iter().all(|edge| !room.sight.contains(edge)));
    room.close().await;
}

/// One other person's own change is under way, or somebody writes to the
/// database, from before the call switches until after it tried. Everybody
/// else goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_lock_or_writer_interrupts_nobody() {
    for writer in [false, true] {
        let mut room = Room::open(4, &RING, &RING).await;
        let service = room.host.server().service.clone();
        let store = room.host.server().store.path().to_owned();
        let hold = service
            .switch_faults_for_test()
            .unwrap()
            .hold_next_busy_cut();
        let holder = tokio::spawn(async move {
            // The move stands before its first try to switch.
            tokio::time::timeout(Duration::from_secs(30), hold.at_cut())
                .await
                .expect("a first try to switch");
            let (release, released) = std::sync::mpsc::channel::<()>();
            let held: Box<dyn std::any::Any + Send> = if writer {
                let (holds, begun) = tokio::sync::oneshot::channel();
                std::thread::spawn(move || {
                    let database = rusqlite::Connection::open(&store).unwrap();
                    database.busy_timeout(Duration::from_secs(2)).unwrap();
                    database.execute_batch("BEGIN IMMEDIATE").unwrap();
                    holds.send(()).unwrap();
                    let _ = released.recv_timeout(Duration::from_secs(5));
                    database.execute_batch("ROLLBACK").unwrap();
                });
                begun.await.unwrap();
                Box::new(())
            } else {
                Box::new(
                    service
                        .hold_media_transition_for_test(SESSION, NAMES[1])
                        .unwrap(),
                )
            };
            // Held now, the switch is tried. A lock that it needs refuses it,
            // and it waits for the release. A writer does not stand in its way.
            hold.try_the_cut();
            let refused = tokio::time::timeout(Duration::from_millis(400), hold.found_busy())
                .await
                .is_ok();
            tokio::time::sleep(Duration::from_millis(250)).await;
            drop(held);
            let _ = release.send(());
            hold.release();
            refused
        });
        let got = room.move_to("video-next", 3, Asks::Http).await;
        let refused = holder.await.unwrap();
        eprintln!(
            "CONTRACT-OBSERVATION held, writer {writer}: the switch was refused once: {refused}"
        );
        // The hold met the switch: a lock the switch needs refused its first try.
        // Otherwise nothing was tested. For a writer nothing is asserted here:
        // in ten runs the first try was refused four times and went through six
        // times while the writer was held (2026-12-29), so whether a writer
        // stands in the way of a first try is not settled; the line above
        // prints it, and the sound of the uninvolved is judged either way.
        if !writer {
            assert!(
                refused,
                "the held lock did not meet the first try to switch"
            );
        }
        for uninvolved in [2, 3] {
            let gap = got[uninvolved].gap;
            assert!(
                gap <= MAX_PRE_CUT_GAP,
                "{uninvolved} heard nothing for {gap:?}"
            );
        }
        room.check(&format!("held, writer {writer}")).await;
        room.close().await;
    }
}
