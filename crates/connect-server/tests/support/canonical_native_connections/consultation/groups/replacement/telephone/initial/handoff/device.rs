//! The agent of a phone caller changes to another device of their own, or may
//! not. The phone is live throughout, called once, and hears nothing of it.
use super::*;
use native_cut::ChangeOfDevice;

#[derive(Clone, Copy, PartialEq)]
pub(in super::super) enum Case {
    /// Two others are connected: one hears the phone, one came late.
    BesideOthers,
    /// The agent watches the camera of somebody else in the call.
    WatchesSomebody,
    /// The phone is on hold while the agent talks to somebody in private.
    DuringAPrivateTalk,
    /// The agent asks for a private talk while the new device gets ready.
    PrivateTalkMeanwhile,
    /// What allows the phone to be used is taken away meanwhile.
    RouteAccountMeanwhile,
    EndpointAccountMeanwhile,
    HangsUpMeanwhile,
    /// Another thread holds the media core's list of people at the moment the
    /// server looks at it.
    CoreIsBusy,
    /// The person gives the change up before the core is asked for anything.
    GivenUpAtOnce,
    /// The phone may no longer be used, and somebody else hears the agent.
    RouteAccountAfterwards,
    /// What the agent does next, on the new device.
    ChangesAgain,
    TalksInPrivate,
    HandsOver,
    /// The one who was asked in private and took the call over changes device,
    /// and the giver has left.
    ByTheNewAgent,
    /// The same person goes on with their own phone. Now two phones talk.
    ToTheirPhone,
    /// The same, after five calls to that phone that came to nothing.
    MissesTheirPhone,
    /// The one who gave the call away and only listens.
    ByTheFormerAgent,
    /// Somebody in the call whom nobody ever gave the phone to.
    ByALatecomer,
    /// The one who took the call over, removed from the room and added again.
    ByAReadmittedAgent,
}

pub(super) fn case(signal: &str) -> Option<Case> {
    Some(match signal {
        "device-beside-others" => Case::BesideOthers,
        WATCHES_SOMEBODY => Case::WatchesSomebody,
        "device-during-a-private-talk" => Case::DuringAPrivateTalk,
        "device-private-talk-meanwhile" => Case::PrivateTalkMeanwhile,
        "device-route-account-meanwhile" => Case::RouteAccountMeanwhile,
        "device-endpoint-account-meanwhile" => Case::EndpointAccountMeanwhile,
        "device-hangs-up-meanwhile" => Case::HangsUpMeanwhile,
        "device-core-is-busy" => Case::CoreIsBusy,
        "device-given-up-at-once" => Case::GivenUpAtOnce,
        "device-route-account-afterwards" => Case::RouteAccountAfterwards,
        "device-changes-again" => Case::ChangesAgain,
        "device-then-private-talk" => Case::TalksInPrivate,
        "device-then-hands-over" => Case::HandsOver,
        "device-by-the-new-agent" => Case::ByTheNewAgent,
        "device-by-the-former-agent" => Case::ByTheFormerAgent,
        "device-by-a-latecomer" => Case::ByALatecomer,
        "device-by-a-readmitted-agent" => Case::ByAReadmittedAgent,
        _ => return None,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_agent_of_a_phone_caller_changes_device_beside_others() {
    run("device-beside-others").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_agent_of_a_phone_caller_who_watches_somebody_keeps_their_device_and_the_picture(
) {
    run(WATCHES_SOMEBODY).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_agent_of_a_phone_caller_on_hold_cannot_change_device_beside_it() {
    run("device-during-a-private-talk").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_no_private_talk_begins_while_the_agent_changes_device() {
    run("device-private-talk-meanwhile").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_a_lost_route_account_of_the_phone_stops_the_change_of_device() {
    run("device-route-account-meanwhile").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_a_lost_endpoint_account_of_the_phone_stops_the_change_of_device() {
    run("device-endpoint-account-meanwhile").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_a_phone_that_hangs_up_ends_the_change_of_device_at_once() {
    run("device-hangs-up-meanwhile").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_change_of_device_waits_while_the_media_core_is_busy() {
    run("device-core-is-busy").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_change_of_device_given_up_at_once_has_a_known_end() {
    run("device-given-up-at-once").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_a_lost_route_account_leaves_the_others_their_sound_after_a_change_of_device() {
    run("device-route-account-afterwards").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_agent_of_a_phone_caller_changes_device_twice() {
    run("device-changes-again").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_agent_who_changed_device_is_refused_a_private_talk_and_keeps_the_phone() {
    run("device-then-private-talk").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_agent_of_a_phone_caller_hands_over_after_changing_device() {
    run("device-then-hands-over").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_new_agent_of_a_phone_caller_changes_device() {
    run("device-by-the-new-agent").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_person_takes_a_phone_caller_from_an_ai_and_goes_on_with_their_own_phone() {
    run(THEN_OWN_PHONE).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_phone_caller_stays_on_the_line_whenever_the_persons_own_phone_does_not_take_over(
) {
    run(THEN_MISSED_PHONE).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_former_agent_of_a_phone_caller_cannot_change_device_beside_it() {
    run("device-by-the-former-agent").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_somebody_not_given_a_phone_caller_cannot_change_device_beside_it() {
    run("device-by-a-latecomer").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_agent_removed_and_added_again_cannot_change_device_beside_the_phone() {
    run("device-by-a-readmitted-agent").await;
}

impl Case {
    pub(super) fn after_private_talk(self) -> bool {
        matches!(
            self,
            Self::DuringAPrivateTalk
                | Self::ByTheNewAgent
                | Self::ByAReadmittedAgent
                | Self::ToTheirPhone
                | Self::MissesTheirPhone
        )
    }
    /// The colleague is only a member yet, and free to be asked in private.
    pub(super) fn before_any_preparation(self) -> bool {
        matches!(self, Self::PrivateTalkMeanwhile | Self::TalksInPrivate)
    }
    pub(super) fn after_the_handoff(self) -> bool {
        matches!(
            self,
            Self::ByTheNewAgent
                | Self::ByTheFormerAgent
                | Self::ByAReadmittedAgent
                | Self::ToTheirPhone
                | Self::MissesTheirPhone
        )
    }
    pub(super) fn giver_leaves(self) -> bool {
        matches!(
            self,
            Self::ByTheNewAgent | Self::ToTheirPhone | Self::MissesTheirPhone
        )
    }
}

/// Everybody goes on as before, and the old device is out of the call. The
/// people named beside the one who changes hear them throughout.
async fn changes(
    f: &Fixture,
    phone: &PeerSip,
    peers: &mut Vec<Peer>,
    (who, hear): (usize, &[usize]),
    phone_connection: &str,
    cid: &str,
    device: usize,
) {
    let name = format!("changes-device-{device}");
    let mut change =
        ChangeOfDevice::new(f, &peers[who], phone_connection, cid, &name, device).await;
    change
        .ask()
        .await
        .expect("the change of device is accepted");
    let (mut next, readiness) = change.prepare(f, &peers[who], audio_probe_ssrc(who)).await;
    // The call goes on, and the phone does not hear the device getting ready.
    let heard = person_speaks(phone, peers, who, hear, "still-on-the-old-device").await;
    assert!(heard > 10, "the phone lost its agent: {heard}");
    change.confirm(&mut next, readiness).await;
    let done = change.completed(f).await;
    assert_eq!(done.result.as_ref().unwrap()["connection_id"], next.id);
    let mut old = std::mem::replace(&mut peers[who], next);
    old.live = false;
    old.client.close();
}

/// The move `operation` stops just before the server looks at the media core's
/// list of people. Another thread takes that list, the move goes on, and only
/// some time later the list is free again.
pub(in super::super) async fn finds_the_core_busy(
    f: &Fixture,
    stop: &connect_service::canonical_media_projection_fixture::ReplacementProjectionPause,
) {
    tokio::time::timeout(Duration::from_secs(8), stop.entered())
        .await
        .expect("the move reaches the media core");
    let service = f.server.service.clone();
    let (taken, held) = tokio::sync::oneshot::channel();
    let (free, freed) = std::sync::mpsc::channel::<()>();
    let other = std::thread::spawn(move || {
        service.with_canonical_control_model_metadata_for_test("native-session", || {
            let _ = taken.send(());
            let _ = freed.recv_timeout(Duration::from_secs(5));
        })
    });
    held.await.expect("the list of people is taken");
    stop.release();
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(free);
    other.join().unwrap().unwrap();
}

/// The room's owner removes this person and adds them again. They are back in
/// the call on a connection of their own, as somebody who joined just now.
async fn is_removed_and_added_again(f: &Fixture, owner: &mut Peer, gone: Peer, cid: &str) -> Peer {
    let room = owner
        .client
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let removal = json!({"participant_id":gone.participant,"reason":"removed for now"});
    owner
        .client
        .participant_change(
            cid,
            "remove-the-agent",
            Some(room.revision),
            payload("conversation.participant.remove", removal),
        )
        .await
        .unwrap();
    gone.client.close();
    let config = party_with_scope(f, &gone.identity, 157, vec!["audio".into()], scope());
    admit(
        f,
        &mut owner.client,
        cid,
        "the-agent-again",
        157,
        true,
        IdentityKind::Human,
        gone.identity,
        config,
    )
    .await
}

/// A picture cannot come along beside a phone, so the move is refused, and the
/// old device keeps its sound and the picture.
async fn keeps_the_picture(
    f: &Fixture,
    phone: &PeerSip,
    peers: &mut [Peer],
    phone_connection: &str,
    cid: &str,
) {
    const SHOWS: usize = 2;
    const CAMERA: &str = "listener-camera";
    // The listener shows themselves on a line of its own.
    let config = peers[SHOWS].config.clone().unwrap();
    let mut shows = CanonicalClient::open(config.clone()).await.unwrap();
    let (line, offer) = ("listener-camera-line", "offer-listener-camera");
    let streams = json!([
        {"id":CAMERA,"kind":"video","direction":"sendonly","codec_preferences":["vp8"]}
    ]);
    let answer = negotiate_av(&mut shows, cid, offer, line, streams).await;
    wait_native_operation(f, &config.credential, cid, offer).await;
    let camera = av::stream_handle(&answer, CAMERA);
    let id = peers[GIVES].id.clone();
    let revision = stream_revision(f, &id);
    let watch = json!({"subscriptions":[{"strm_id":"telephone-audio"},{"strm_id":CAMERA}]});
    // Notices about the keys from before are still waiting to be read.
    keys::received_until_now(&mut peers[GIVES], cid).await;
    let agent = &mut peers[GIVES].client;
    let operation = "agent-watches-the-listener";
    let (_, offer) = av::control(
        agent,
        cid,
        &id,
        operation,
        revision,
        "stream.subscribe",
        watch,
    )
    .await;
    let picture = av::stream_handle(&offer.expect("a receiver is offered"), CAMERA);
    assert_vp8_routes_from(&shows, &mut peers[GIVES].client, camera, picture, 10).await;

    let mut change = ChangeOfDevice::new(
        f,
        &peers[GIVES],
        phone_connection,
        cid,
        "loses-the-picture",
        471,
    )
    .await;
    match change.ask().await {
        Err(error) => assert!(error.contains("forbidden"), "{error}"),
        Ok(()) => {
            let (mut next, readiness) = change.prepare(f, &peers[GIVES], audio_probe_ssrc(3)).await;
            let failed = change.does_not_switch(f, &mut next, readiness, peers).await;
            assert!(failed.result.is_none(), "{failed:?}");
            println!("the move ended: {:?} {:?}", failed.state, failed.problem);
            next.client.close();
        }
    }
    assert_vp8_routes_from(&shows, &mut peers[GIVES].client, camera, picture, 50).await;
    av::drain_exercised_video(&mut peers[GIVES], picture).await;
    shows.close();
    both_hear(phone, peers, GIVES, &[]).await;
}

/// The phone and this person hear each other.
async fn both_hear(phone: &PeerSip, peers: &mut [Peer], who: usize, others: &[usize]) {
    stopped::forget_what_arrived(phone, peers).await;
    let heard = phone_speaks(phone, peers).await;
    assert!(heard[who] > 10, "the phone is not heard: {heard:?}");
    let heard = person_speaks(phone, peers, who, others, "goes-on").await;
    assert!(heard > 10, "the phone hears nobody: {heard}");
}

/// The agent takes their colleague aside, and the phone is on hold.
/// Nobody can take a colleague aside from a device that they moved to, whoever
/// the other person is. The server finds that out before it changes any sound.
async fn is_refused_a_private_talk(f: &Fixture, peers: &mut [Peer], phone: &str, cid: &str) {
    let name = "talk-on-the-new-device";
    let agent = &peers[GIVES];
    let (identity, participant, connection) = (
        agent.identity.clone(),
        agent.participant.clone(),
        agent.id.clone(),
    );
    let (_, key, _) = send_connection_request(
        f,
        peers,
        cid,
        name,
        &identity,
        &participant,
        &connection,
        phone,
        TAKES,
    )
    .await;
    let failed = operation_watch::Need::State(OperationState::Failed);
    let refused = operation_watch::observe(f, &key.id, name, failed, Duration::from_secs(15)).await;
    let code = refused.problem.as_ref().map(|problem| &problem["code"]);
    let unchanged = json!("native-consultation-not-applied");
    assert_eq!(code, Some(&unchanged), "{refused:?}");
}

/// Whether the phone hears each of the other people, one after the other.
async fn others_heard(phone: &PeerSip, peers: &mut [Peer], who: usize) -> Vec<(usize, bool)> {
    let mut heard = Vec::new();
    for other in 0..peers.len() {
        if other != who && peers[other].live && peers[other].handle != 0 {
            let packets = person_speaks(phone, peers, other, &[], "somebody-else").await;
            assert!(
                packets == 0 || packets > 10,
                "{other} is half heard: {packets}"
            );
            heard.push((other, packets > 0));
        }
    }
    heard
}

/// Why the agent may not take their colleague aside, leaving the phone on hold.
async fn asks_for_a_private_talk(f: &Fixture, peers: &[Peer], cid: &str, phone: &str) -> String {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.consult".into());
    let until = chrono::Utc::now().timestamp() + 600;
    let agent = &peers[GIVES];
    let key = f.server.store.issue(&agent.identity, scope, until).unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token;
    let command = TransitionCommand {
        operation_id: "talk-meanwhile".into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(agent.id.clone()),
        expected_revision: revision(f),
        intent: TransitionIntent::Consult {
            retained_connid: phone.into(),
            private_participants: vec![agent.participant.clone(), peers[TAKES].participant.clone()],
            hold_treatment: HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let answer = controller.transition(command).await;
    format!("{:?}", answer.expect_err("a private talk begins"))
}

pub(super) async fn exercise(
    f: Fixture,
    phone: PeerSip,
    mut peers: Vec<Peer>,
    phone_connection: &str,
    cid: &str,
    case: Case,
    own: Option<own_phone::OwnPhone>,
) {
    let who = match case {
        _ if case.giver_leaves() => TAKES,
        Case::ByAReadmittedAgent => TAKES,
        Case::ByALatecomer => 3,
        _ => GIVES,
    };
    if case == Case::ByAReadmittedAgent {
        keys::arrive(&mut peers, cid).await;
        let gone = peers.remove(TAKES);
        let again = is_removed_and_added_again(&f, &mut peers[GIVES], gone, cid).await;
        peers.push(again);
    }
    match case {
        Case::BesideOthers | Case::ByTheNewAgent => {
            let before = others_heard(&phone, &mut peers, who).await;
            changes(
                &f,
                &phone,
                &mut peers,
                (who, &[]),
                phone_connection,
                cid,
                471,
            )
            .await;
            stopped::forget_what_arrived(&phone, &mut peers).await;
            let heard = phone_speaks(&phone, &mut peers).await;
            assert!(heard[who] > 10, "the new device lost the phone: {heard:?}");
            if let [_, prepared, listener, late] = heard[..] {
                assert_eq!(prepared, 0, "a person only prepared hears the phone");
                assert!(listener > 10, "the listener lost the phone: {heard:?}");
                assert_eq!(late, 0, "someone who came late hears the phone");
            }
            let heard = person_speaks(&phone, &mut peers, who, &[], "on-the-new-device").await;
            assert!(heard > 10, "the phone lost its agent: {heard}");
            let after = others_heard(&phone, &mut peers, who).await;
            assert_eq!(before, after, "the change gave or took somebody's voice");
        }
        Case::WatchesSomebody => {
            keeps_the_picture(&f, &phone, &mut peers, phone_connection, cid).await;
        }
        Case::MissesTheirPhone => {
            let own = own.expect("the person has a phone");
            own_phone::misses(&f, &phone, &own, &mut peers[who], phone_connection, cid).await;
            for peer in &mut peers {
                peer.client.close();
            }
            return f.server.shutdown().await.unwrap();
        }
        Case::ToTheirPhone => {
            let own = own.expect("the person has a phone");
            own_phone::move_to(&f, &phone, &own, &mut peers[who], cid).await;
            own_phone::talk_for_seventy_seconds(&f, &phone, &own).await;
            the_phone_does_not_hear(&phone, 0, &mut peers[who]).await;
            own_phone::called_once(&[&phone, &own.phone]);
            for peer in &mut peers {
                peer.client.close();
            }
            // Both phones answer their BYE until the server is gone.
            return f.server.shutdown().await.unwrap();
        }
        Case::DuringAPrivateTalk
        | Case::ByTheFormerAgent
        | Case::ByALatecomer
        | Case::ByAReadmittedAgent => {
            let mut change = ChangeOfDevice::new(
                &f,
                &peers[who],
                phone_connection,
                cid,
                "may-not-change-device",
                471,
            )
            .await;
            let refused = change.refusal(&f).await;
            // The same answer as for a line that does not exist.
            let mut nobody =
                ChangeOfDevice::new(&f, &peers[who], "no-such-line", cid, "beside-nobody", 472)
                    .await;
            assert_eq!(refused, nobody.refusal(&f).await);
            assert_eq!(refused, "forbidden");
            stopped::forget_what_arrived(&phone, &mut peers).await;
            let heard = phone_speaks(&phone, &mut peers).await;
            if case == Case::ByTheFormerAgent {
                assert!(heard[GIVES] > 10 && heard[TAKES] > 10, "{heard:?}");
                let heard = person_speaks(&phone, &mut peers, TAKES, &[GIVES], "agent").await;
                assert!(heard > 10, "the phone lost its agent: {heard}");
                let heard = person_speaks(&phone, &mut peers, GIVES, &[], "former").await;
                assert_eq!(heard, 0, "the phone hears its former agent");
            } else if case == Case::ByAReadmittedAgent {
                assert_eq!(heard[who], 0, "the phone is heard again: {heard:?}");
                let heard = person_speaks(&phone, &mut peers, who, &[], "again").await;
                assert_eq!(heard, 0, "the phone hears somebody who was removed");
            } else if case == Case::ByALatecomer {
                assert!(heard[GIVES] > 10 && heard[who] == 0, "{heard:?}");
                let heard = person_speaks(&phone, &mut peers, GIVES, &[], "agent").await;
                assert!(heard > 10, "the phone lost its agent: {heard}");
            } else {
                assert_eq!(heard, [0, 0], "the phone on hold reaches the private talk");
                for (who, by) in [(GIVES, TAKES), (TAKES, GIVES)] {
                    let heard = person_speaks(&phone, &mut peers, who, &[by], "talk-goes-on").await;
                    assert_eq!(heard, 0, "the phone hears the private talk");
                }
            }
        }
        Case::PrivateTalkMeanwhile => {
            let mut change =
                ChangeOfDevice::new(&f, &peers[who], phone_connection, cid, "too-late", 471).await;
            change
                .ask()
                .await
                .expect("the change of device is accepted");
            let (mut next, readiness) =
                change.prepare(&f, &peers[who], audio_probe_ssrc(who)).await;
            // One change of the call at a time. The one that came first goes on,
            // and the phone is never put on hold under it.
            let refused = asks_for_a_private_talk(&f, &peers, cid, phone_connection).await;
            assert!(refused.contains("forbidden"), "{refused}");
            change.confirm(&mut next, readiness).await;
            change.completed(&f).await;
            peers[who].client.close();
            peers[who] = next;
            stopped::forget_what_arrived(&phone, &mut peers).await;
            let heard = phone_speaks(&phone, &mut peers).await;
            assert!(heard[who] > 10, "the new device lost the phone: {heard:?}");
            let heard = person_speaks(&phone, &mut peers, who, &[], "goes-on").await;
            assert!(heard > 10, "the phone lost its agent: {heard}");
        }
        Case::RouteAccountAfterwards => {
            let listener = 2;
            let agent = peers[who].participant.clone();
            assert!(
                asks_for_the_phone(&f, &mut peers[listener], cid, &agent).await,
                "the listener may not hear the agent"
            );
            changes(
                &f,
                &phone,
                &mut peers,
                (who, &[listener]),
                phone_connection,
                cid,
                471,
            )
            .await;
            both_hear(&phone, &mut peers, who, &[listener]).await;
            stopped::happens(&f, &phone, &peers, stopped::What::RouteCredential).await;
            stopped::forget_what_arrived(&phone, &mut peers).await;
            assert_eq!(phone_speaks(&phone, &mut peers).await, [0; 4]);
            let heard =
                person_speaks(&phone, &mut peers, who, &[listener], "without-the-phone").await;
            assert_eq!(heard, 0, "the phone still hears its agent");
        }
        Case::ChangesAgain => {
            for device in [471, 472] {
                changes(
                    &f,
                    &phone,
                    &mut peers,
                    (who, &[]),
                    phone_connection,
                    cid,
                    device,
                )
                .await;
                both_hear(&phone, &mut peers, who, &[]).await;
            }
        }
        Case::TalksInPrivate => {
            changes(
                &f,
                &phone,
                &mut peers,
                (who, &[]),
                phone_connection,
                cid,
                471,
            )
            .await;
            both_hear(&phone, &mut peers, who, &[]).await;
            is_refused_a_private_talk(&f, &mut peers, phone_connection, cid).await;
            peers[TAKES].live = false;
            both_hear(&phone, &mut peers, who, &[]).await;
        }
        Case::HandsOver => {
            changes(
                &f,
                &phone,
                &mut peers,
                (who, &[]),
                phone_connection,
                cid,
                471,
            )
            .await;
            both_hear(&phone, &mut peers, who, &[]).await;
            let mut handover = hand_over(
                &f,
                &mut peers,
                (GIVES, TAKES),
                cid,
                phone_connection,
                "hand-over-from-the-new-device",
                OutgoingDisposition::Leave,
                None,
            )
            .await;
            let command = handover.command.clone();
            let operation = command.operation_id.clone();
            handover.controller.transition(command).await.unwrap();
            let done = wait_state(&f, &handover.key, &operation, true);
            with_live_media(&mut peers, Some(GIVES), done).await;
            peers[GIVES].live = false;
            both_hear(&phone, &mut peers, TAKES, &[]).await;
        }
        Case::HangsUpMeanwhile => {
            let mut change =
                ChangeOfDevice::new(&f, &peers[who], phone_connection, cid, "too-late", 471).await;
            change
                .ask()
                .await
                .expect("the change of device is accepted");
            let (next, _) = change.prepare(&f, &peers[who], audio_probe_ssrc(3)).await;
            let begun = tokio::time::Instant::now();
            stopped::happens(&f, &phone, &peers, stopped::What::HangsUp).await;
            change.ends_unfinished(&f).await;
            // Nobody waits for the time that a new device may take.
            assert!(begun.elapsed() < Duration::from_secs(5));
            next.client.close();
        }
        Case::CoreIsBusy => {
            let name = "waits-for-the-core";
            let stop = f
                .server
                .service
                .pause_canonical_core_reservation_for_test(name);
            let stop = stop.unwrap();
            let mut change =
                ChangeOfDevice::new(&f, &peers[who], phone_connection, cid, name, 471).await;
            change
                .ask()
                .await
                .expect("the change of device is accepted");
            finds_the_core_busy(&f, &stop).await;
            let (mut next, readiness) =
                change.prepare(&f, &peers[who], audio_probe_ssrc(who)).await;
            change.confirm(&mut next, readiness).await;
            change.completed(&f).await;
            peers[who].client.close();
            peers[who] = next;
            both_hear(&phone, &mut peers, who, &[]).await;
        }
        Case::GivenUpAtOnce => {
            let name = "given-up-at-once";
            let stop = f
                .server
                .service
                .pause_canonical_core_reservation_for_test(name);
            let stop = stop.unwrap();
            let mut change =
                ChangeOfDevice::new(&f, &peers[who], phone_connection, cid, name, 471).await;
            change
                .ask()
                .await
                .expect("the change of device is accepted");
            tokio::time::timeout(Duration::from_secs(8), stop.entered())
                .await
                .expect("the move reaches the media core");
            change.cancel().await;
            let cancelled = operation_watch::Need::State(OperationState::Cancelled);
            change.reaches(&f, cancelled).await;
            both_hear(&phone, &mut peers, who, &[]).await;
            // Nothing of it is in the way of the next change.
            changes(
                &f,
                &phone,
                &mut peers,
                (who, &[]),
                phone_connection,
                cid,
                472,
            )
            .await;
            both_hear(&phone, &mut peers, who, &[]).await;
        }
        Case::RouteAccountMeanwhile | Case::EndpointAccountMeanwhile => {
            let mut change =
                ChangeOfDevice::new(&f, &peers[who], phone_connection, cid, "too-late", 471).await;
            change
                .ask()
                .await
                .expect("the change of device is accepted");
            let (mut next, readiness) = change.prepare(&f, &peers[who], audio_probe_ssrc(3)).await;
            let what = if case == Case::RouteAccountMeanwhile {
                stopped::What::RouteCredential
            } else {
                stopped::What::EndpointCredential
            };
            stopped::happens(&f, &phone, &peers, what).await;
            let failed = change
                .does_not_switch(&f, &mut next, readiness, &mut peers)
                .await;
            assert!(failed.result.is_none(), "{failed:?}");
            next.client.close();
            stopped::forget_what_arrived(&phone, &mut peers).await;
            assert_eq!(phone_speaks(&phone, &mut peers).await, [0, 0]);
        }
    }
    assert_eq!(phone.unique(), 1, "the phone was called again");
    for peer in &mut peers {
        peer.client.close();
    }
    f.server.shutdown().await.unwrap();
}
