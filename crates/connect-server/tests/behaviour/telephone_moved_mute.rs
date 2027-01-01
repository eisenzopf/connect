//! Somebody moved the call to their phone. Taking away their right to speak for
//! a while changes what is heard and nothing else: it is the same phone, in the
//! same call, before, during and after it.
use super::*;
use connect_client::session_control::{Action, Request};

async fn give_role(m: &Moved, person: &str, operation: &str, role: &str) {
    let mut client = CanonicalClient::open(m.transfer.reader.clone())
        .await
        .unwrap();
    let revision = session_revision(&mut client, &m.call.cid).await;
    client
        .session_command(Request {
            operation_id: operation.into(),
            conversation_id: m.call.cid.clone(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: Some(revision),
            action: Action::Role {
                participant_id: person.into(),
                role: role.into(),
            },
        })
        .await
        .unwrap();
    let _ = client.shutdown().await;
}

/// The person on the phone is not heard while they may not speak, still hears
/// the other one, and is heard again soon after they may.
async fn mute_and_restore(m: &mut Moved, step: &str) {
    let owner = m.call.owner_participant.clone();
    give_role(m, &owner, &format!("{step}-observer"), "observer").await;
    assert_eq!(
        hears_phone(&m.route.phone, &mut m.call.remote).await,
        0,
        "{step}: muted"
    );
    assert!(
        phone_hears(&mut m.call.remote, &m.route.phone).await > 30,
        "{step}: a muted person still listens"
    );
    give_role(m, &owner, &format!("{step}-speaker"), "speaker").await;
    let mut packets = 0;
    for _ in 0..3 {
        packets = hears_phone(&m.route.phone, &mut m.call.remote).await;
        if packets > 30 {
            break;
        }
    }
    assert!(packets > 30, "{step}: {packets} packets after the mute");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_on_a_phone_is_heard_again_after_a_mute() {
    let mut m = Moved::new().await;
    mute_and_restore(&mut m, "once").await;
    mute_and_restore(&mut m, "twice").await;
    assert_eq!(m.route.phone.calls(), 1);
    m.finish().await;
}

/// The same for the person who stayed on a device: the phone hears them again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_phone_hears_the_person_who_stayed_again_after_their_mute() {
    let mut m = Moved::new().await;
    let remote = m.call.remote_participant.clone();
    give_role(&m, &remote, "remote-observer", "observer").await;
    // Somebody who may not speak has their own packets refused.
    assert_eq!(phone_hears(&mut m.call.remote, &m.route.phone).await, 0);
    assert!(hears_phone(&m.route.phone, &mut m.call.remote).await > 30);
    give_role(&m, &remote, "remote-speaker", "speaker").await;
    let mut packets = 0;
    for _ in 0..3 {
        packets = phone_hears(&mut m.call.remote, &m.route.phone).await;
        if packets > 30 {
            break;
        }
    }
    assert!(packets > 30, "{packets} packets after the mute");
    m.finish().await;
}

/// The other person had chosen to hear whoever is on the phone, and then the
/// phone's own voice too. Neither choice is lost or counted twice, and a phone
/// that is silent for now can be chosen as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_muted_phone_that_somebody_chose_is_heard_again_once_it_may_speak() {
    let mut m = Moved::new().await;
    let voice = phone_voice(&mut m.transfer).await;
    let owner = m.call.owner_participant.clone();
    for (step, chosen) in [
        (
            "person",
            json!([{"from_participant":owner,"kinds":["audio"]}]),
        ),
        ("voice-too", json!([{"strm_id":voice}])),
    ] {
        let revision = listening_revision(&m.transfer.reader, &m.call.cid, REMOTE).await;
        subscribe_to(
            &mut m.call.remote.client,
            &m.call.cid,
            REMOTE,
            step,
            revision,
            &chosen,
            &pcmu_capabilities(),
        )
        .await;
        assert!(
            hears_phone(&m.route.phone, &mut m.call.remote).await > 30,
            "{step}"
        );
        mute_and_restore(&mut m, step).await;
    }
    // They can be chosen while they are silent, and are heard later.
    give_role(&m, &owner, "chosen-silent", "observer").await;
    let revision = listening_revision(&m.transfer.reader, &m.call.cid, REMOTE).await;
    subscribe_to(
        &mut m.call.remote.client,
        &m.call.cid,
        REMOTE,
        "while-silent",
        revision,
        &json!([{"from_participant":owner,"kinds":["audio"]}]),
        &pcmu_capabilities(),
    )
    .await;
    assert_eq!(hears_phone(&m.route.phone, &mut m.call.remote).await, 0);
    give_role(&m, &owner, "chosen-speaks", "speaker").await;
    let mut packets = 0;
    for _ in 0..3 {
        packets = packets.max(hears_phone(&m.route.phone, &mut m.call.remote).await);
    }
    assert!(packets > 30, "chosen while silent: {packets} packets");
    m.finish().await;
}

/// A hang-up after a change of role ends the phone's place in the call, and it
/// is saved once that its person left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_muted_person_who_hangs_up_the_phone_leaves_the_call() {
    let m = Moved::new().await;
    let before = moved_hang_up::last_saved(&m.host);
    give_role(&m, &m.call.owner_participant, "quiet", "observer").await;
    let left = moved_hang_up::settled(&m.host, before, "session_participant_left").await;
    assert!(left.is_empty(), "a mute is not a departure: {left:?}");
    m.route.phone.hang_up().await;
    wait_connection(
        &m.transfer.reader,
        &m.call.cid,
        &m.phone,
        "retired",
        Duration::from_secs(5),
    )
    .await;
    let left = moved_hang_up::settled(&m.host, before, "session_participant_left").await;
    assert_eq!(left.len(), 1, "saved once that the person left: {left:?}");
    assert!(left[0].contains("disconnected"), "the cause: {}", left[0]);
    m.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phone_that_was_muted_for_a_while_can_hand_the_call_back() {
    let mut m = Moved::new().await;
    mute_and_restore(&mut m, "before").await;
    let result = take_back(&mut m, ReturnStep::Confirm).await;
    m.finish().await;
    assert_eq!(result, Ok(()));
}
