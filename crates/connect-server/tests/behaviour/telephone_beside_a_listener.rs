//! A phone and a person whose role may only listen. A phone is no part of such
//! a move, so it is refused at once: no phone rings for nothing, and a phone
//! that already holds the call keeps it.
use super::*;

/// Sound from before may still wait at whoever is asked.
async fn only_the_listener_hears(call: &mut Call, when: &str) {
    drain(&mut call.remote).await;
    assert!(
        hears(&mut call.old, &mut call.remote).await,
        "{when}: the listener hears them"
    );
    drain(&mut call.old).await;
    assert!(
        !hears(&mut call.remote, &mut call.old).await,
        "{when}: the listener is not heard"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_phone_is_called_beside_somebody_who_may_only_listen() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "listener-reader", &[]);
    let stays = call.remote_participant.clone();
    give_role(&reader, &call.cid, &stays, "stays-listens", "observer").await;
    only_the_listener_hears(&mut call, "before").await;

    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("beside-a-listener", &call.cid, revision, &route.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let answer = controller.http.transition(command).await;
    // A move that was taken on calls the phone within this time.
    let called = route.phone.wait_for(Method::Invite, Duration::from_secs(5));
    assert!(!called.await, "a phone was called: {answer:?}");
    assert_unsupported_phone_move(answer.unwrap_err());
    only_the_listener_hears(&mut call, "after the refusal").await;

    // It was their role and nothing else.
    give_role(&reader, &call.cid, &stays, "stays-speaks", "speaker").await;
    natives_still_talk(&mut call, "a speaker again").await;
    transfer_to_phone(&host, &call, &route, "beside-a-speaker").await;
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);
    close(call).await;
    host.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_phone_keeps_the_call_when_going_back_beside_a_listener_is_refused() {
    let mut m = Moved::new().await;
    let stays = m.call.remote_participant.clone();
    let (reader, cid) = (m.transfer.reader.clone(), m.call.cid.clone());
    give_role(&reader, &cid, &stays, "stays-listens", "observer").await;
    let (_, endpoint) = m.host.device(
        &m.host.owner.identity_id,
        "going-back",
        &["stream.subscribe"],
    );
    let command = TransitionCommand {
        connection_id: Some(m.phone.clone()),
        ..replace_command(
            "go-back",
            &cid,
            topology_revision(&reader, &cid).await,
            &endpoint,
        )
    };
    let answer = m.transfer.controller.http.transition(command).await;
    assert_unsupported_phone_move(answer.unwrap_err());

    let phone = &m.route.phone;
    let heard = hears_phone(phone, &mut m.call.remote).await;
    assert!(heard > 30, "the listener hears the phone: {heard}");
    give_role(&reader, &cid, &stays, "stays-speaks", "speaker").await;
    let mut packets = 0;
    for _ in 0..3 {
        packets = packets.max(phone_hears(&mut m.call.remote, phone).await);
    }
    assert!(packets > 30, "the phone hears them again: {packets}");
    let heard = hears_phone(phone, &mut m.call.remote).await;
    assert!(heard > 30, "the phone is still heard: {heard}");
    assert!(!phone.received(Method::Bye), "hung up");
    let state = connection_state(&reader, &cid, &m.phone).await;
    assert_eq!(state.map(|s| s.0), Some("ready".into()));
    m.finish().await;
}
