//! Somebody who only listens is told at once that a call moved to a phone,
//! and that a person was handed to somebody else.
use super::telephone_handoff_support::*;
use super::*;
use crate::live_listener_support::Listener;
use connect_protocol::transitions::OutgoingDisposition;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_is_told_of_a_move_to_a_phone_at_once() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let call = establish_call(&host).await;
    let (same, _) = host.device(&host.owner.identity_id, "listens", &[]);
    let mut own = Listener::open(&same, &call.cid).await;
    let mut other = Listener::open(&call.remote_config, &call.cid).await;
    let (_, phone) = transfer_to_phone(&host, &call, &route, "told-transfer").await;
    assert!(!phone.is_empty());
    let told = [own.heard_all().await, other.heard_all().await];
    own.close();
    other.close();
    close(call).await;
    host.finish().await;
    // Each of them is told something of the move.
    assert!(told.iter().all(|told| matches!(told, Ok(1..))), "{told:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_is_told_of_a_handoff_at_once() {
    let host = Host::start("EdDSA").await;
    let store = &host.server().store;
    let identity = store.create_identity("told-handoff-taker").unwrap().id;
    let mut call = negotiate_call(&host).await;
    activate_call(&mut call).await;
    let participant = join_later(&host, &mut call, &identity).await;
    let (mut taker, policy) = taker_connects(&host, &call, &identity).await;
    let mut agent = Listener::open(&call.remote_config, &call.cid).await;
    let target = (participant.as_str(), policy);
    let (leaves, operation) = (OutgoingDisposition::Leave, "told-handoff");
    // The new agent's own voice proves their line.
    tokio::select! {
        () = hand_over(&host, &call, OLD, target, leaves, operation) => {}
        () = speaks(&mut taker) => unreachable!(),
    }
    let told = agent.heard_all().await;
    agent.close();
    let _ = taker.client.shutdown().await;
    close(call).await;
    host.finish().await;
    assert!(matches!(told, Ok(1..)), "{told:?}");
}
