//! A person moved their running call to a phone. The other person then hands
//! them to a third person. The phone stays on its one call.
use super::telephone_handoff_support::*;
use super::*;
use connect_client::canonical::CanonicalHttpClient;
use connect_protocol::transitions::{OutgoingDisposition, RoleScope};

/// The rights of a pair on two devices do not follow a handoff to a phone.
/// Somebody who was handed over on their device goes on with that device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_moves_to_a_phone_beside_a_new_agent_on_a_device() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let store = &host.server().store;
    let identity = store.create_identity("device-handoff-taker").unwrap().id;
    let mut call = negotiate_call(&host).await;
    activate_call(&mut call).await;
    let participant = join_later(&host, &mut call, &identity).await;
    let (mut taker, policy) = taker_connects(&host, &call, &identity).await;
    let target = (participant.as_str(), policy);
    // The new agent's own voice proves their line.
    let (leaves, operation) = (OutgoingDisposition::Leave, "hand-the-device-over");
    tokio::select! {
        () = hand_over(&host, &call, OLD, target, leaves, operation) => {}
        () = speaks(&mut taker) => unreachable!(),
    }
    assert!(hears(&mut call.old, &mut taker).await, "old→taker before");
    assert!(hears(&mut taker, &mut call.old).await, "taker→old before");

    let revision = topology_revision(&host.owner, &call.cid).await;
    let mut command = replace_command("phone-after-handoff", &call.cid, revision, &route.endpoint);
    let TransitionIntent::Replace {
        retained_connid, ..
    } = &mut command.intent
    else {
        unreachable!()
    };
    *retained_connid = TAKES.into();
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    // Told at once or in the operation's result, and the phone never rings.
    if controller.http.transition(command.clone()).await.is_ok() {
        let done = settle(&mut controller, &command).await;
        assert_eq!(state_of(&done), "failed", "{done:?}");
        observe("phone-after-handoff", format!("{:?}", done.problem));
    }
    assert!(!route.phone.received(Method::Invite), "a phone was called");
    assert!(hears(&mut call.old, &mut taker).await, "old→taker after");
    assert!(hears(&mut taker, &mut call.old).await, "taker→old after");
    let _ = taker.client.shutdown().await;
    close(call).await;
    host.finish().await;
}
