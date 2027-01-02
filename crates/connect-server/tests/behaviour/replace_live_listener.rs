//! Somebody who only listens is told at once that a call moved to another
//! device.
use super::*;
use crate::live_listener_support::Listener;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_is_told_of_a_device_move_at_once() {
    let host = Host::start("EdDSA").await;
    let call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (target_config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("told-move", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&target_config).await;
    let mut own = Listener::open(&reader, &call.cid).await;
    let mut other = Listener::open(&call.remote_config, &call.cid).await;
    let done = drive_move(&mut controller, &mut target, &command).await;
    assert_eq!(state_of(&done), "completed");
    let told = [own.heard_all().await, other.heard_all().await];
    own.close();
    other.close();
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
    // Each of them is told something of the move.
    assert!(told.iter().all(|told| matches!(told, Ok(1..))), "{told:?}");
}
