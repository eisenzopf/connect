//! The end of a device that took over a call. Its transport can go away at
//! the same moment as the rest of the call, so two cleanups meet there.
use super::*;

/// A call whose owner has moved to another device.
async fn moved_call(host: &Host) -> (Call, Party) {
    let mut call = negotiate_call(host).await;
    activate_call(&mut call).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (config, endpoint) = host.device(
        &host.owner.identity_id,
        "replace-new",
        &["stream.subscribe"],
    );
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("move-then-end", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(host, REPLACE_OPS).await;
    let mut target = Target::open(&config).await;
    let done = drive_move(&mut controller, &mut target, &command).await;
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    let mut moved = target.party();
    assert!(hears(&mut call.remote, &mut moved).await, "remote→moved");
    (call, moved)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_stops_cleanly_while_a_moved_device_is_still_connected() {
    let host = Host::start("EdDSA").await;
    let _connected = moved_call(&host).await;
    host.finish().await;
}

/// The server runs on. It keeps nothing of the moved device.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_leaves_nothing_behind_when_everyone_hangs_up() {
    let host = Host::start("EdDSA").await;
    let (call, moved) = moved_call(&host).await;
    let _ = tokio::join!(
        moved.client.shutdown(),
        call.remote.client.shutdown(),
        call.old.client.shutdown()
    );
    let until = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let left = host
            .server()
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .connections;
        if left == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "{left} connections stayed behind"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    host.finish().await;
}
