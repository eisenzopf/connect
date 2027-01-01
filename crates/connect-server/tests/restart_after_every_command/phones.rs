//! A call moves to a phone: refused, not answered, and answered. Keys are
//! pressed on both sides, and the phone hangs up.
use super::{replace_harness::*, sip_harness::*, telephone_shared::*, *};
use rvoip_sip_core::prelude::Method;

const TONES: &[&str] = &["dtmf.send", "dtmf.receive"];

fn watch(host: &Host, call: &replace_harness::Call) -> (Watch, Person) {
    let mut watch = Watch::new(&host.config, host.server());
    let owner = watch.person(host.server(), "the owner", &host.owner.identity_id);
    watch.reader("the other person", &call.remote_config.credential);
    watch.room(&call.cid);
    (watch, owner)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_every_command_of_a_phone() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = negotiate_call_for(&host, &[], TONES).await;
    activate_call(&mut call).await;
    let (mut w, owner) = watch(&host, &call);
    let cid = call.cid.clone();

    let (reader, _) = host.device(&host.owner.identity_id, "reader", &[]);
    let now = topology_revision(&reader, &cid).await;
    let late = replace_command("phone-too-late", &cid, now + 7, &route.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    assert!(controller.http.transition(late).await.is_err());
    w.did(
        &owner,
        &cid,
        "phone-too-late",
        "connection.replace to a phone, refused",
    )
    .await;

    // Cancelled while the phone rings.
    let mut first = start_transfer(&host, &call, &route, "phone-cancelled").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    w.did(
        &owner,
        &cid,
        "phone-cancelled",
        "connection.replace to a phone, dialled",
    )
    .await;
    cancel(&mut first.controller, &first.command, "cancel-phone").await;
    settle(&mut first.controller, &first.command).await;
    w.did(
        &owner,
        &cid,
        "phone-cancelled",
        "connection.replace to a phone, cancelled",
    )
    .await;

    let (_, phone) = transfer_to_phone(&host, &call, &route, "phone").await;
    w.did(&owner, &cid, "phone", "connection.replace to a phone, done")
        .await;

    let tone = |operation: &str| CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some(replace_harness::SESSION.into()),
        connection_id: Some(call.remote.connection.clone()),
        operation_id: Some(operation.into()),
        expected_revision: None,
    };
    let other = w.reader("the other person again", &call.remote_config.credential);
    let device = &mut call.remote.client;
    device
        .send_native_dtmf(tone("key"), "5", 100, "info")
        .await
        .unwrap();
    assert!(
        route
            .phone
            .wait_for(Method::Info, Duration::from_secs(2))
            .await
    );
    w.did(&other, &cid, "key", "dtmf.send, done").await;
    let mut wrong = tone("key-elsewhere");
    wrong.connection_id = Some("no-such-device".into());
    assert!(device
        .send_native_dtmf(wrong, "5", 100, "info")
        .await
        .is_err());
    w.did(&other, &cid, "key-elsewhere", "dtmf.send, refused")
        .await;
    route.phone.acknowledged_digit("7").await;
    w.did(&owner, &cid, "phone", "a key pressed on the phone")
        .await;

    route.phone.hang_up().await;
    wait_connection(&reader, &cid, &phone, "retired", Duration::from_secs(5)).await;
    w.did(&owner, &cid, "phone", "the phone hung up").await;
    drop(call);
    w.restarts(host.stop()).await;
}
