//! What a cancellation that has to reach somebody else's telephone writes.
//! The budgets are the journal paths (JRN) of docs/developer/validation/storage.html.
#![recursion_limit = "256"]
#![cfg(feature = "test-support")]
#![allow(clippy::unwrap_used, dead_code, unused_imports)]
#[path = "support/invite_peer.rs"]
mod invite_peer;
#[path = "behaviour/replace_harness.rs"]
mod replace_harness;
#[path = "behaviour/sip_harness.rs"]
mod sip_harness;
#[path = "behaviour/telephone_shared.rs"]
mod telephone_shared;
use replace_harness::*;
use rvoip_sip_core::prelude::Method;
use serde_json::json;
use sip_harness::*;
use std::{path::Path, time::Duration};
use telephone_shared::*;

#[path = "support/transaction_meter.rs"]
mod transaction_meter;
use transaction_meter::Meter;

/// The phone rings when the cancellation is asked for, so a CANCEL goes out.
/// That attempt is saved before, and its result after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancellation_that_reaches_a_ringing_phone_saves_its_attempt_first() {
    let mut meter = Meter::start().await;
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let call = establish_call(&host).await;
    meter.calibrate(&host.server().store);
    let mut transfer = start_transfer(&host, &call, &route, "cancel-ringing").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    meter
        .step("TX-018/JRN-046 cancel of a ringing phone", &[1, 2], async {
            cancel(&mut transfer.controller, &transfer.command, "cancel-it").await;
            assert_ne!(
                state_of(&settle(&mut transfer.controller, &transfer.command).await),
                "completed"
            );
            assert!(
                route
                    .phone
                    .wait_for(Method::Cancel, Duration::from_secs(5))
                    .await
            );
        })
        .await;
    meter
        .step("TX-018 replay of the cancellation", &[], async {
            cancel(&mut transfer.controller, &transfer.command, "cancel-it").await;
        })
        .await;
    assert_eq!(route.phone.calls(), 1);
    close(call).await;
    host.finish().await;
}

/// A server dies with much left open at once: a live call, a telephone that
/// rings and may be answered, a device that had not confirmed its offer, and an
/// invitation without an answer. The next start saves only what the death
/// proves, in one bounded series, and the one after that saves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_after_a_crash_with_mixed_work_saves_each_new_fact_once() {
    use connect_client::{
        canonical::CanonicalClient,
        session_control::{Action, Request},
    };
    let mut meter = Meter::start().await;
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(false).await).await;
    let call = establish_call(&host).await;
    meter.calibrate(&host.server().store);

    let asker = host.server().store.create_identity("asker").unwrap().id;
    let (config, _) = host.device(&asker, "asker", &[]);
    let mut asker = CanonicalClient::open(config).await.unwrap();
    let mut input = connect_client::conversations::CreateRequest::persistent(vec![host
        .peer
        .identity_id
        .clone()]);
    input.tenant_id = Some(TENANT.into());
    let room = asker
        .create_conversation("waiting-room", input)
        .await
        .unwrap();
    let invited = room
        .participants
        .iter()
        .find(|p| p.identity_id == host.peer.identity_id)
        .unwrap();
    asker
        .session_command(Request {
            operation_id: "waiting-invite".into(),
            conversation_id: room.id.clone(),
            session_id: "waiting-session".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![invited.participant_id.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();

    let (config, _) = host.device(&host.peer.identity_id, "half-joined", &["stream.subscribe"]);
    let mut half = CanonicalClient::open(config).await.unwrap();
    let answer = offer_audio(&mut half, &call.cid, "half-offer", "half-joined").await;
    assert_eq!(answer, Ok("connection.answer".into()));

    let transfer = start_transfer(&host, &call, &route, "uncertain").await;
    route.phone.wait_for_call(Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    // The files as the sudden death leaves them. A phone keeps its address, so
    // the old server must be gone before the next one may ring or listen.
    let mut image = host.config.clone();
    let (state, copy) = (
        image.database.parent().unwrap(),
        host.temp.path().join("image"),
    );
    let copied = std::process::Command::new("cp")
        .arg("-Rp")
        .args([state, copy.as_path()])
        .status();
    assert!(copied.unwrap().success());
    image.database = copy.join(image.database.file_name().unwrap());
    drop((asker, half));
    host.stop().await;
    let calls = route.phone.calls();

    meter.clear();
    let next = meter
        .step_opening(
            "TX-027/JRN-065+JRN-065+JRN-065+JRN-064 start after a crash with mixed open work",
            &[2, 2, 2, 1],
            &image.database,
            connect_server::canonical::RunningCanonicalServer::start(image.clone()),
        )
        .await
        .unwrap();
    next.shutdown().await.unwrap();
    let again = meter
        .step_opening(
            "TX-027/JRN-063 second start after mixed open work",
            &[],
            &image.database,
            connect_server::canonical::RunningCanonicalServer::start(image.clone()),
        )
        .await
        .unwrap();
    assert_eq!(route.phone.calls(), calls, "the start rang again");
    again.shutdown().await.unwrap();
    drop((transfer, call));
}

/// A call moves to a phone that answers, and the other person keys a tone to
/// it. A dial, a switch and a tone are each saved before they leave.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_to_a_phone_and_a_tone_to_it_save_each_attempt_first() {
    use connect_client::canonical::CommandScope;
    let mut meter = Meter::start().await;
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = negotiate_call_for(&host, &[], &["dtmf.send", "dtmf.receive"]).await;
    activate_call(&mut call).await;
    meter.calibrate(&host.server().store);
    tokio::time::sleep(Duration::from_secs(1)).await;
    meter.clear();
    // The login and the devices that ask for the move are no part of it.
    let (reader, _) = host.device(&host.owner.identity_id, "phone-reader", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("to-the-phone", &call.cid, revision, &route.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    // The phone's answer is saved together with the result. Then the old
    // device is out.
    let done = meter
        .step(
            "TX-009/JRN-067+JRN-027 move to a phone",
            &[1, 1, 1, 2, 2],
            async {
                controller.http.transition(command.clone()).await.unwrap();
                answer_and_confirm(&route.phone, &mut controller, &command).await
            },
        )
        .await;
    assert_eq!(state_of(&done), "completed");
    meter
        .step(
            "TX-009 replay of a move to a phone",
            &[],
            controller.http.transition(command.clone()),
        )
        .await
        .unwrap();
    meter.clear();
    // The attempt and the result each look up which phone the device moved to.
    for (case, appends, reads) in [
        ("TX-019/JRN-049 tone to one phone", &[1, 1, 1][..], 2),
        ("TX-019 replay of a tone", &[], 0),
    ] {
        let scope = CommandScope {
            conversation_id: Some(call.cid.clone()),
            session_id: Some(SESSION.into()),
            connection_id: Some(REMOTE.into()),
            operation_id: Some("one-tone".into()),
            expected_revision: None,
        };
        let sent = meter
            .step_reading(case, appends, reads, async {
                let sent = call
                    .remote
                    .client
                    .send_native_dtmf(scope, "5", 100, "info")
                    .await;
                tokio::time::sleep(Duration::from_millis(800)).await;
                sent
            })
            .await;
        assert!(sent.is_ok(), "{case}");
    }
}
