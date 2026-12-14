//! Keep a real recipient waiting behind one signed frame while the next
//! declaration commits but its writer acknowledgement is lost.
use super::*;
use rvoip_uctp::v2::Payload;

const PREVIOUS: &str = "catalog-pcma";
const WITHDRAW: &str = "catalog-uncertain";

async fn receipt(d: &mut Delivery, id: &str, operation: &str) -> OperationUpdated {
    let update = next_control(&mut d.room.guest).await;
    let Payload::OperationUpdated(done) = update.payload() else {
        panic!(
            "expected the outcome for {operation}, got {}",
            update.kind()
        );
    };
    assert_eq!(done.operation_id.as_str(), operation);
    assert_eq!(done.expected_revision, Some(2));
    let ack = next_control(&mut d.room.guest).await;
    assert_eq!(ack.kind(), "ack");
    for frame in [&update, &ack] {
        let wire = frame.original();
        assert_eq!(wire["in_reply_to"], id);
        assert_eq!(wire["operation_id"], operation);
        assert_eq!(wire["connid"], "guest-conn");
        assert_eq!(wire["cid"], d.room.cid);
        assert_eq!(wire["sid"], SESSION);
    }
    done.clone()
}

async fn renegotiate(d: &mut Delivery, pcma: &Value) {
    let change = json!({
        "action":"codec-renegotiate",
        "streams":["guest-voice"],
        "codec_preferences":["pcma"]
    });
    let id = d
        .room
        .guest
        .send_value(
            "connection.update",
            change.clone(),
            scope(&d.room.cid, "replay-must-not-restore"),
        )
        .await
        .unwrap();
    let failed = receipt(d, &id, "replay-must-not-restore").await;
    assert_eq!(failed.state, OperationState::Failed);
    assert_eq!(failed.problem.as_ref().unwrap()["code"], "refused");
    d.media.check(&mut d.room, probes::Audio::Live, None).await;
    d.recipient.barrier().await;

    // Positive control on the same sender, listener, stream and credentials.
    // A genuinely new declaration enables the identical update.
    d.advertise("fresh-pcma", pcma).await;
    let hint = d.recipient.control().await;
    d.verify(&hint, pcma);
    let command = scope(&d.room.cid, "new-grant-can-restore");
    let id = d
        .room
        .guest
        .send_value("connection.update", change, command.clone())
        .await
        .unwrap();
    let offer = next_control(&mut d.room.guest).await;
    assert_eq!(offer.kind(), "connection.offer");
    let selected = &offer.original()["payload"]["substrate_setup"]["streams"][0];
    assert_eq!(selected["strm_id"], "guest-voice");
    assert_eq!(selected["codec"]["name"], "pcma");
    let mut answer = callback_answer(&offer);
    answer.capabilities = pcma.clone();
    d.room
        .guest
        .answer_connection_offer(&offer, answer, &command)
        .await
        .unwrap();
    let changed = receipt(d, &id, "new-grant-can-restore").await;
    assert_eq!(changed.state, OperationState::Completed);
    let result = changed.result.unwrap();
    assert_eq!(result["stream_revision"], 3);
    assert_eq!(result["resources_changed"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_ack_keeps_previous_hint_and_recovers_withdrawal_once_without_replay_restoration() {
    let mut grant = guest_scope();
    if !grant.operations.iter().any(|op| op == "connection.update") {
        grant.operations.push("connection.update".into());
    }
    let mut d = Delivery::with_grant(grant).await;
    let mut pcma = capabilities();
    pcma["audio_codecs"][0]["name"] = json!("pcma");
    let previous = d.advertise(PREVIOUS, &pcma).await;
    let probe = d
        .room
        .f
        .server
        .service
        .hold_catalog_ack_for_test(&d.room.guest_config.identity_id, WITHDRAW)
        .unwrap();
    let id = d
        .room
        .guest
        .send_value(
            "capability.advertise",
            json!({"by_participant":d.sender,"capabilities":{},"trigger":"network-adapt"}),
            scope(&d.room.cid, WITHDRAW),
        )
        .await
        .unwrap();
    let committed = tokio::time::timeout(Duration::from_secs(5), probe.committed())
        .await
        .expect("successful durable withdrawal");
    assert_eq!(probe.dispatches(), 1);
    assert_ne!(previous.record_id.as_ref().unwrap().as_str(), committed);
    d.joint_read();
    let initial = d.recipient.frame(Some(d.length)).await;
    d.verify(&initial, &d.descriptor);
    let prior = d.recipient.control().await;
    d.verify(&prior, &pcma);
    d.recipient.barrier().await;

    // Release only the fault. The writer reply is discarded. The owner must
    // recover the exact committed result before disclosing the withdrawal.
    probe.release();
    let done = receipt(&mut d, &id, WITHDRAW).await;
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(done.record_id.as_ref().unwrap().as_str(), committed);
    let result = done.result.as_ref().unwrap();
    assert_eq!(result["advertisement_record_id"], committed);
    assert_eq!(result["capabilities"], json!({}));
    let hint = d.recipient.control().await;
    d.verify(&hint, &json!({}));
    let current = d.advertise(WITHDRAW, &json!({})).await;
    assert_eq!(current.record_id, done.record_id);
    assert_eq!(current.result, done.result);
    let historical = d.advertise(PREVIOUS, &pcma).await;
    assert_eq!(historical.record_id, previous.record_id);
    assert_eq!(historical.result, previous.result);
    assert_eq!(probe.dispatches(), 1);
    d.recipient.barrier().await;
    renegotiate(&mut d, &pcma).await;
    assert_eq!(probe.dispatches(), 1);
    d.finish().await;
}
