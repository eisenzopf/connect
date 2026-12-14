//! Unanswered offer controls. All probes use the signed public client or
//! the same member's HTTP interface. Only the first callback is confirmed.
use super::*;

const OP: &str = "held-replay";
const CONNECTION: &str = "held-conn";
const STREAM: &str = "held-voice";

#[tokio::test]
async fn pending_offer_replay_preserves_the_callback_record_scope_and_fifo() {
    let mut r = room(guest_scope(), vec![]).await;
    let first = begin_offer(&mut r.host, &r.cid, CONNECTION, OP, STREAM).await;
    let before = operation_record(&r.f, &r.f.client.credential, &r.cid, OP)
        .await
        .unwrap();
    assert_eq!(before["state"], "preparing");
    assert!(before["record_id"]
        .as_str()
        .is_some_and(|id| !id.is_empty()));

    // Changed normalized intent must conflict even with identical scopes.
    let changed = send_offer(&mut r.host, &r.cid, CONNECTION, OP, "changed-voice").await;
    let wrong = send_offer(&mut r.host, &r.cid, "different-conn", OP, STREAM).await;
    let one = send_offer(&mut r.host, &r.cid, CONNECTION, OP, STREAM).await;
    let two = send_offer(&mut r.host, &r.cid, CONNECTION, OP, STREAM).await;
    let conflict = next_control(&mut r.host).await;
    assert_eq!(conflict.kind(), "error");
    assert_eq!(conflict.original()["in_reply_to"], changed);
    assert_eq!(conflict.original()["payload"]["code"], 409);
    assert_eq!(
        conflict.original()["payload"]["reason"],
        "operation_conflict"
    );
    let denied = next_control(&mut r.host).await;
    assert_eq!(denied.kind(), "error");
    assert_eq!(denied.original()["in_reply_to"], wrong);
    assert!(denied.original()["payload"].get("record_id").is_none());
    assert_ne!(one, two);
    for id in [one, two] {
        assert_ne!(id, first.request_id);
        let status = next_control(&mut r.host).await;
        assert_eq!(status.kind(), "operation.updated");
        assert_eq!(status.original()["in_reply_to"], id);
        for field in [
            "state",
            "revision",
            "operation_id",
            "record_id",
            "expected_revision",
            "command_type",
        ] {
            assert_eq!(
                status.original()["payload"][field],
                before[field],
                "{field}"
            );
        }
        let ack = next_control(&mut r.host).await;
        assert_eq!(ack.kind(), "ack");
        assert_eq!(ack.original()["in_reply_to"], id);
    }
    let original = operation_record(&r.f, &r.f.client.credential, &r.cid, OP)
        .await
        .unwrap();
    assert_eq!(original, before);
    confirm(&mut r.host, &first).await;
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        OP,
        OperationState::Completed,
    )
    .await;
    let completed = operation_record(&r.f, &r.f.client.credential, &r.cid, OP)
        .await
        .unwrap();
    assert_eq!(completed["record_id"], before["record_id"]);
    let all = connections(&r.f, &r.f.client.credential, &r.cid).await;
    assert_eq!(all.len(), 1);
    assert_eq!(all[CONNECTION], "ready");
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn pending_offer_replay_cannot_return_a_preparation_after_cancel() {
    let mut r = room(guest_scope(), vec![]).await;
    // The guest owns this offer and has operation.cancel. The native host
    // fixture deliberately lacks that permission.
    let first = begin_offer(&mut r.guest, &r.cid, CONNECTION, OP, STREAM).await;
    let before = operation_record(&r.f, &r.guest_config.credential, &r.cid, OP)
        .await
        .unwrap();
    let mut canceller = http(&r.f, &r.guest_config.credential).await;
    canceller
        .request(
            payload(
                "operation.cancel",
                json!({"operation_id":OP,"reason":"withdraw"}),
            ),
            CommandScope {
                conversation_id: Some(r.cid.clone()),
                session_id: Some(SESSION.into()),
                connection_id: Some(CONNECTION.into()),
                operation_id: Some("withdraw-offer".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .ack()
        .unwrap();
    let retry = send_offer(&mut r.guest, &r.cid, CONNECTION, OP, STREAM).await;
    let refused = next_control(&mut r.guest).await;
    assert_eq!(refused.kind(), "error");
    assert_eq!(refused.original()["in_reply_to"], retry);
    assert!(refused.original()["payload"].get("record_id").is_none());
    confirm(&mut r.guest, &first).await;
    wait_connection(
        &r.f,
        &r.guest_config.credential,
        &r.cid,
        CONNECTION,
        "retired",
    )
    .await;
    let decision = operation_record(&r.f, &r.guest_config.credential, &r.cid, OP)
        .await
        .unwrap();
    assert_eq!(decision["record_id"], before["record_id"]);
    assert_eq!(decision["state"], "cancelled");
    let all = connections(&r.f, &r.guest_config.credential, &r.cid).await;
    assert_eq!(all.len(), 1);
    assert_eq!(all[CONNECTION], "retired");
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}
