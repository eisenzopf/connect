//! Unanswered offer controls. All probes use the signed public client or
//! the same member's HTTP interface. Only the first callback is confirmed.
use super::*;

const OP: &str = "held-replay";
const CONNECTION: &str = "held-conn";
const STREAM: &str = "held-voice";

#[tokio::test]
async fn pending_offer_replay_preserves_the_callback_record_scope_and_fifo() {
    let mut r = room(guest_scope(), vec![]).await;
    // The guest acceptance is an independent signed response to the invite.
    // Account for it before asserting the FIFO order of offer replies.
    let acceptance = next_control(&mut r.host).await;
    assert_eq!(acceptance.kind(), "session.accept");
    let accepted = acceptance.original();
    assert_eq!(accepted["operation_id"], "offer-invite");
    assert_eq!(accepted["cid"], r.cid);
    assert_eq!(accepted["sid"], SESSION);
    assert_eq!(
        accepted["payload"]["by"],
        r.participants[&r.f.peer.identity_id]
    );
    assert!(accepted["in_reply_to"].is_string());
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
    // Hold a second signed physical reader on the same original. An HTTP
    // status loop would hide a lost wake or a rejected outbound signature.
    let mut observer = CanonicalClient::open(r.f.client.clone()).await.unwrap();
    let scope = CommandScope {
        conversation_id: Some(r.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(CONNECTION.into()),
        ..Default::default()
    };
    let pending =
        serde_json::to_value(observer.operation_get(OP, scope.clone()).await.unwrap()).unwrap();
    assert_eq!(pending["record_id"], before["record_id"]);
    assert_eq!(pending["state"], "preparing");
    confirm(&mut r.host, &first).await;
    let until = tokio::time::Instant::now() + Duration::from_secs(8);
    let revision = loop {
        let frame = tokio::time::timeout_at(until, observer.receive())
            .await
            .expect("signed operation wake before the original deadline")
            .unwrap();
        if frame.kind() != "operation.updated" {
            continue;
        }
        let raw = frame.original();
        assert!(raw.get("in_reply_to").is_none());
        assert_eq!(raw["operation_id"], OP);
        let hint = &raw["payload"];
        assert_eq!(hint["operation_id"], OP);
        assert_eq!(
            hint.as_object().unwrap().len(),
            3,
            "a notice must carry no result"
        );
        let revision = hint["revision"].as_u64().unwrap();
        assert!(revision >= before["revision"].as_u64().unwrap());
        match hint["state"].as_str() {
            Some("ready" | "committing") => continue,
            Some("completed") => break revision,
            other => panic!("unexpected operation state {other:?}"),
        }
    };
    let reread = serde_json::to_value(observer.operation_get(OP, scope).await.unwrap()).unwrap();
    assert_eq!(reread["record_id"], before["record_id"]);
    assert_eq!(reread["state"], "completed");
    assert_eq!(reread["revision"], revision);
    observer.close();
    let completed = operation_record(&r.f, &r.f.client.credential, &r.cid, OP)
        .await
        .unwrap();
    assert_eq!(completed["record_id"], before["record_id"]);
    assert_eq!(completed["state"], "completed");
    assert_eq!(completed["revision"], revision);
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
