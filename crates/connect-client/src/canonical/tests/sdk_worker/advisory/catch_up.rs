//! A transient hint must not consume a typed historical projection or the
//! cursor-bearing fact from the current signed subscription.
use super::*;

pub(super) async fn emit(
    request: Envelope,
    writer: &mut quinn::SendStream,
    signer: &Sig9421Signer,
) {
    assert_eq!(request.kind(), "conversation.subscribe");
    assert_eq!(request.scope(Scope::Conversation), Some("conv_one"));
    assert_eq!(request.original()["payload"]["after"], "cursor-before");
    assert_eq!(request.original()["payload"]["live"], false);
    let hint = notice(5);
    assert_eq!(hint["type"], "session.started");
    let started =
        chrono::DateTime::parse_from_rfc3339(hint["payload"]["started_at"].as_str().unwrap())
            .unwrap()
            .timestamp();
    let mut repeat = envelope("session.started", hint["payload"].clone());
    repeat["cid"] = hint["cid"].clone();
    repeat["sid"] = hint["sid"].clone();
    repeat["in_reply_to"] = json!(request.id());
    let mut body = hint["payload"].clone();
    body["started_at"] = json!(started);
    body["session"] = json!({"id":"session_one","conversation_id":"conv_one","state":"active","media":["audio"],
       "intent":null,"capabilities_offer":null,"codec_preferences":[],"is_main":false,
       "revision":2,"topology_revision":1,"created_at":started-1,"updated_at":started,"ended_reason":null});
    let fact = json!({
        "event_id":"started-original","cursor":"cursor-after","kind":"session_started","revision":2,
        "conversation_id":"conv_one","session_id":"session_one","connection_id":null,"participant_id":null,"operation_id":null,
        "source":{"kind":"connect-journal","correlation_id":"session_one"},"observed_at":started,
        "audience":[{"participant_id":"part_source","membership_epoch":3}],
        "data":{"kind":"session_started","data":body}
    });
    let mut event = envelope(
        "conversation.event",
        json!({"event_id":fact["event_id"],"cursor":fact["cursor"],
        "kind":fact["kind"],"revision":fact["revision"],"data":fact}),
    );
    event["cid"] = json!("conv_one");
    event["sid"] = json!("session_one");
    event["in_reply_to"] = json!(request.id());
    signed(writer, signer, hint).await;
    signed(writer, signer, repeat).await;
    signed(writer, signer, event).await;
    write(writer,signer,&request,"ack",json!({"details":{"cursor":"cursor-after","live":false,"resync_required":false,"has_more":false}})).await;
}

#[tokio::test]
async fn finite_replay_preserves_the_correlated_start_hint_and_its_journal_cursor() {
    let (peer, host, _) = controlled(Fault::SdkWorker(Traffic::Notices(Sequence::CatchUp))).await;
    let client = Client::from_authenticated_peer(peer, "tenant".parse().unwrap()).unwrap();
    let raw = client.raw();
    let mut request = envelope(
        "conversation.subscribe",
        json!({"after":"cursor-before","live":false,"limit":1}),
    );
    request["cid"] = json!("conv_one");
    let received = raw
        .request(raw.validate(request).unwrap(), options())
        .await
        .unwrap();
    let [hint, event, ack] = received.as_slice() else {
        panic!("expected historical hint, fact and ACK");
    };
    assert_eq!(hint.kind(), "session.started");
    assert_eq!(event.kind(), "conversation.event");
    assert_eq!(ack.kind(), "ack");
    let (hint, event, ack) = (hint.to_json(), event.to_json(), ack.to_json());
    let reply = ack["in_reply_to"].as_str().unwrap();
    assert_eq!(hint["in_reply_to"], reply);
    assert_eq!(event["in_reply_to"], reply);
    let fact = &event["payload"]["data"];
    assert_eq!(fact["event_id"], "started-original");
    assert_eq!(fact["cursor"], "cursor-after");
    assert_eq!(fact["cursor"], ack["payload"]["details"]["cursor"]);
    assert_eq!(
        fact["audience"],
        json!([{"participant_id":"part_source","membership_epoch":3}])
    );
    assert_eq!(fact["session_id"], hint["sid"]);
    assert_eq!(fact["conversation_id"], hint["cid"]);
    assert_eq!(
        fact["data"]["data"]["active_connections"],
        hint["payload"]["active_connections"]
    );
    client.close(options()).await.unwrap();
    join(host).await;
}
