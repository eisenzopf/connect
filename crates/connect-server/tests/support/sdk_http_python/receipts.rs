//! Receipts: say that a message arrived, and read or set what one reports.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_receipts_functions_match_http() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-receipt-room", &["peer"]).await;
    let first = s.message("peer", &cid, "py-receipt-one", "first line").await;
    let second = s.message("peer", &cid, "py-receipt-two", "second line").await;

    // report_delivered
    let delivered = |id: &str, message: &str| {
        (
            json!({"conversation_id":cid,"operation_id":id,"message_id":message}),
            json!({"op":"message_receipt","request_id":id,"conversation_id":cid,"message_id":message,"state":"delivered"}),
        )
    };
    let (arguments, operation) = delivered("py-delivered", &first);
    let told = s
        .call("member", "Conversation.report_delivered", arguments.clone())
        .await
        .unwrap();
    assert_eq!(
        (told["conversation_id"].as_str(), told["message_id"].as_str()),
        (Some(cid.as_str()), Some(first.as_str()))
    );
    // The same request over HTTP is the same repeat, and so is the same call.
    assert_eq!(s.http("member", operation).await.unwrap()["data"], told);
    assert_eq!(
        s.call("member", "Conversation.report_delivered", arguments).await.unwrap(),
        told
    );
    let (changed, operation) = delivered("py-delivered", &second);
    s.refused_as_http("member", "Conversation.report_delivered", changed, operation, "conflict")
        .await;
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = delivered(&format!("py-delivered-{who}"), &second);
        s.refused_as_http(who, "Conversation.report_delivered", arguments, operation, "forbidden")
            .await;
    }
    let (arguments, operation) = delivered("py-delivered-none", "msg_none");
    s.refused_as_http("member", "Conversation.report_delivered", arguments, operation, "forbidden")
        .await;
    let (mut wrong, _) = delivered("py-delivered-wrong", &second);
    wrong["message_id"] = json!("");
    s.not_sent("Conversation.report_delivered", wrong).await;

    // receipt_preferences.get
    let get = json!({"op":"receipt_preferences_get","conversation_id":cid});
    let before = s
        .reads_as_http(
            "member",
            "Conversation.receipt_preferences.get",
            json!({"conversation_id":cid}),
            get.clone(),
            "receipt_preferences",
        )
        .await;
    assert_eq!((before["delivery"].as_bool(), before["read"].as_bool()), (Some(true), Some(false)));
    for who in ["narrow", "outsider"] {
        s.refused_as_http(
            who,
            "Conversation.receipt_preferences.get",
            json!({"conversation_id":cid}),
            get.clone(),
            "forbidden",
        )
        .await;
    }
    s.not_sent("Conversation.receipt_preferences.get", json!({"conversation_id":cid,"no_options":true}))
        .await;

    // receipt_preferences.set
    let set = |id: &str, delivery: bool, read: bool| {
        (
            json!({"conversation_id":cid,"operation_id":id,"input":{"delivery":delivery,"read":read}}),
            json!({"op":"receipt_preferences_set","request_id":id,"conversation_id":cid,"delivery":delivery,"read":read}),
        )
    };
    let (arguments, _) = set("py-preferences", false, true);
    let stored = s
        .call("member", "Conversation.receipt_preferences.set", arguments.clone())
        .await
        .unwrap();
    assert_eq!((stored["delivery"].as_bool(), stored["read"].as_bool()), (Some(false), Some(true)));
    assert_eq!(s.http("member", get.clone()).await.unwrap()["data"], stored);
    assert_eq!(
        s.call("member", "Conversation.receipt_preferences.set", arguments).await.unwrap(),
        stored
    );
    let (changed, operation) = set("py-preferences", true, true);
    s.refused_as_http("member", "Conversation.receipt_preferences.set", changed, operation, "conflict")
        .await;
    assert_eq!(s.http("member", get.clone()).await.unwrap()["data"], stored);
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = set(&format!("py-preferences-{who}"), true, true);
        s.refused_as_http(who, "Conversation.receipt_preferences.set", arguments, operation, "forbidden")
            .await;
    }
    let (mut wrong, _) = set("py-preferences-wrong", true, true);
    wrong["input"]["read"] = json!("yes");
    s.not_sent("Conversation.receipt_preferences.set", wrong).await;
    assert_eq!(s.http("member", get).await.unwrap()["data"], stored);
    s.finish(&[
        "Conversation.report_delivered",
        "Conversation.receipt_preferences.get",
        "Conversation.receipt_preferences.set",
    ])
    .await;
}
