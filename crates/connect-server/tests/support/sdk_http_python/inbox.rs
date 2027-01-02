//! Inbox: one page of what arrived for the signed-in person.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_inbox_functions_match_http() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-inbox-room", &["peer"]).await;
    let message = s.message("peer", &cid, "py-inbox-one", "for the inbox").await;
    let read = |cursor: Value, limit: i64, wait: i64| {
        (
            json!({"input":{"cursor":cursor,"limit":limit,"wait_ms":wait}}),
            json!({"op":"inbox","cursor":cursor,"limit":limit,"wait_ms":wait}),
        )
    };
    let (arguments, operation) = read(Value::Null, 50, 0);
    let page = s
        .reads_as_http("member", "Client.inbox.read", arguments, operation, "inbox")
        .await;
    let events = page["events"].as_array().unwrap();
    assert!(
        events.iter().any(|event| event["conversation_id"] == cid.as_str()
            && event["message"]["id"] == message.as_str()
            && event["message"]["body"] == "for the inbox"),
        "{page}"
    );
    // One call is one page: the caller follows the cursor.
    let cursor = page["cursor"].clone();
    assert!(cursor.is_string());
    let (arguments, operation) = read(cursor.clone(), 50, 0);
    let rest = s
        .reads_as_http("member", "Client.inbox.read", arguments, operation, "inbox")
        .await;
    assert_eq!(rest["events"], json!([]));
    // The server holds the request for the wait and answers an empty page.
    let started = std::time::Instant::now();
    let (arguments, _) = read(cursor.clone(), 50, 700);
    let waited = s.call("member", "Client.inbox.read", arguments).await.unwrap();
    assert_eq!(waited["events"], json!([]));
    assert!(started.elapsed() >= Duration::from_millis(600), "the wait is the server's");
    let (arguments, operation) = read(Value::Null, 50, 0);
    let refusal = s
        .refused_as_http("narrow", "Client.inbox.read", arguments, operation, "forbidden")
        .await;
    assert_eq!(refusal.kind, "authentication");
    let (arguments, operation) = read(json!("not-a-cursor"), 50, 0);
    s.refused_as_http("member", "Client.inbox.read", arguments, operation, "invalid-request")
        .await;
    let (arguments, _) = read(Value::Null, 50, i64::from(u32::MAX) + 1);
    s.not_sent("Client.inbox.read", arguments).await;
    s.finish(&["Client.inbox.read"]).await;
}
