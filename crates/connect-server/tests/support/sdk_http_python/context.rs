//! Context: what a conversation holds for an assistant, and its deliveries.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_context_functions_match_http() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-context-room", &["peer"]).await;
    s.message("peer", &cid, "py-context-one", "first line").await;
    s.message("member", &cid, "py-context-two", "second line").await;

    // view
    let view = |limit: i64| {
        (
            json!({"conversation_id":cid,"limit":limit}),
            json!({"op":"context_view","conversation_id":cid,"limit":limit}),
        )
    };
    let (arguments, operation) = view(10);
    let seen = s
        .reads_as_http("member", "Conversation.context.view", arguments, operation, "context_view")
        .await;
    let bodies: Vec<&str> = seen["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["body"].as_str())
        .collect();
    assert!(bodies.contains(&"first line") && bodies.contains(&"second line"), "{seen}");
    let (arguments, operation) = view(1);
    let short = s
        .reads_as_http("member", "Conversation.context.view", arguments, operation, "context_view")
        .await;
    assert_eq!(short["items"].as_array().unwrap().len(), 1);
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = view(10);
        s.refused_as_http(who, "Conversation.context.view", arguments, operation, "forbidden")
            .await;
    }
    let (arguments, operation) = view(0);
    s.refused_as_http("member", "Conversation.context.view", arguments, operation, "invalid-request")
        .await;
    let (arguments, _) = view(-1);
    s.not_sent("Conversation.context.view", arguments).await;

    // deliveries
    let deliveries = |limit: i64| {
        (
            json!({"conversation_id":cid,"input":{"limit":limit}}),
            json!({"op":"context_deliveries","conversation_id":cid,"before":null,"limit":limit}),
        )
    };
    let (arguments, operation) = deliveries(10);
    let page = s
        .reads_as_http("member", "Conversation.context.deliveries", arguments, operation, "context_deliveries")
        .await;
    assert!(page["deliveries"].is_array() && page.get("next").is_some(), "{page}");
    for who in ["narrow", "outsider"] {
        let (arguments, operation) = deliveries(10);
        s.refused_as_http(who, "Conversation.context.deliveries", arguments, operation, "forbidden")
            .await;
    }
    let (arguments, operation) = deliveries(0);
    s.refused_as_http("member", "Conversation.context.deliveries", arguments, operation, "invalid-request")
        .await;
    s.not_sent(
        "Conversation.context.deliveries",
        json!({"conversation_id":cid,"input":{"limit":10,"after":"x"}}),
    )
    .await;
    s.finish(&["Conversation.context.view", "Conversation.context.deliveries"]).await;
}
