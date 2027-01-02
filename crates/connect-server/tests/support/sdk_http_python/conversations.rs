//! Conversations: one page of the caller's conversations for one call.
use super::*;
use connect_protocol::conversations::ListQuery;

/// The same command over HTTP (POST /v2/commands), sent without the package.
async fn over_http(s: &Stage, query: Value) -> Value {
    let query: ListQuery = serde_json::from_value(query).unwrap();
    serde_json::to_value(s.control("member").await.list_conversations(query).await.unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_conversations_functions_match_http() {
    let mut s = Stage::start().await;
    let mut made = Vec::new();
    for name in ["python-list-one", "python-list-two", "python-list-three"] {
        made.push(s.conversation(name, &["peer"]).await);
    }
    // One call is one page: two of three, and a cursor for the rest.
    let query = json!({"filter":{},"limit":2});
    let first = s
        .call("member", "Client.conversations.list", json!({"query":query}))
        .await
        .unwrap();
    // The server seals the cursor anew for every answer, so the pages are
    // compared by what they list.
    assert_eq!(first["conversations"], over_http(&s, query).await["conversations"]);
    assert_eq!(first["conversations"].as_array().unwrap().len(), 2);
    let cursor = first["next_cursor"].as_str().expect("a further page").to_owned();
    // The caller follows the cursor; the package did not.
    let query = json!({"filter":{},"cursor":cursor,"limit":2});
    let second = s
        .call("member", "Client.conversations.list", json!({"query":query}))
        .await
        .unwrap();
    assert_eq!(second, over_http(&s, query).await);
    let mut seen: Vec<String> = first["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .chain(second["conversations"].as_array().unwrap())
        .map(|item| item["id"].as_str().unwrap().to_owned())
        .collect();
    seen.sort();
    made.sort();
    assert_eq!(seen, made);
    assert_eq!(second["next_cursor"], Value::Null);
    // Somebody outside sees none of them.
    let query = json!({"filter":{},"limit":10});
    let outside = s
        .call("outsider", "Client.conversations.list", json!({"query":query}))
        .await
        .unwrap();
    assert_eq!(outside["conversations"], json!([]));

    // Without the right: refused on both paths, with the public problem.
    let query = json!({"filter":{},"limit":2});
    let refusal = s
        .call("narrow", "Client.conversations.list", json!({"query":query}))
        .await
        .expect_err("a sign-in without conversation.list");
    assert_eq!(
        (refusal.kind.as_str(), refusal.certainty.as_str(), refusal.problem.clone()),
        ("authentication", "read-only", Some((403, "auth".to_owned(), "forbidden".to_owned())))
    );
    let asked: ListQuery = serde_json::from_value(query).unwrap();
    assert!(s.control("narrow").await.list_conversations(asked).await.is_err());
    // A cursor the server did not give is refused by the server.
    let refusal = s
        .call(
            "member",
            "Client.conversations.list",
            json!({"query":{"filter":{},"cursor":"not-a-cursor","limit":2}}),
        )
        .await
        .expect_err("a made-up cursor");
    assert_eq!(refusal.kind, "validation", "{refusal:?}");
    assert!(refusal.problem.is_some(), "{refusal:?}");
    // Wrong input: no filter, a field the command does not have, a limit that is no number.
    s.not_sent("Client.conversations.list", json!({"query":{"limit":2}})).await;
    s.not_sent("Client.conversations.list", json!({"query":{"filter":{},"page":2}})).await;
    s.not_sent("Client.conversations.list", json!({"query":{"filter":{},"limit":"two"}})).await;
    s.finish(&["Client.conversations.list"]).await;
}
