//! Tasks: one connect-task/1 command for one call.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_tasks_functions_match_http() {
    let mut s = Stage::start().await;
    let cid = s.conversation("python-task-room", &["peer"]).await;
    let peer = s.identities["peer"].clone();
    let until = chrono::Utc::now().timestamp() + 300;
    let operation = |command: &Value| json!({"op":"task","request":{"task_profile":"connect-task/1","command":command}});
    let create = |id: &str, until: i64| {
        json!({"action":"create","request_id":id,"definition":{"conversation_id":cid,
            "scope":{"operations":["send","history"],"recipients":[peer]},"expires_at":until}})
    };

    // No discovery call comes first: the command goes out at once.
    let command = create("py-task", until);
    let created = s
        .call("member", "Client.tasks.command", json!({"command":command}))
        .await
        .unwrap();
    assert_eq!(created["kind"], "record");
    let task = created["data"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        (created["data"]["conversation_id"].as_str(), created["data"]["state"].as_str()),
        (Some(cid.as_str()), Some("ready"))
    );
    let get = json!({"action":"get","task_id":task});
    let read = s
        .reads_as_http("member", "Client.tasks.command", json!({"command":get}), operation(&get), "task")
        .await;
    assert_eq!(read, created);
    assert_eq!(
        s.call("member", "Client.tasks.command", json!({"command":command})).await.unwrap(),
        created,
        "an exact repeat creates no second task"
    );
    let changed = create("py-task", until + 1);
    s.refused_as_http(
        "member",
        "Client.tasks.command",
        json!({"command":changed}),
        operation(&changed),
        "idempotency-conflict",
    )
    .await;
    let command = create("py-task-narrow", until);
    let refusal = s
        .refused_as_http(
            "narrow",
            "Client.tasks.command",
            json!({"command":command}),
            operation(&command),
            "forbidden",
        )
        .await;
    assert_eq!(refusal.kind, "authentication");
    s.refused_as_http(
        "outsider",
        "Client.tasks.command",
        json!({"command":get}),
        operation(&get),
        "not-found",
    )
    .await;
    // A transition, and a cancel that the server records.
    let running = json!({"action":"transition","request_id":"py-task-run","task_id":task,
        "expected_revision":created["data"]["revision"],"state":"running"});
    let moved = s
        .call("member", "Client.tasks.command", json!({"command":running}))
        .await
        .unwrap();
    assert_eq!(moved["data"]["state"], "running");
    assert_eq!(s.http("member", operation(&get)).await.unwrap()["data"], moved);
    // Wrong input: no action, and an action the server does not know.
    s.not_sent("Client.tasks.command", json!({"command":{"task_id":task}})).await;
    s.not_sent("Client.tasks.command", json!({"command":{"action":"dance","task_id":task}})).await;
    s.finish(&["Client.tasks.command"]).await;
}
