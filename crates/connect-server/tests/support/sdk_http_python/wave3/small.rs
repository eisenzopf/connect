//! Task access (group `tasks`) and transport discovery (group `directory`):
//! the wave 3 functions of the ordinary client, each on a server prepared
//! for it.
use super::*;
use connect_protocol::canonical_discovery;
use connect_protocol::tasks::{
    GrantDefinition, InvocationBinding, InvocationKind, TaskCommand, TaskDefinition, TaskOutcome,
    TaskPermission, TaskRequest, TaskScope,
};

const ISSUE: &str = "Client.tasks.issue_access";
const REVOKE: &str = "Client.tasks.revoke_access";
const DISCOVER: &str = "Client.discover_transports";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_task_access_functions_match_http() {
    let f = Fixture::with_membership_scope("EdDSA", 16, true).await;
    let me = f.client.identity_id.clone();
    let peer = f.peer.identity_id.clone();
    // The developer's credential may own tasks and grants; the ordinary one
    // of the same person may not.
    let owning = connect_server::cli::credentials::with_task_management(Scope::messaging(vec![peer.clone()]));
    let mut s = Stage::on(
        f,
        vec![("developer", me.clone(), owning), ("ordinary", me, everyone())],
        &[],
    )
    .await;
    let room = s.conversation("python-task-access-room", &["peer"]).await;
    let expires_at = chrono::Utc::now().timestamp() + 300;
    let store = s.f.server.store.clone();
    let owner = store.authenticate(s.credential("developer")).unwrap().credential_id;
    let TaskOutcome::Record(task) = store
        .execute_task(
            &owner,
            &TaskRequest::new(TaskCommand::Create {
                request_id: "py-task".into(),
                definition: TaskDefinition {
                    conversation_id: room.clone(),
                    scope: TaskScope {
                        operations: vec![TaskPermission::Inbox, TaskPermission::History],
                        recipients: vec![peer],
                        sms_enrollments: vec![],
                    },
                    expires_at,
                    initiating_event_id: None,
                },
            }),
        )
        .unwrap()
    else {
        panic!("task")
    };
    let definition = |external: &str| {
        serde_json::to_value(GrantDefinition {
            task_id: task.id.clone(),
            binding: InvocationBinding {
                kind: InvocationKind::Native,
                adapter: "python-adapter".into(),
                external_id: external.into(),
            },
            operations: vec![TaskPermission::Inbox],
            expires_at,
        })
        .unwrap()
    };
    let issue = |id: &str, definition: Value| json!({"operation_id":id,"input":{"definition":definition}});
    let secret = |value: &Value| vec![text(&value["data"]["bearer"])];

    // task.access.issue
    let issued = s
        .call_secret("developer", ISSUE, issue("py-grant", definition("py-binding")), secret)
        .await
        .unwrap();
    assert_eq!(issued["kind"], "issued");
    let grant = &issued["data"]["grant"];
    assert_eq!(grant["task_id"], task.id);
    assert_eq!(grant["binding"], definition("py-binding")["binding"]);
    assert_eq!(grant["operations"], definition("py-binding")["operations"]);
    assert_eq!(grant["expires_at"], expires_at);
    assert_eq!(grant["revoked"], false);
    let grant_id = text(&grant["id"]);
    // An exact repeat under the same id: the same grant and the same bearer.
    let again = s
        .call_secret("developer", ISSUE, issue("py-grant", definition("py-binding")), secret)
        .await
        .unwrap();
    assert_eq!(again, issued);
    refused(
        s.call("developer", ISSUE, issue("py-grant", definition("py-other-binding"))).await,
        409,
        "operation_conflict",
        "conflict",
        Some(("task-access.issue", "py-grant")),
    );
    refused(
        s.call("ordinary", ISSUE, issue("py-plain-grant", definition("py-plain-binding"))).await,
        403,
        "forbidden",
        "authentication",
        Some(("task-access.issue", "py-plain-grant")),
    );
    // The same refusal on the route itself over plain HTTP.
    let answer = s
        .http_route(
            "ordinary",
            "/v1/task-access",
            json!({"profile":connect_protocol::tasks::TASK_ACCESS_PROFILE,
                "command":{"action":"issue","request_id":"py-plain-grant-http","definition":definition("py-plain-binding-http")}}),
        )
        .await;
    as_plain_http(
        s.call("ordinary", ISSUE, issue("py-plain-grant-2", definition("py-plain-binding-2"))).await,
        answer,
        403,
        "forbidden",
    );
    let mut unknown = definition("py-unknown-binding");
    unknown["task_id"] = json!("tsk_00000000000000000000000000");
    refused(
        s.call("developer", ISSUE, issue("py-unknown", unknown)).await,
        403,
        "forbidden",
        "authentication",
        Some(("task-access.issue", "py-unknown")),
    );
    let mut empty = definition("py-empty-binding");
    empty["operations"] = json!([]);
    not_sent(s.call("developer", ISSUE, issue("py-empty", empty)).await);
    not_sent(s.call("developer", ISSUE, json!({"operation_id":"py-none","input":{}})).await);

    // task.access.revoke
    let revoke = |id: &str, grant: &str| json!({"operation_id":id,"input":{"grant_id":grant}});
    refused(
        s.call("ordinary", REVOKE, revoke("py-plain-revoke", &grant_id)).await,
        403,
        "forbidden",
        "authentication",
        Some(("task-access.revoke", "py-plain-revoke")),
    );
    refused(
        s.call("developer", REVOKE, revoke("py-revoke-unknown", "grt_00000000000000000000000000")).await,
        401,
        "authentication_failed",
        "authentication",
        Some(("task-access.revoke", "py-revoke-unknown")),
    );
    not_sent(s.call("developer", REVOKE, revoke("py-revoke-empty", "")).await);
    let revoked = s.call("developer", REVOKE, revoke("py-revoke", &grant_id)).await.unwrap();
    assert_eq!(revoked, json!({"kind":"revoked","data":{"grant_id":grant_id}}));
    // A grant is revoked once; the same call again answers the same.
    let again = s.call("developer", REVOKE, revoke("py-revoke", &grant_id)).await.unwrap();
    assert_eq!(again, revoked);
    s.finish(&[ISSUE, REVOKE]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires installed Python application consumer and explicit CONNECT_GATE6_PYTHON_APPLICATION=1"]
async fn python_sdk_transport_discovery_matches_http() {
    let mut f = Fixture::with_membership_scope("EdDSA", 16, true).await;
    f.config.bind = f.server.address;
    f.config.http_bind = f.server.http_address;
    f.config.websocket = Some(connect_server::canonical_websocket::CanonicalWebSocketConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        mount_path: "/connect/v2/websocket".into(),
        allowed_origins: vec!["https://app.example".into()],
        advertised_url: None,
    });
    f.server.shutdown().await.unwrap();
    f.server = RunningCanonicalServer::start(f.config.clone()).await.unwrap();
    let mut s = Stage::on(f, Vec::new(), &[]).await;
    let found = s.call("peer", DISCOVER, json!({})).await.unwrap();
    assert_eq!(found["profile"], "connect/2");
    assert_eq!(found["max_physical_peers"], s.f.config.limits.connections as u64);
    assert!(found["webtransport"].is_null());
    assert_eq!(found["websocket"]["url"].as_str().map(str::to_owned), s.f.server.websocket_url);
    assert_eq!(found["websocket"]["origin_required"], true);
    // The function answers what the route answers.
    let (direct, _) = s.http_bytes("peer", None, canonical_discovery::PATH).await.unwrap();
    assert_eq!(found, serde_json::from_slice::<Value>(&direct).unwrap());
    // Wrong input: no options; nothing is sent.
    not_sent(s.call("peer", DISCOVER, json!({"no_options":true})).await);
    // Without a valid sign-in: the route wants a current bearer.
    let admin = s.f.server.store.authenticate(&s.f.admin).unwrap();
    let mine = s.f.server.store.authenticate(s.credential("peer")).unwrap();
    s.f.server.store.revoke(&admin, &mine.credential_id).unwrap();
    refused(
        s.call("peer", DISCOVER, json!({})).await,
        401,
        "authentication_failed",
        "authentication",
        None,
    );
    s.forget("peer").await;
    s.finish(&[DISCOVER]).await;
}
