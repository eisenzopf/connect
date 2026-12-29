//! A task of the fixture's client with one local grant, and a tool client for
//! it, on the tool listener of the server that `connect serve` starts.
use super::*;
use connect_protocol::{
    tasks::{
        GrantDefinition, InvocationBinding, InvocationKind, TaskAccessCommand, TaskAccessOutcome,
        TaskAccessRequest, TaskOutcome, TaskPermission,
    },
    Operation, Outcome,
};
use rmcp::{
    model::{CallToolRequestParams, CallToolResult, ClientConfig as McpClientConfig},
    service::RunningService,
    transport::{
        streamable_http_client::StreamableHttpClientTransportConfig, StreamableHttpClientTransport,
    },
    RoleClient, ServiceExt,
};
pub(crate) type ToolClient = RunningService<RoleClient, McpClientConfig>;
pub(crate) async fn tool_client(address: std::net::SocketAddr, token: &str) -> ToolClient {
    let http = tokio::task::spawn_blocking(|| {
        reqwest_mcp::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap()
    })
    .await
    .unwrap();
    McpClientConfig::default()
        .serve(StreamableHttpClientTransport::with_client(
            http,
            StreamableHttpClientTransportConfig::with_uri(format!("http://{address}/mcp"))
                .auth_header(token),
        ))
        .await
        .unwrap()
}
pub(crate) async fn tool(client: &ToolClient, name: &str, input: Value) -> CallToolResult {
    client
        .call_tool(
            CallToolRequestParams::new(name.to_owned())
                .with_arguments(input.as_object().unwrap().clone()),
        )
        .await
        .unwrap()
}

/// A task of `f.client` in a new conversation with `f.peer`, and one local
/// grant for it with exactly `operations`.
pub(crate) async fn granted_task(
    f: &Fixture,
    operations: &[&str],
) -> (String, String, String, String) {
    let (cid, task, secret, owner, _grant) = granted_task_and_grant(f, operations).await;
    (cid, task, secret, owner)
}
/// The same, and the grant's ID for its owner to revoke.
pub(crate) async fn granted_task_and_grant(
    f: &Fixture,
    operations: &[&str],
) -> (String, String, String, String, String) {
    let owner = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let address = f.server.mcp_address.unwrap();
    let identity = tool_client(address, &owner.token).await;
    let created = created(
        tool(
            &identity,
            "connect_conversation_create",
            json!({"operation_id":"task-tools-room","payload":{"tenant_id":"tnt_default",
            "policy":"persistent","initial_participants":[
                {"identity_id":f.peer.identity_id,"role":"participant"}]}}),
        )
        .await,
    );
    identity.cancel().await.unwrap();
    let cid = created["data"]["envelopes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "ack")
        .unwrap()["payload"]["details"]["conversation"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let expires = chrono::Utc::now().timestamp() + 300;
    let access = f
        .server
        .service
        .authenticate_identity(owner.token.clone())
        .await
        .unwrap();
    let create: Operation = serde_json::from_value(json!({"op":"task","request":{
        "task_profile":"connect-task/1","command":{"action":"create","request_id":"task-tools-task",
        "definition":{"conversation_id":cid,"scope":{"operations":operations,
        "recipients":[f.peer.identity_id]},"expires_at":expires}}}}))
    .unwrap();
    let Outcome::Task(task) = f
        .server
        .service
        .execute_identity(access, create)
        .await
        .unwrap()
    else {
        panic!("task")
    };
    let TaskOutcome::Record(task) = *task else {
        panic!("record")
    };
    let permissions: Vec<TaskPermission> = serde_json::from_value(json!(operations)).unwrap();
    let TaskAccessOutcome::Issued(grant) = f
        .server
        .service
        .execute_task_access(
            owner.id.clone(),
            TaskAccessRequest::new(TaskAccessCommand::Issue {
                request_id: "task-tools-grant".into(),
                definition: GrantDefinition {
                    task_id: task.id.clone(),
                    binding: InvocationBinding {
                        kind: InvocationKind::Native,
                        adapter: "native".into(),
                        external_id: "task-tools-origin".into(),
                    },
                    operations: permissions,
                    expires_at: expires,
                },
            }),
        )
        .await
        .unwrap()
    else {
        panic!("issued")
    };
    (
        cid,
        task.id,
        grant.expose_secret().to_owned(),
        owner.id,
        grant.grant.id.clone(),
    )
}

fn created(result: CallToolResult) -> Value {
    assert_ne!(
        result.is_error,
        Some(true),
        "{:?}",
        result.structured_content
    );
    result.structured_content.unwrap()
}
