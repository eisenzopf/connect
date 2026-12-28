//! Task tools on the tool listener of the server that `connect serve` starts:
//! one effect per request, files, recall, waiting, and what every schema refuses.
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig},
    ClientConfig,
};
use connect_protocol::provisioning::*;
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;
#[path = "support/canonical_mcp/task_grant.rs"]
mod task_grant;
use rmcp::model::{CallToolRequestParams, CallToolResult};
use sha2::{Digest, Sha256};
use std::time::Instant;
use task_grant::{granted_task, granted_task_and_grant, tool, tool_client};

/// Every permission of a task except the two older kinds of call, which this
/// server performs for nobody and therefore neither lists nor accepts.
const PERMISSIONS: &[&str] = &[
    "resolve",
    "capabilities",
    "send",
    "history",
    "context_view",
    "context_deliveries",
    "inbox",
    "request_status",
    "artifact_begin",
    "artifact_append",
    "artifact_finish",
    "artifact_get",
    "artifact_delete",
    "session_invite",
    "session_accept",
    "session_reject",
    "session_cancel",
    "session_end",
    "session_get",
    "call_start",
    "call_status",
    "call_end",
    "sip_dial",
    "sip_status",
    "sip_end",
    "task_cancel",
];
fn success(result: CallToolResult) -> Value {
    assert_ne!(
        result.is_error,
        Some(true),
        "tool returned a business error: {:?}",
        result.structured_content
    );
    result.structured_content.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_tools_share_one_effect_artifact_sources_and_pending_journal_handle() {
    let f = Fixture::with_configured_mcp("EdDSA", &[]).await;
    let (_cid, task, secret, owner, grant) = granted_task_and_grant(&f, PERMISSIONS).await;
    let client = tool_client(f.server.mcp_address.unwrap(), &secret).await;
    let send = json!({"request_id":"send-once","step_id":"draft","message": connect_protocol::messages::MessageDraft::text_all(("Please review the exact blue draft.").to_string())});
    let accepted = tool(&client, "connect_send", send.clone()).await;
    assert_ne!(
        accepted.is_error,
        Some(true),
        "{:?}",
        accepted.structured_content
    );
    let accepted = accepted.structured_content.unwrap();
    assert_eq!(
        tool(&client, "connect_send", send.clone())
            .await
            .structured_content
            .unwrap(),
        accepted
    );
    let mut changed = send.clone();
    changed["message"]["body"] = json!("different intent");
    let rejected = tool(&client, "connect_send", changed).await;
    assert_eq!(rejected.is_error, Some(true));
    assert_eq!(
        rejected.structured_content.unwrap()["code"],
        "request-conflict"
    );
    // Read back through the task's own history tool: one message, the first.
    let history = success(
        tool(
            &client,
            "connect_history",
            json!({"request_id":"read-back","step_id":"read-back","limit":100}),
        )
        .await,
    );
    let text = serde_json::to_string(&history).unwrap();
    assert_eq!(
        text.matches("exact blue draft").count(),
        1,
        "matching retries duplicated a message: {text}"
    );
    assert!(!text.contains("different intent"));
    let bytes = b"blue draft";
    let sha256 = hex::encode(Sha256::digest(bytes));
    let artifact = success(tool(&client, "connect_artifact_begin", json!({"to":"all","request_id":"file-begin","step_id":"file","name":"draft.txt","media_type":"text/plain","size":bytes.len(),"sha256":sha256})).await);
    let id = artifact["data"]["outcome"]["data"]["id"].as_str().unwrap();
    use base64::Engine;
    let base64 = base64::engine::general_purpose::STANDARD.encode(bytes);
    success(tool(&client, "connect_artifact_append", json!({"request_id":"file-append","step_id":"file","artifact_id":id,"offset":0,"data":base64})).await);
    success(
        tool(
            &client,
            "connect_artifact_finish",
            json!({"request_id":"file-finish","step_id":"file","artifact_id":id}),
        )
        .await,
    );
    let retrieved = success(tool(&client, "connect_artifact_get", json!({"request_id":"file-get","step_id":"file-read","artifact_id":id,"offset":0,"limit":32768})).await);
    assert_eq!(retrieved["data"]["outcome"]["data"]["data"], base64);
    let recalled = success(tool(&client, "connect_recall", json!({"limit":100})).await);
    assert!(recalled["data"]["sources"]
        .as_array()
        .unwrap()
        .iter()
        .any(|source| source["body"]
            .as_str()
            .is_some_and(|s| s.contains("exact blue draft"))));
    let inbox = success(
        tool(
            &client,
            "connect_task_wait",
            json!({"limit":100,"wait_ms":0}),
        )
        .await,
    );
    let cursor = inbox["data"]["next"].clone();
    let effect_id = inbox["data"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|event| {
            (event["data"]["kind"] == "effect").then(|| event["data"]["data"]["id"].clone())
        })
        .unwrap();
    assert_eq!(
        success(
            tool(
                &client,
                "connect_effect_status",
                json!({"effect_id":effect_id})
            )
            .await
        )["kind"],
        "effect"
    );
    let started = Instant::now();
    let pending = tool(
        &client,
        "connect_task_wait",
        json!({"after":cursor,"limit":100,"wait_ms":100}),
    )
    .await;
    assert_ne!(pending.is_error, Some(true));
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(started.elapsed() >= Duration::from_millis(90));
    let content = serde_json::to_string(&pending.content).unwrap();
    assert!(content.contains(&format!("Pending handle: {task}")));
    assert!(!content.contains(&secret));
    let meta = pending.meta.unwrap();
    assert_eq!(meta["connect"]["task_id"], task);
    assert_eq!(meta["connect"]["pending"], true);
    assert_eq!(
        pending.structured_content.unwrap()["data"]["events"],
        json!([])
    );
    // This server dials no call of the older kind: the name is unknown here,
    // and nothing is created in its place.
    assert!(client
        .call_tool(
            CallToolRequestParams::new("connect_call_start").with_arguments(
                json!({"request_id":"no-route","step_id":"voice","route_id":"absent","destination":"+15555550101"})
                    .as_object()
                    .unwrap()
                    .clone()
            )
        )
        .await
        .is_err());
    success(
        tool(
            &client,
            "connect_artifact_delete",
            json!({"request_id":"file-delete","step_id":"file","artifact_id":id}),
        )
        .await,
    );
    let deleted = tool(&client, "connect_artifact_get", json!({"request_id":"file-after-delete","step_id":"file-read","artifact_id":id,"offset":0,"limit":100})).await;
    assert_eq!(deleted.is_error, Some(true));
    f.server
        .service
        .revoke_task_grant(owner.clone(), grant)
        .await
        .unwrap();
    assert!(client
        .call_tool(
            CallToolRequestParams::new("connect_send")
                .with_arguments(send.as_object().unwrap().clone())
        )
        .await
        .is_err());
    client.cancel().await.unwrap();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_advertised_schema_rejects_authority_selectors_and_invalid_shapes() {
    let f = Fixture::with_configured_mcp("EdDSA", &[]).await;
    let (_cid, _task, secret, _owner) = granted_task(&f, PERMISSIONS).await;
    let client = tool_client(f.server.mcp_address.unwrap(), &secret).await;
    let tools = client.list_tools(None).await.unwrap();
    // The catalog's 34 without the two older kinds of call.
    assert_eq!(tools.tools.len(), 32);
    assert!(tools
        .tools
        .iter()
        .all(|tool| tool.name != "connect_call_start" && tool.name != "connect_sip_dial"));
    for tool in &tools.tools {
        assert_eq!(tool.input_schema["additionalProperties"], false);
        for selector in [
            "task_id",
            "owner_id",
            "conversation_id",
            "credential",
            "binding",
            "path",
        ] {
            assert!(
                client
                    .call_tool(
                        CallToolRequestParams::new(tool.name.clone()).with_arguments(
                            json!({selector:"forged"}).as_object().unwrap().clone()
                        )
                    )
                    .await
                    .is_err(),
                "{} accepted {selector}",
                tool.name
            );
        }
    }
    for args in [
        json!({"limit":0,"wait_ms":0}),
        json!({"limit":1,"wait_ms":10001}),
        json!({"limit":true,"wait_ms":0}),
        json!({"limit":1,"wait_ms":0,"after":"x".repeat(1025)}),
    ] {
        assert!(client
            .call_tool(
                CallToolRequestParams::new("connect_task_wait")
                    .with_arguments(args.as_object().unwrap().clone())
            )
            .await
            .is_err());
    }
    assert!(client.call_tool(CallToolRequestParams::new("connect_artifact_append").with_arguments(json!({"request_id":"oversize","step_id":"file","artifact_id":"unknown","offset":0,"data":"x".repeat(43693)}).as_object().unwrap().clone())).await.is_err());
    assert!(client
        .call_tool(
            CallToolRequestParams::new("connect_send").with_arguments(
                json!({"request_id":"bad id","step_id":"send","message": connect_protocol::messages::MessageDraft::text_all(("x").to_string())})
                    .as_object()
                    .unwrap()
                    .clone()
            )
        )
        .await
        .is_err());
    client.cancel().await.unwrap();
    f.server.shutdown().await.unwrap();
}
