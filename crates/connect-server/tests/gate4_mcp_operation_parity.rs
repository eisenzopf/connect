//! Every communication-tool projection matches the typed native task API.
#![allow(clippy::unwrap_used)]
#[path = "support/task_grant_fixture.rs"]
mod fixture;
#[path = "support/mcp_client.rs"]
mod mcp;
#[path = "support/mcp_operations.rs"]
mod operations;
use connect_protocol::tasks::TaskCommand;
use serde_json::json;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_communication_tools_match_native_outcomes_and_known_denials() {
    let f = fixture::Fixture::start_permitted(true, mcp::permissions()).await;
    let mcp = mcp::client(&f).await;
    let cases = operations::cases(&f.task.conversation_id, &f.peer.identity_id);
    assert_eq!(cases.len(), 29);
    let mut succeeded = 0;
    let mut denied = 0;
    let mut unoffered = 0;
    for operation in cases {
        let name = format!("connect_{}", operation.name());
        let request_id = name.clone();
        let mut args = serde_json::to_value(&operation)
            .unwrap()
            .as_object()
            .unwrap()
            .clone();
        args.remove("op");
        args.remove("conversation_id");
        args.insert("request_id".into(), json!(request_id));
        args.insert("step_id".into(), json!("parity"));
        // The server that `connect serve` starts performs the two older
        // kinds of call for nobody: its tool listener does not offer them, and
        // its application interface refuses the same request.
        if matches!(operation.name(), "call_start" | "sip_dial") {
            let refused = mcp
                .call_tool(
                    rmcp::model::CallToolRequestParams::new(name.clone())
                        .with_arguments(args.clone()),
                )
                .await;
            assert!(refused.is_err(), "{name} is offered");
            let answer = f
                .owner_task_answer(TaskCommand::Invoke {
                    request_id,
                    task_id: f.task.id.clone(),
                    step_id: "parity".into(),
                    operation: Box::new(operation),
                    reply_to: None,
                    wait_for_reply: false,
                })
                .await;
            assert!(answer.is_err(), "{name} is performed");
            unoffered += 1;
            continue;
        }
        let result = mcp::call(&mcp, &name, args.into()).await;
        let positive = matches!(
            operation.name(),
            "resolve"
                | "capabilities"
                | "send"
                | "history"
                | "context_view"
                | "context_deliveries"
                | "artifact_begin"
        );
        // The server's own answer on the application interface; the SDK
        // client replaces refusal texts with fixed ones.
        let expected = f
            .owner_task_answer(TaskCommand::Invoke {
                request_id,
                task_id: f.task.id.clone(),
                step_id: "parity".into(),
                operation: Box::new(operation),
                reply_to: None,
                wait_for_reply: false,
            })
            .await;
        match expected {
            Ok(outcome) => {
                assert!(
                    positive,
                    "{name} unexpectedly accepted an unavailable resource"
                );
                assert_ne!(result.is_error, Some(true), "{name}");
                assert_eq!(
                    result.structured_content.unwrap(),
                    serde_json::to_value(outcome).unwrap(),
                    "{name}"
                );
                succeeded += 1;
            }
            Err(error) => {
                assert!(!positive, "{name} rejected an authorized positive fixture");
                assert_eq!(result.is_error, Some(true), "{name}");
                let result = result.structured_content.unwrap();
                assert_eq!(result["code"], error.code, "{name}");
                assert_eq!(result["message"], error.message, "{name}");
                denied += 1;
            }
        }
    }
    assert_eq!(succeeded, 7);
    assert_eq!(denied, 20);
    assert_eq!(unoffered, 2);
    eprintln!("MCP/native parity: {succeeded} positive outcomes, {denied} known denials");
    mcp.cancel().await.unwrap();
    f.close().await;
}
