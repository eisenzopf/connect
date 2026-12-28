//! Task tools on the tool listener of the server that `connect serve` starts.
use super::*;
use connect_protocol::{
    tasks::{
        GrantDefinition, InvocationBinding, InvocationKind, TaskAccessCommand, TaskAccessOutcome,
        TaskAccessRequest, TaskOutcome, TaskPermission,
    },
    Operation, Outcome,
};

/// A task of `f.client` in a new conversation with `f.peer`, and one local
/// grant for it with exactly `operations`.
async fn granted_task(f: &Fixture, operations: &[&str]) -> (String, String, String, String) {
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
    let identity = client(address, &owner.token).await;
    let created = success(
        call(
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
    (cid, task.id, grant.expose_secret().to_owned(), owner.id)
}

/// Row 7 of the lost-capabilities table. This server performs no call of the
/// two older kinds, so a grant may neither be offered them nor have a request
/// for one accepted and left pending.
#[tokio::test]
async fn a_task_grant_is_never_offered_a_call_nobody_dials_and_asking_is_refused_by_name() {
    let f = Fixture::with_configured_mcp("EdDSA", &[]).await;
    let (cid, task, secret, owner) = granted_task(
        &f,
        &[
            "send",
            "history",
            "request_status",
            "session_invite",
            "call_start",
            "sip_dial",
        ],
    )
    .await;
    let mcp = client(f.server.mcp_address.unwrap(), &secret).await;
    let tools = mcp.list_all_tools().await.unwrap();
    let names = tools
        .iter()
        .map(|t| t.name.to_string())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(
        names.contains("connect_send") && names.contains("connect_session_invite"),
        "the current tools of this grant are listed: {names:?}"
    );
    for (name, arguments) in [
        (
            "connect_call_start",
            json!({"request_id":"dial-nobody","step_id":"dial-nobody",
                "route_id":"route-absent","destination":"+15550100"}),
        ),
        (
            "connect_sip_dial",
            json!({"request_id":"sip-nobody","step_id":"sip-nobody",
                "session_id":"session-absent","destination":"sip:nobody@example.invalid"}),
        ),
    ] {
        // Asked twice: a refusal that reserved the request would answer the
        // replay with the stored "pending" record.
        for _ in 0..2 {
            let reply = mcp
                .call_tool(
                    CallToolRequestParams::new(name)
                        .with_arguments(arguments.as_object().unwrap().clone()),
                )
                .await;
            match reply {
                // Not listed: the listener refuses the name before any effect.
                Err(_) => (),
                Ok(result) => {
                    assert_eq!(
                        result.is_error,
                        Some(true),
                        "{name} was accepted: {:?}",
                        result.structured_content
                    );
                    assert_eq!(
                        result.structured_content.as_ref().unwrap()["code"],
                        "unsupported-command",
                        "{name}"
                    );
                }
            }
        }
    }
    // The same refusal below the tool list, for the task's owner too: the
    // store names it before it reads or records anything, first and on replay.
    for (id, operation) in [
        (
            "owner-dial",
            json!({"op":"call_start","request_id":"owner-dial","conversation_id":cid,
                "route_id":"route-absent","destination":"+15550100"}),
        ),
        (
            "owner-sip",
            json!({"op":"sip_dial","request_id":"owner-sip","conversation_id":cid,
                "session_id":"session-absent","destination":"sip:nobody@example.invalid"}),
        ),
    ] {
        let request: connect_protocol::tasks::TaskRequest = serde_json::from_value(json!({
            "task_profile":"connect-task/1","command":{"action":"invoke","request_id":id,
            "task_id":task,"step_id":id,"operation":operation}}))
        .unwrap();
        for _ in 0..2 {
            let refused = f
                .server
                .service
                .execute_task(owner.clone(), request.clone())
                .await
                .err()
                .unwrap_or_else(|| panic!("{id} was accepted"));
            assert_eq!(refused.code, "unsupported-command", "{id}");
        }
    }
    for retired in ["connect_call_start", "connect_sip_dial"] {
        assert!(
            !names.contains(retired),
            "{retired} is offered although this server never performs it"
        );
    }
    mcp.cancel().await.unwrap();
    f.server.shutdown().await.unwrap();
}

/// The current way for a task to start a call: the session invitation, which
/// this server performs.
#[tokio::test]
async fn a_task_grant_starts_a_call_through_the_session_invitation() {
    let f = Fixture::with_configured_mcp("EdDSA", &[]).await;
    let (_cid, _task, secret, _owner) =
        granted_task(&f, &["session_invite", "session_get", "session_cancel"]).await;
    let mcp = client(f.server.mcp_address.unwrap(), &secret).await;
    let invited = call(
        &mcp,
        "connect_session_invite",
        json!({"request_id":"task-invite","step_id":"task-invite",
            "participant_id":f.peer.identity_id,"media":["audio"]}),
    )
    .await;
    assert_ne!(
        invited.is_error,
        Some(true),
        "{:?}",
        invited.structured_content
    );
    eprintln!("task invitation: {:?}", invited.structured_content);
    mcp.cancel().await.unwrap();
    f.server.shutdown().await.unwrap();
}
