//! A signed Conversation owns files uploaded and retrieved through the named Task API.
#![allow(clippy::unwrap_used)]
#![recursion_limit = "256"]
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use connect_client::{
    application::ApplicationClient,
    canonical::{CanonicalClient, CanonicalClientConfig},
    ClientConfig,
};
use connect_protocol::{provisioning::*, tasks::*, Operation, Outcome};
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use sha2::{Digest, Sha256};
use std::path::Path;

#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::{canonical_http_config, Fixture};

async fn task(client: &mut ApplicationClient, command: TaskCommand) -> TaskOutcome {
    let op = Operation::Task {
        request: Box::new(TaskRequest::new(command)),
    };
    let Outcome::Task(value) = client.execute(op.try_into().unwrap()).await.unwrap() else {
        panic!("expected task response");
    };
    *value
}

async fn invoke(
    client: &mut ApplicationClient,
    id: &str,
    step: &str,
    operation: Operation,
) -> Outcome {
    let command = TaskCommand::Invoke {
        request_id: operation.request_id().unwrap_or(step).to_owned(),
        task_id: id.into(),
        step_id: step.into(),
        operation: Box::new(operation),
        reply_to: None,
        wait_for_reply: false,
    };
    let TaskOutcome::Tool(TaskToolResult::Completed { outcome, .. }) = task(client, command).await
    else {
        panic!("expected completed file operation");
    };
    *outcome
}

#[tokio::test]
async fn signed_conversation_and_named_task_retain_the_original_file_and_bytes() {
    let f = Fixture::with_extra_scopes(
        "EdDSA",
        8,
        true,
        false,
        false,
        &["task_create", "task_invoke", "task_get"],
    )
    .await;
    let mut signed = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut create =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    create.tenant_id = Some("tnt_default".into());
    let room = signed
        .create_conversation("signed-file-room", create)
        .await
        .unwrap();
    let mut files = ApplicationClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    files
        .negotiate_tasks("connect:agent@local", Some(&room.id))
        .await
        .unwrap();
    let TaskOutcome::Record(record) = task(
        &mut files,
        TaskCommand::Create {
            request_id: "file-task".into(),
            definition: TaskDefinition {
                conversation_id: room.id.clone(),
                scope: TaskScope {
                    operations: vec![
                        TaskPermission::ArtifactBegin,
                        TaskPermission::ArtifactAppend,
                        TaskPermission::ArtifactFinish,
                        TaskPermission::ArtifactGet,
                    ],
                    recipients: vec![f.peer.identity_id.clone()],
                    sms_enrollments: vec![],
                },
                expires_at: chrono::Utc::now().timestamp() + 300,
                initiating_event_id: None,
            },
        },
    )
    .await
    else {
        panic!("expected original task");
    };
    let bytes = b"scoped-artifact-proof";
    let Outcome::Artifact(upload) = invoke(
        &mut files,
        &record.id,
        "begin",
        Operation::ArtifactBegin {
            request_id: "file-start".into(),
            conversation_id: room.id.clone(),
            name: "original.bin".into(),
            media_type: "application/octet-stream".into(),
            size: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            to: connect_protocol::messages::MessageAudience::all(),
            expires_at: None,
        },
    )
    .await
    else {
        panic!("expected artifact");
    };
    invoke(
        &mut files,
        &record.id,
        "append",
        Operation::ArtifactAppend {
            request_id: "file-bytes".into(),
            conversation_id: room.id.clone(),
            artifact_id: upload.id.clone(),
            offset: 0,
            data: STANDARD.encode(bytes),
        },
    )
    .await;
    let finish = Operation::ArtifactFinish {
        request_id: "file-finish".into(),
        conversation_id: room.id.clone(),
        artifact_id: upload.id.clone(),
    };
    let ready = invoke(&mut files, &record.id, "finish", finish.clone()).await;
    assert!(
        matches!(&ready,Outcome::Artifact(a) if a.id==upload.id && a.conversation_id==room.id && a.state=="ready")
    );
    assert_eq!(
        ready,
        invoke(&mut files, &record.id, "finish", finish).await
    );
    let Outcome::ArtifactChunk(window) = invoke(
        &mut files,
        &record.id,
        "receive",
        Operation::ArtifactGet {
            conversation_id: room.id.clone(),
            artifact_id: upload.id.clone(),
            offset: 0,
            limit: 32768,
        },
    )
    .await
    else {
        panic!("expected file bytes");
    };
    assert!(window.eof);
    assert_eq!(STANDARD.decode(window.data).unwrap(), bytes);
    signed.close();
    f.server.shutdown().await.unwrap();
}
