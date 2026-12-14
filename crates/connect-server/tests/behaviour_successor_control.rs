#![recursion_limit = "256"]
//! Live controls on the second physical generation, through the normal
//! signed QUIC client. No Store reads or fixture-side activation.
#![allow(clippy::unwrap_used)]

#[path = "behaviour/replace_harness.rs"]
mod replace_harness;

use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig, CommandScope},
    sdk,
};
use replace_harness::*;
use serde_json::{json, Value};
use std::time::Duration;

const END: &str = "moved-end";
const SELECT: &str = "moved-subscribe";

fn scope(cid: &str, id: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(id.into()),
        ..Default::default()
    }
}

async fn stream_revision(reader: &CanonicalClientConfig, cid: &str, id: &str) -> u64 {
    let client = sdk::Client::connect(reader.clone(), TENANT.parse().unwrap())
        .await
        .unwrap();
    let state = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SESSION.parse().unwrap())
        .connection_by_id(id.parse().unwrap())
        .refresh(request_options())
        .await
        .unwrap();
    client.close(request_options()).await.unwrap();
    assert_eq!(state.generation, 2);
    assert_eq!(state.state, "ready");
    assert_eq!(state.replaces.unwrap().as_str(), OLD);
    state.stream_revision.unwrap().get()
}

async fn send_end(client: &mut CanonicalClient, cid: &str, id: &str, revision: u64) -> String {
    client
        .send_value(
            "connection.end",
            json!({"reason_code":1000,"reason":"finished"}),
            CommandScope {
                operation_id: Some(END.into()),
                expected_revision: Some(revision),
                ..scope(cid, id)
            },
        )
        .await
        .unwrap()
}

async fn end(client: &mut CanonicalClient, cid: &str, id: &str, revision: u64) -> Value {
    let sent = send_end(client, cid, id, revision).await;
    let response = receive_control(client).await.unwrap();
    assert_eq!(response.original()["in_reply_to"], sent);
    assert_eq!(
        response.kind(),
        "operation.updated",
        "{:?}",
        response.original()
    );
    let first = &response.original()["payload"];
    assert_eq!(first["operation_id"], END);
    assert!(first["record_id"].is_string());
    let ack = receive_control(client).await.unwrap();
    assert_eq!(ack.kind(), "ack");
    assert_eq!(ack.original()["in_reply_to"], sent);
    let status = client.operation_get(END, scope(cid, id)).await.unwrap();
    assert_eq!(state_of(&status), "completed", "{status:?}");
    assert_eq!(
        first["record_id"],
        serde_json::to_value(&status.record_id).unwrap()
    );
    assert_eq!(
        status.result,
        Some(json!({"connection_id":id,"ended":true}))
    );
    serde_json::to_value(status).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_physical_successor_can_select_and_end_after_moving() {
    tokio::time::timeout(Duration::from_secs(60), exercise())
        .await
        .unwrap();
}

async fn exercise() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    let (reader, _) = host.device(&host.owner.identity_id, "moved-reader", &[]);
    let (next, endpoint) = host.device(
        &host.owner.identity_id,
        "moved-target",
        &["stream.subscribe", "connection.end"],
    );
    let mut controller = Controller::open(&host, &["connection.replace", "operation.cancel"]).await;
    let mut target = Target::open(&next).await;
    let version = topology_revision(&reader, &call.cid).await;
    let command = replace_command("moved-call", &call.cid, version, &endpoint);
    let (done, _) = while_talking(&mut call.remote, &mut call.old, async {
        let accepted = controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(&mut controller, &command).await;
        assert_eq!(accepted.record_id, prepared.record_id);
        target
            .allocate_when_prepared(&mut controller, &command, &prepared)
            .await;
        target.begin_media(&command, &prepared).await;
        target.decode_private_audio().await;
        target.confirm_ready().await.unwrap();
        wait_terminal(&mut controller, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "completed", "{done:?}");
    let id = target.connection_id();
    let result = done.result.unwrap();
    assert_eq!(result["connection_id"], id);
    assert_eq!(result["generation"], 2);
    let admitted = result["native_activation"]["stream_revision"]
        .as_u64()
        .unwrap();
    let mut moved = target.party();
    subscribe(
        &mut moved.client,
        &call.cid,
        &id,
        SELECT,
        admitted,
        "remote-voice",
    )
    .await;
    let selection = moved
        .client
        .operation_get(SELECT, scope(&call.cid, &id))
        .await
        .unwrap();
    assert_eq!(state_of(&selection), "completed");
    let observation = selection.result.unwrap();
    assert_eq!(observation["connection_id"], id);
    assert_eq!(observation["connection_generation"], 2);
    assert_eq!(observation["expected_revision"], admitted);
    let revision = stream_revision(&reader, &call.cid, &id).await;
    assert_eq!(observation["stream_revision"], revision);

    // The old device is still a signed peer of the same identity, with
    // connection.end permission. It cannot own this new physical generation.
    let old = send_end(&mut call.old.client, &call.cid, &id, revision).await;
    let denied = receive_control(&mut call.old.client).await.unwrap();
    assert_eq!(denied.original()["in_reply_to"], old);
    assert_eq!(denied.kind(), "error", "{:?}", denied.original());
    assert!(denied.original()["payload"].get("record_id").is_none());
    assert!(moved
        .client
        .operation_get(END, scope(&call.cid, &id))
        .await
        .is_err());
    drain(&mut moved).await;
    assert!(hears(&mut call.remote, &mut moved).await);
    let answer = end(&mut moved.client, &call.cid, &id, revision).await;
    assert_eq!(
        connection_state(&reader, &call.cid, &id).await,
        Some(("retired".into(), 3))
    );
    assert_eq!(
        end(&mut moved.client, &call.cid, &id, revision).await,
        answer
    );
    assert_eq!(
        connection_state(&reader, &call.cid, REMOTE).await,
        Some(("ready".into(), 1))
    );
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}
