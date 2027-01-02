#![recursion_limit = "256"]
//! Signed, public control receipts must agree with the running adapter.
//! The test cannot see Store rows, fault seams or internal projection state.
#![allow(dead_code)]

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient, CommandScope},
    session_control::{Action, Request},
    ClientConfig,
};
use connect_protocol::provisioning::*;
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_uctp::v2::{
    payloads::{OperationState, OperationUpdated},
    Envelope, Payload,
};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path, time::Duration};

#[path = "support/canonical_listener_fixture.rs"]
mod canonical_listener_fixture;
use canonical_listener_fixture::*;

#[path = "support/canonical_native_connections/identities.rs"]
mod identities;

#[path = "behaviour/connection_offer_support.rs"]
mod connection_offer_support;
use connection_offer_support::*;

use connect_client::ClientError;

fn update_scope() -> Scope {
    let mut scope = guest_scope();
    if !scope.operations.iter().any(|op| op == "connection.update") {
        scope.operations.push("connection.update".to_string());
    }
    scope
}

fn quality_scope(cid: &str, operation: &str) -> CommandScope {
    CommandScope {
        expected_revision: Some(2),
        ..offer_scope(cid, "guest-conn", operation)
    }
}

#[path = "behaviour/session_start_barrier.rs"]
mod activation;
#[path = "behaviour/session_catalog.rs"]
mod catalog;
#[path = "behaviour/session_media_upgrade.rs"]
mod media_upgrade;
#[cfg(feature = "test-support")]
#[path = "behaviour/session_muted_ingress.rs"]
mod muted_ingress;
#[path = "behaviour/session_outside_manager.rs"]
mod outside_manager;
#[path = "behaviour/session_control_probes.rs"]
mod probes;
use probes::{Audio, Probes};

fn completed<'a>(receipt: &'a OperationUpdated, operation: &str, revision: u64) -> &'a str {
    assert_eq!(receipt.operation_id.as_str(), operation);
    assert_eq!(receipt.command_type.as_deref(), Some("connection.update"));
    assert_eq!(receipt.expected_revision, Some(revision));
    assert_eq!(receipt.state, OperationState::Completed);
    assert!(receipt.problem.is_none());
    let record = receipt
        .record_id
        .as_ref()
        .expect("durable record ID")
        .as_str();
    assert!(!record.trim().is_empty());
    record
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quality_replay_cannot_restore_old_cadence_or_change_the_physical_owner() {
    let mut r = room(update_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let mut media = Probes::new(&r, &call);
    let fast = quality_scope(&r.cid, "quality-fast");
    let first = r
        .guest
        .configure_native_quality(fast.clone(), 700)
        .await
        .unwrap();
    let original = completed(&first, "quality-fast", 2);
    media.check(&mut r, Audio::Live, Some(700)).await;

    let second = r
        .guest
        .configure_native_quality(quality_scope(&r.cid, "quality-slow"), 2300)
        .await
        .unwrap();
    let slow = completed(&second, "quality-slow", 2);
    assert_ne!(slow, original);
    let replay = r
        .guest
        .configure_native_quality(fast.clone(), 700)
        .await
        .unwrap();
    assert_eq!(completed(&replay, "quality-fast", 2), original);
    assert_eq!(replay.result, first.result);
    assert!(matches!(r.guest.configure_native_quality(fast,900).await,
        Err(ClientError::Application(e)) if e.code == "conflict"));

    let mut foreign = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
    let denied = foreign
        .configure_native_quality(quality_scope(&r.cid, "quality-foreign"), 500)
        .await;
    assert!(matches!(denied, Err(ClientError::Application(e)) if e.code=="forbidden"));
    let mut audit = http(&r.f, &r.guest_config.credential).await;
    let read = CommandScope {
        conversation_id: Some(r.cid.clone()),
        ..Default::default()
    };
    // Missing records are deliberately undisclosed. Require the application
    // refusal and then a successful read on the very same authenticated client.
    assert!(
        matches!(audit.operation_get("quality-foreign",read.clone()).await,
        Err(ClientError::Application(e)) if e.code=="forbidden")
    );
    let current = audit.operation_get("quality-slow", read).await.unwrap();
    assert_eq!(completed(&current, "quality-slow", 2), slow);
    assert_eq!(current.result, second.result);
    let result = current.result.unwrap();
    assert_eq!(result["quality_interval_ms"], 2300);
    assert_eq!(result["stream_revision"], 2);
    // Start both clocks only after replay, conflicting input and the foreign
    // physical owner have all been exercised.
    media.check(&mut r, Audio::Live, Some(2300)).await;
    foreign.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}

async fn gate(
    r: &mut Room,
    call: &Call,
    operation: &str,
    revision: u64,
    payload: Value,
) -> OperationUpdated {
    let scope = CommandScope {
        expected_revision: Some(revision),
        ..offer_scope(&r.cid, "guest-conn", operation)
    };
    let batch = r
        .guest
        .request_value("connection.update", payload.clone(), scope)
        .await
        .unwrap();
    batch.ack().unwrap();
    let [update, ack] = batch.frames.as_slice() else {
        panic!("expected exactly one gate observation and ACK");
    };
    assert!(!batch.request_id.trim().is_empty());
    assert_ne!(update.id(), ack.id());
    for frame in [update, ack] {
        let wire = frame.original();
        assert_eq!(wire["in_reply_to"], batch.request_id);
        assert_eq!(wire["operation_id"], operation);
        assert_eq!(wire["cid"], r.cid);
        assert_eq!(wire["sid"], SESSION);
        assert_eq!(wire["connid"], "guest-conn");
    }
    let Payload::OperationUpdated(receipt) = update.payload() else {
        panic!("expected gate operation.updated");
    };
    completed(receipt, operation, revision);
    let observed: connect_protocol::native_gates::GateObservation =
        serde_json::from_value(receipt.result.clone().unwrap()).unwrap();
    observed.validate(&payload).unwrap();
    assert_eq!(observed.stream_revision, revision + 1);
    assert_eq!(observed.connection_generation, 1);
    assert_eq!(observed.connection_id, "guest-conn");
    let [stream] = observed.gate_streams.as_slice() else {
        panic!("guest stream")
    };
    assert_eq!(stream.binding.stream_id, "guest-voice");
    assert_eq!(stream.binding.stream_local_id, call.guest_handle);
    receipt.clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hold_and_mute_control_actual_pcmu_and_replay_cannot_regate_a_live_sender() {
    let mut r = room(update_scope(), vec![]).await;
    let call = establish_call(&mut r).await;
    let mut media = Probes::new(&r, &call);
    let meter = r
        .guest
        .configure_native_quality(quality_scope(&r.cid, "guest-meter"), 700)
        .await
        .unwrap();
    completed(&meter, "guest-meter", 2);
    media.check(&mut r, Audio::Live, Some(700)).await;

    let mute = json!({"action":"mute","streams":["guest-voice"]});
    let muted = gate(&mut r, &call, "guest-mute", 2, mute.clone()).await;
    media.check(&mut r, Audio::Muted, Some(700)).await;
    let held = gate(
        &mut r,
        &call,
        "guest-hold",
        3,
        json!({"action":"hold","details":{"direction":"inactive"}}),
    )
    .await;
    media.check(&mut r, Audio::Held, None).await;
    let resumed = gate(&mut r, &call, "guest-resume", 4, json!({"action":"resume"})).await;
    assert_eq!(
        resumed.result.as_ref().unwrap()["gate_streams"][0]["source_muted"],
        true
    );
    media.check(&mut r, Audio::Muted, Some(700)).await;

    let unmuted = gate(
        &mut r,
        &call,
        "guest-unmute",
        5,
        json!({"action":"unmute","streams":["guest-voice"]}),
    )
    .await;
    let ids = [&meter, &muted, &held, &resumed, &unmuted]
        .map(|receipt| receipt.record_id.as_ref().unwrap().as_str());
    assert_eq!(
        ids.into_iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        5
    );
    let replay = gate(&mut r, &call, "guest-mute", 2, mute).await;
    assert_eq!(muted.record_id, replay.record_id);
    assert_eq!(muted.result, replay.result);
    media.check(&mut r, Audio::Live, Some(700)).await;
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}
