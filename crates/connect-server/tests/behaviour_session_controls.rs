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
use rvoip_uctp::v2::{payloads::OperationState, Envelope};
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

fn quality_scope(cid: &str, operation: &str) -> CommandScope {
    CommandScope {
        expected_revision: Some(2),
        ..offer_scope(cid, "guest-conn", operation)
    }
}

async fn quality_sample(
    client: &mut CanonicalClient,
    cid: &str,
    since: chrono::DateTime<chrono::Utc>,
    interval_ms: u64,
) {
    let until = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let frame = tokio::time::timeout_at(until, client.receive())
            .await
            .expect("fresh signed quality report")
            .unwrap();
        if frame.kind() != "connection.quality" {
            continue;
        }
        let wire = frame.original();
        assert_eq!(wire["cid"], cid);
        assert_eq!(wire["sid"], SESSION);
        assert_eq!(wire["connid"], "guest-conn");
        let at = chrono::DateTime::parse_from_rfc3339(wire["ts"].as_str().unwrap()).unwrap();
        if at < since {
            continue;
        }
        let actual = wire["payload"]["interval_ms"].as_u64().unwrap();
        assert!(
            (interval_ms..interval_ms + 1500).contains(&actual),
            "configured {interval_ms}, received {actual}"
        );
        assert!(
            wire["payload"]["streams"][0]["packets_sent"]
                .as_u64()
                .unwrap()
                > 0
        );
        return;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quality_replay_cannot_restore_old_cadence_or_change_the_physical_owner() {
    let mut scope = guest_scope();
    if !scope.operations.iter().any(|op| op == "connection.update") {
        scope.operations.push("connection.update".to_string());
    }
    let mut r = room(scope, vec![]).await;
    let call = establish_call(&mut r).await;
    let fast = quality_scope(&r.cid, "quality-fast");
    let first = r
        .guest
        .configure_native_quality(fast.clone(), 700)
        .await
        .unwrap();
    assert_eq!(first.state, OperationState::Completed);
    let after = chrono::Utc::now();
    let heard = baseline(&r.host, call.host_handle, &mut r.guest, 1_000).await;
    assert!(heard.packets > 20);
    quality_sample(&mut r.guest, &r.cid, after, 700).await;

    let second = r
        .guest
        .configure_native_quality(quality_scope(&r.cid, "quality-slow"), 2300)
        .await
        .unwrap();
    assert_eq!(second.state, OperationState::Completed);
    let after = chrono::Utc::now();
    let replay = r
        .guest
        .configure_native_quality(fast.clone(), 700)
        .await
        .unwrap();
    assert_eq!(replay.record_id, first.record_id);
    assert_eq!(replay.result, first.result);
    assert!(matches!(r.guest.configure_native_quality(fast,900).await,
        Err(ClientError::Application(e)) if e.code == "conflict"));

    let mut foreign = CanonicalClient::open(r.guest_config.clone()).await.unwrap();
    let denied = foreign
        .configure_native_quality(quality_scope(&r.cid, "quality-foreign"), 500)
        .await;
    assert!(matches!(denied, Err(ClientError::Application(e)) if e.code=="forbidden"));
    assert!(
        operation_record(&r.f, &r.guest_config.credential, &r.cid, "quality-foreign")
            .await
            .is_none()
    );
    let current = operation_record(&r.f, &r.guest_config.credential, &r.cid, "quality-slow")
        .await
        .unwrap();
    assert_eq!(current["result"]["quality_interval_ms"], 2300);
    assert_eq!(current["result"]["stream_revision"], 2);
    quality_sample(&mut r.guest, &r.cid, after, 2300).await;

    let heard = baseline(&r.guest, call.guest_handle, &mut r.host, 2_000).await;
    assert!(heard.packets > 20);
    foreign.close();
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
}
