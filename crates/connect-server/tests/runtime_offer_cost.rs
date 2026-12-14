#![recursion_limit = "256"]
//! Isolated, process-wide trace of a public signed offer and retirement.
//! Count HTTP observation and background work on the same installation too.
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

use connect_store::native_handoff_pilot_for_test::{statement_probe, PilotRun};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_offer_counts_durable_and_store_work_through_retirement() {
    let pilot = PilotRun::start();
    let probe = statement_probe::Probe::start();
    let mut r = room(guest_scope(), vec![]).await;
    r.f.server
        .store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    let calibration = pilot.report();
    assert!(
        calibration.calibrated && calibration.traced_writers > 0 && calibration.traced_readers > 0
    );
    assert_eq!(
        calibration.connection_read_canaries,
        calibration.traced_writers + calibration.traced_readers
    );
    assert!(
        probe.take().statements > 0,
        "durable worker missing at startup"
    );
    pilot.reset_after_calibration();
    let mut executed = 0;
    let mut commits = 0;
    let mut measure = |phase: &str| {
        let delta = probe.take();
        executed += delta.executed();
        commits += delta.commits;
        let sql = pilot.report().sql;
        let total = sql.statements + executed;
        eprintln!("offer phase={phase} cumulative Store={sql:?} durable_delta={delta:?} cumulative_total={total}");
    };

    let pending = begin_offer(
        &mut r.host,
        &r.cid,
        "meter-host",
        "meter-offer",
        "meter-voice",
    )
    .await;
    assert!(pending.handle() > 0);
    measure("answer");
    confirm(&mut r.host, &pending).await;
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        "meter-offer",
        OperationState::Completed,
    )
    .await;
    measure("completed");
    wait_connection(&r.f, &r.f.client.credential, &r.cid, "meter-host", "ready").await;
    measure("ready");
    tokio::time::sleep(Duration::from_millis(200)).await;
    measure("idle");
    let result = end_connection(&mut r.host, &r.cid, "meter-host", "meter-end").await;
    assert_eq!(result["state"], "completed");
    measure("end");
    wait_connection(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        "meter-host",
        "retired",
    )
    .await;
    measure("retired");
    let report = pilot.report();
    eprintln!("offer Store shapes={:?}", report.all_shapes);
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
    assert_eq!(
        report.sql.dml, 0,
        "legacy Store write during signed offer or end"
    );
    assert_eq!(report.sql.other, 0, "unclassified Store SQL");
    assert!(commits > 0, "no durable commits were observed");
}
