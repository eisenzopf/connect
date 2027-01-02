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

use connect_store::native_handoff_pilot_for_test::{
    snapshot, statement_probe, PilotRun, SqlCounts,
};
use tokio::time::{timeout_at, Instant};

const OFFER: &str = "meter-offer";
const END: &str = "meter-end";
const CONNECTION: &str = "meter-host";

/// Subscribe on an independent signed stream before either command. The stream
/// can never eat a command reply. Only an exact addressed event permits a fresh
/// status read. A lost notification gets one final read at the real deadline.
struct Hints {
    peer: Option<CanonicalClient>,
    request: String,
    cid: String,
}

#[derive(Clone, Copy, Debug)]
enum Target {
    Operation(&'static str),
    Connection(&'static str),
}

impl Target {
    fn matches(self, frame: &Value) -> bool {
        let kind = frame["payload"]["kind"].as_str();
        match self {
            Self::Operation(id) => kind == Some("operation_updated") && frame["operation_id"] == id,
            Self::Connection(state) => {
                frame["connid"] == CONNECTION
                    && kind.and_then(|k| k.strip_prefix("connection_")) == Some(state)
            }
        }
    }
}

impl Hints {
    async fn subscribe(f: &Fixture, cid: &str) -> Self {
        let mut config = f.client.clone();
        // The absolute observation deadline below wins over a transport timeout.
        config.timeout_ms = 30_000;
        let mut peer = CanonicalClient::open(config).await.unwrap();
        let initial = peer
            .subscribe_conversation(
                cid,
                serde_json::from_value(json!({"live":true,"limit":10,"lease_seconds":30})).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            initial.ack().unwrap().details.as_ref().unwrap()["live"],
            true
        );
        Self {
            peer: Some(peer),
            request: initial.request_id,
            cid: cid.to_owned(),
        }
    }

    async fn wake(&mut self, target: Target, until: Instant) -> bool {
        if Instant::now() >= until {
            return false;
        }
        if let Some(peer) = &mut self.peer {
            let matching = async {
                loop {
                    let frame = peer
                        .receive()
                        .await
                        .expect("live Conversation subscription");
                    let wire = frame.original();
                    if frame.kind() == "conversation.event"
                        && wire["in_reply_to"] == self.request
                        && wire["cid"] == self.cid
                        && target.matches(wire)
                    {
                        return;
                    }
                }
            };
            if timeout_at(until, matching).await.is_ok() {
                return true;
            }
            // A cancelled receive may have consumed a partial frame. Never
            // resume this stream or mistake a later frame for our observation.
            self.peer.take().unwrap().close();
        } else {
            tokio::time::sleep_until(until).await;
        }
        false
    }

    async fn observe(&mut self, f: &Fixture, target: Target) {
        let until = Instant::now() + Duration::from_secs(8);
        let mut final_read = false;
        loop {
            match target {
                Target::Operation(id) => {
                    let state = operation_state(f, &f.client.credential, &self.cid, id).await;
                    if state == Some(OperationState::Completed) {
                        return;
                    }
                    assert!(!final_read, "{id}: expected Completed, last {state:?}");
                }
                Target::Connection(state) => {
                    let all = connections(f, &f.client.credential, &self.cid).await;
                    if all.get(CONNECTION).map(String::as_str) == Some(state) {
                        return;
                    }
                    assert!(
                        !final_read,
                        "{CONNECTION}: expected {state}, snapshot {all:?}"
                    );
                }
            }
            final_read = !self.wake(target, until).await;
        }
    }
}

struct Phase {
    name: &'static str,
    store: SqlCounts,
    durable: statement_probe::Counts,
    store_triggers: u64,
    store_vm_progress: u64,
    durable_vm_progress: u64,
    elapsed_us: u128,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_offer_counts_durable_and_store_work_through_retirement() {
    let pilot = PilotRun::start_with_progress();
    let probe = statement_probe::Probe::start();
    let mut r = room(guest_scope(), vec![]).await;
    let mut hints = Hints::subscribe(&r.f, &r.cid).await;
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
    let (store_ticks, triggers) = pilot.vm_progress_and_triggers();
    assert!(store_ticks > 0 && triggers > 0);
    assert_eq!(calibration.calibration_writer_sql.nested, 2);
    let durable_base = probe.vm_progress();
    assert!(durable_base > 0, "durable progress hook missing");
    let mut durable_ticks = durable_base;
    let mut phases = Vec::with_capacity(6);
    let mut store_base = SqlCounts::default();
    let (mut store_ticks, mut triggers) = (0, 0);
    let mut elapsed = 0;
    let _ = probe.take();
    let _ = probe.take_appends();
    probe.take_samples();
    pilot.reset_after_calibration();
    let start = pilot.start_instant();
    let mut measure = |name: &'static str| {
        let now = start.elapsed().as_micros();
        let durable = probe.take();
        let ticks = probe.vm_progress();
        let store = snapshot();
        let (progress, invocations) = pilot.vm_progress_and_triggers();
        phases.push(Phase {
            name,
            store: store.since(store_base),
            durable,
            store_triggers: invocations - triggers,
            store_vm_progress: progress - store_ticks,
            durable_vm_progress: ticks - durable_ticks,
            elapsed_us: now - elapsed,
        });
        (store_base, store_ticks, triggers, durable_ticks, elapsed) =
            (store, progress, invocations, ticks, now);
    };

    let pending = begin_offer(&mut r.host, &r.cid, CONNECTION, OFFER, "meter-voice").await;
    assert!(pending.handle() > 0);
    measure("answer");
    confirm(&mut r.host, &pending).await;
    hints.observe(&r.f, Target::Operation(OFFER)).await;
    measure("completed");
    hints.observe(&r.f, Target::Connection("ready")).await;
    measure("ready");
    // A single quiet interval measures background work, not a status retry.
    tokio::time::sleep(Duration::from_millis(200)).await;
    measure("idle");
    let deadline = Instant::now() + Duration::from_secs(8);
    let mut final_read = false;
    let result = run_control_after(
        &mut r.host,
        &r.cid,
        CONNECTION,
        END,
        None,
        "connection.end",
        json!({"reason_code":1000,"reason":"finished"}),
        async || {
            assert!(
                !final_read,
                "connection.end remained unresolved at deadline"
            );
            final_read = !hints.wake(Target::Operation(END), deadline).await;
        },
    )
    .await;
    assert_eq!(result["state"], "completed");
    measure("end");
    hints.observe(&r.f, Target::Connection("retired")).await;
    measure("retired");
    let appends = probe.take_appends();
    let samples = probe.take_samples();
    println!("journal append details {samples:?}");
    assert_eq!(
        samples.len() as u64,
        appends.observed + appends.without_writes
    );
    assert!(samples.iter().all(|s| s.sql.writes <= 2
        && s.changed_rows.is_some()
        && s.sql.triggers == 0
        && s.sql.bodies == 0));
    assert_eq!(
        samples.iter().map(|s| s.sql.writes).sum::<u64>(),
        appends.writes
    );
    let report = pilot.report();
    // The coalesced watcher may run outside this window. Exercise the
    // exact Store check separately, without adding to the reported cost.
    check_installed_binding(&r.f, &pilot);
    let checks = report.scopes.get("peer_watch_check");
    eprintln!(
        "offer binding checks={checks:?} Store steps={:?}",
        report.step_shapes
    );
    if let Some(checks) = checks {
        assert_eq!(
            checks.inclusive_sql.statements, 0,
            "resident binding watch used SQLite"
        );
    }
    // Elapsed time excludes formatting. SQLite progress includes trigger
    // instructions and can include preparation work. Phase totals cover all
    // activity on this installation, including the signed observer. Only
    // completed JournalScope samples identify individual append costs.
    let mut commits = 0;
    let mut executed = 0;
    for phase in &phases {
        commits += phase.durable.commits;
        executed += phase.durable.executed();
        eprintln!(
            "offer phase={} delta Store={:?} store_triggers={} store_bodies={} durable={:?} store_vm_progress={} durable_vm_progress={} elapsed_us={}",
            phase.name, phase.store, phase.store_triggers,
            phase.store.nested.saturating_sub(phase.store_triggers), phase.durable,
            phase.store_vm_progress, phase.durable_vm_progress, phase.elapsed_us,
        );
        assert_eq!(
            phase.durable.reads, 0,
            "live offer or retirement reread the ledger at {}",
            phase.name
        );
        assert_eq!(
            phase.durable.statements,
            phase.durable.controls + phase.durable.top_level_reads + phase.durable.top_level_writes
        );
    }
    let journal_writes: u64 = phases
        .iter()
        .map(|phase| phase.durable.journal_writes)
        .sum();
    let other_writes: u64 = phases
        .iter()
        .map(|phase| phase.durable.writes - phase.durable.journal_writes)
        .sum();
    let total = store_base.statements - triggers + executed;
    eprintln!(
        "offer executed={total} elapsed_us={elapsed} appends={appends:?} durable_outside_append_writes={other_writes} store_unclassified_ctes={} Store shapes={:?}",
        store_base.with_cte,
        report.all_shapes
    );
    if let Some(peer) = hints.peer {
        peer.close();
    }
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
    assert_eq!(
        report.sql.dml, 0,
        "legacy Store write during signed offer or end"
    );
    assert_eq!(report.sql.pragma, 0, "unexpected Store PRAGMA");
    assert_eq!(report.sql.other, 0, "unclassified Store SQL");
    assert_eq!(report.sql.with_cte, 0, "unclassified Store CTE");
    assert_eq!(report.sql.nested, 0, "unexpected Store trigger work");
    assert_eq!(
        appends.without_writes, 0,
        "unmeasured or refused journal append"
    );
    assert_eq!(
        appends.writes, journal_writes,
        "append total crossed the measured window"
    );
    assert!(commits > 0, "no durable commits were observed");
    assert!(durable_ticks > durable_base && (store_base.statements == 0 || store_ticks > 0));
    assert!(
        appends.observed > 0 && appends.max_writes <= 2,
        "journal append cost: {appends:?}"
    );
    // Keep the whole-command cutover visible even when every reported
    // append individually fits the two-write ceiling.
    assert_eq!(
        appends.noncanonical, 0,
        "wrong journal destination or INSERT order"
    );
    assert_eq!(appends.fact_inserts, appends.observed);
    assert_eq!(
        appends.fact_inserts + appends.delivery_inserts,
        appends.writes
    );
    assert_eq!(other_writes, 0, "durable writes outside the journal");
    // The live observer reads its deliveries after a saved fact woke it.
    // It reads them once per page for each of the three checks of that page.
    // Nothing else in an offer, a retirement or a snapshot may read by SQL.
    let steps = &report.step_shapes;
    check_listener_reads(steps, report.sql.select, appends.observed);
}

fn check_installed_binding(f: &Fixture, pilot: &PilotRun) {
    use connect_store::{PeerAuthorityRequest, PeerCommand, PeerDeviceClaim};
    let store = &f.server.store;
    let client = &f.client;
    let issuer = store.authenticate(&client.credential).unwrap();
    let mut request = PeerAuthorityRequest {
        credentials: vec![issuer.credential_id],
        device: PeerDeviceClaim {
            id: client.device_id.clone(),
            kind: client.device_kind.clone(),
            platform: client.device_platform.clone(),
        },
        key_id: client.signing_key_id.clone(),
        algorithm: client.signing_algorithm.clone(),
        command: PeerCommand::Binding,
    };
    {
        let _scope = connect_store::native_handoff_pilot_for_test::enter("resident_binding");
        store.check_peer_authority(&request).unwrap();
        request.device.platform.push_str("-wrong");
        assert_eq!(
            store.check_peer_authority(&request).unwrap_err().code,
            "forbidden"
        );
        request.device.platform.clone_from(&client.device_platform);
        request.key_id.push_str("-wrong");
        assert_eq!(
            store.check_peer_authority(&request).unwrap_err().code,
            "forbidden"
        );
        request.key_id.clone_from(&client.signing_key_id);
        request.credentials.push("unknown-second-issuer".into());
        assert!(store.check_peer_authority(&request).is_err());
        request.credentials.pop();
        store.check_peer_authority(&request).unwrap();
    }
    let binding = &pilot.report().scopes["resident_binding"];
    assert_eq!(binding.calls, 1);
    assert_eq!(
        binding.inclusive_sql.statements, 0,
        "binding verification touched SQLite"
    );
}

/// The three places where one page of a live listener reads its deliveries.
const PAGE_READS: [&str; 3] = [
    "crates/connect-store/src/peer_authority/admission.rs:412",
    "crates/connect-store/src/peer_authority/admission.rs:421",
    "crates/connect-store/src/events/mod.rs:441",
];
const DELIVERIES: &str =
    "SELECT f.seq,f.subject_kind,f.body,f.occurred_ms,f.revision,d.projection,";

/// A saved fact wakes the live listener, which then reads a page. Each page may
/// read the deliveries once in each of its three places, and there is at most
/// one page for each append and one more. Every other read counts as a fault.
fn check_listener_reads(steps: &[(String, String, u64)], selects: u64, appends: u64) {
    let count = |place: &str, begins: &str| -> u64 {
        steps
            .iter()
            .filter(|(step, shape, _)| step == place && shape.starts_with(begins))
            .map(|(_, _, n)| n)
            .sum()
    };
    let mut allowed = 0;
    for place in PAGE_READS {
        let (pages, reads) = (count(place, "BEGIN "), count(place, DELIVERIES));
        assert!(
            pages <= appends + 1,
            "{pages} listener pages for {appends} appends at {place}: {steps:?}"
        );
        assert!(
            reads <= pages,
            "{reads} delivery reads in {pages} listener pages at {place}: {steps:?}"
        );
        allowed += reads;
    }
    assert_eq!(
        selects, allowed,
        "warm offer, retirement or signed snapshot fell back to SQL {steps:?}"
    );
}
