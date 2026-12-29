#![recursion_limit = "256"]
//! Explicit load measurement, never part of a default run: one real server,
//! real signed clients over the public interface, one established audio
//! call, and resident Sessions stepped up while that call keeps talking.
//!
//! Run in release with `--ignored --nocapture`. Environment:
//! `LOAD_STEPS` (resident Session targets, comma separated),
//! `LOAD_WORKERS` (client pairs that open Sessions at once),
//! `LOAD_PROBE=1` (count SQL statements; slows the server, so rates from a
//! probed run are not the rates of the server),
//! `LOAD_MINUTES` (stop starting new steps after this long),
//! `LOAD_MAX_RSS_GB` (stop starting new steps above this resident size).
//! Each result is one `LOADROW {json}` line on stderr.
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
use std::time::Instant;

fn env_list(name: &str, default: &str) -> Vec<usize> {
    std::env::var(name)
        .unwrap_or_else(|_| default.into())
        .split(',')
        .map(|v| v.trim().parse().unwrap())
        .collect()
}

fn env_number(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .map(|v| v.parse().unwrap())
        .unwrap_or(default)
}

/// Resident set size of this process in bytes. The process holds the server
/// and the test's own clients.
fn resident_bytes() -> u64 {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .unwrap()
        * 1024
}

fn file_bytes(path: &Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn database_bytes(f: &Fixture) -> u64 {
    let base = f.config.database.clone();
    let mut wal = base.clone().into_os_string();
    wal.push("-wal");
    file_bytes(&base) + file_bytes(Path::new(&wal))
}

fn percentile(sorted: &[u32], p: f64) -> u32 {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[index]
}

fn summary(mut micros: Vec<u32>) -> Value {
    micros.sort_unstable();
    json!({
        "count": micros.len(),
        "p50_us": percentile(&micros, 0.50),
        "p90_us": percentile(&micros, 0.90),
        "p99_us": percentile(&micros, 0.99),
        "p999_us": percentile(&micros, 0.999),
        "max_us": micros.last().copied().unwrap_or(0),
    })
}

fn heard(h: &Heard, window: Duration) -> Value {
    json!({
        "packets": h.packets,
        "max_gap_ms": h.max_gap.as_secs_f64() * 1000.0,
        "after": h.after,
        "window_ms": window.as_millis() as u64,
    })
}

/// One signing identity that may open Sessions and offer native audio.
async fn party(f: &Fixture, alias: &str, index: usize) -> (CanonicalClientConfig, String) {
    let identity = create_identity(f, alias).await;
    let config = identities::party_with_scope_until(
        f,
        &identity,
        index,
        vec!["audio".into()],
        guest_scope(),
        chrono::Utc::now().timestamp() + 3400,
    );
    (config, identity)
}

/// Create a Conversation, invite the guest to a voice Session and have the
/// guest accept. Afterwards the Session has two members and is resident.
async fn open_session(
    host: &mut CanonicalClient,
    guest: &mut CanonicalClient,
    guest_identity: &str,
    tag: &str,
    session: &str,
) -> String {
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![guest_identity.to_owned()]);
    input.tenant_id = Some("tnt_default".into());
    let created = host
        .create_conversation(&format!("c-{tag}"), input)
        .await
        .unwrap();
    let invited = created
        .participants
        .iter()
        .find(|p| p.identity_id == guest_identity)
        .unwrap()
        .participant_id
        .clone();
    let capabilities = json!({"audio":["g.711-mu"]});
    let sent = host
        .request_value(
            "session.invite",
            json!({"to":[invited],"medium":"voice","intent":"conference","capabilities_offer":capabilities}),
            CommandScope {
                operation_id: Some(format!("i-{tag}")),
                conversation_id: Some(created.id.clone()),
                session_id: Some(session.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    if let Err(error) = sent.ack() {
        panic!("session.invite {tag} refused: {error:?}");
    }
    loop {
        let incoming = guest.receive_session_invitation().await.unwrap();
        if incoming.original()["cid"] == created.id.as_str() {
            break;
        }
    }
    guest
        .session_command(Request {
            operation_id: format!("a-{tag}"),
            conversation_id: created.id.clone(),
            session_id: session.into(),
            by_participant: None,
            expected_revision: Some(0),
            action: Action::Accept { capabilities },
        })
        .await
        .unwrap();
    loop {
        let relay = host.receive().await.unwrap();
        if relay.kind() == "session.accept" && relay.original()["cid"] == created.id.as_str() {
            break;
        }
    }
    created.id
}

/// The protocol library lets one peer hold this many Sessions at once
/// (`MAX_SESSIONS_PER_PEER`), so every 32 Sessions get two new people, each
/// with a signed connection of their own that stays open.
const SESSIONS_PER_PAIR: usize = 32;

struct Pair {
    host: CanonicalClient,
    guest: CanonicalClient,
    guest_identity: String,
}

struct Worker {
    pairs: Vec<Pair>,
    index: usize,
    opened: usize,
}

impl Worker {
    /// Create the people and connections the next `count` Sessions need.
    async fn prepare(&mut self, f: &Fixture, count: usize, identities: &mut usize) {
        let pairs = (self.opened + count).div_ceil(SESSIONS_PER_PAIR);
        while self.pairs.len() < pairs {
            let n = *identities;
            *identities += 2;
            let (host_config, _) = party(f, &format!("load-host-{n}"), n).await;
            let (guest_config, guest_identity) = party(f, &format!("load-guest-{n}"), n + 1).await;
            self.pairs.push(Pair {
                host: CanonicalClient::open(host_config).await.unwrap(),
                guest: CanonicalClient::open(guest_config).await.unwrap(),
                guest_identity,
            });
        }
    }

    async fn open(&mut self, count: usize) -> Vec<u32> {
        let mut latencies = Vec::with_capacity(count);
        for _ in 0..count {
            let tag = format!("{}-{}", self.index, self.opened);
            let pair = &mut self.pairs[self.opened / SESSIONS_PER_PAIR];
            let began = Instant::now();
            open_session(
                &mut pair.host,
                &mut pair.guest,
                &pair.guest_identity,
                &tag,
                &format!("s-{tag}"),
            )
            .await;
            latencies.push(began.elapsed().as_micros().min(u32::MAX as u128) as u32);
            self.opened += 1;
        }
        latencies
    }
}

fn counts(store: SqlCounts, durable: statement_probe::Counts) -> Value {
    json!({
        "store_statements": store.statements,
        "store_selects": store.select,
        "store_dml": store.dml,
        "store_trigger_statements": store.nested,
        "durable_statements": durable.statements,
        "durable_reads": durable.reads,
        "durable_writes": durable.writes,
        "durable_journal_writes": durable.journal_writes,
        "durable_commits": durable.commits,
        "durable_trigger_statements": durable.triggers,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit carrier-scale load measurement; run in release"]
async fn resident_sessions_step_up_under_established_audio() {
    let steps = env_list("LOAD_STEPS", "1000,2000,5000,10000,20000,50000,100000");
    let workers = env_number("LOAD_WORKERS", 16);
    let probing = std::env::var("LOAD_PROBE").as_deref() == Ok("1");
    let minutes = env_number("LOAD_MINUTES", 40) as u64;
    let run = Instant::now();

    let instruments = probing.then(|| {
        (
            PilotRun::start_with_progress(),
            statement_probe::Probe::start(),
        )
    });

    // The installation's own limits are raised in its configuration, as an
    // operator of a large installation would. Nothing in the product changes.
    let mut f = Fixture::with_native_end_scope("EdDSA", 16).await;
    f.server.shutdown().await.unwrap();
    // 512 is the most native connections the media engine profile accepts.
    f.config.limits.connections = 512;
    f.config.limits.sessions = 4_000_000;
    f.config.limits.journal_events = 400_000_000;
    f.config.limits.operation_receipts = 40_000_000;
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap_or_else(|error| panic!("{error:#}"));
    f.client.endpoint = f.server.address;
    identities::ready_endpoint_with_capabilities(&f, vec!["audio".into()]).await;

    // The call whose audio is measured: the fixture's host and one guest.
    let (guest_config, guest_identity) = party(&f, "load-call-guest", 91).await;
    let mut call_host = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut call_guest = CanonicalClient::open(guest_config.clone()).await.unwrap();
    let call_cid = open_session(
        &mut call_host,
        &mut call_guest,
        &guest_identity,
        "call",
        SESSION,
    )
    .await;
    let mut participants = BTreeMap::new();
    participants.insert(String::new(), String::new());
    let mut r = Room {
        f,
        cid: call_cid,
        host: call_host,
        guest: call_guest,
        guest_config,
        extras: Vec::new(),
        participants,
    };
    let call = establish_call(&mut r).await;

    let mut identities = 100usize;
    let mut pool: Vec<Worker> = (0..workers)
        .map(|index| Worker {
            pairs: Vec::new(),
            index,
            opened: 0,
        })
        .collect();

    let mut sequence = 0u32;
    let mut advance = |window: Duration| {
        let at = sequence;
        sequence = sequence.wrapping_add((window.as_millis() / 20) as u32 + 500);
        at
    };

    let began = Instant::now();
    let idle = baseline(
        &r.host,
        call.host_handle,
        &mut r.guest,
        advance(Duration::from_secs(4)),
    )
    .await;
    let idle_window = began.elapsed();
    let base_rss = resident_bytes();
    let base_db = database_bytes(&r.f);
    eprintln!(
        "LOADROW {}",
        json!({"row":"start","workers":workers,"probing":probing,"steps":steps,
               "rss_bytes":base_rss,"database_bytes":base_db,
               "idle_audio":heard(&idle, idle_window),"setup_ms":run.elapsed().as_millis() as u64})
    );
    if let Some((pilot, probe)) = &instruments {
        r.f.server
            .store
            .check_native_handoff_pilot_sql_tracing_for_test()
            .unwrap();
        let _ = probe.take();
        let _ = probe.take_appends();
        probe.take_samples();
        pilot.reset_after_calibration();
    }

    let mut resident = 0usize;
    let mut worst_gap = Duration::ZERO;
    for target in steps {
        if run.elapsed() > Duration::from_secs(60 * minutes) {
            eprintln!(
                "LOADROW {}",
                json!({"row":"stopped","reason":"time budget","resident":resident})
            );
            break;
        }
        let ceiling = env_number("LOAD_MAX_RSS_GB", 26) as u64 * (1 << 30);
        if resident_bytes() > ceiling {
            eprintln!(
                "LOADROW {}",
                json!({"row":"stopped","reason":"memory ceiling","resident":resident,"rss_bytes":resident_bytes()})
            );
            break;
        }
        let add = target.saturating_sub(resident);
        if add == 0 {
            continue;
        }
        let each = add / workers;
        let prepare_began = Instant::now();
        for (n, w) in pool.iter_mut().enumerate() {
            let count = each + usize::from(n < add % workers) + usize::from(n == 0);
            w.prepare(&r.f, count, &mut identities).await;
        }
        let prepare_seconds = prepare_began.elapsed().as_secs_f64();
        let rss_before = resident_bytes();
        let db_before = database_bytes(&r.f);
        let store_before = instruments.as_ref().map(|_| snapshot());
        if let Some((_, probe)) = &instruments {
            let _ = probe.take();
            probe.take_samples();
        }

        let ramp_began = Instant::now();
        let ramp = async {
            let mut tasks = Vec::with_capacity(workers);
            for (n, mut w) in std::mem::take(&mut pool).into_iter().enumerate() {
                let count = each + usize::from(n < add % workers);
                tasks.push(tokio::spawn(async move {
                    let latencies = w.open(count).await;
                    (w, latencies)
                }));
            }
            let mut all = Vec::with_capacity(add);
            let mut back = Vec::with_capacity(workers);
            for task in tasks {
                let (w, latencies) = task.await.unwrap();
                all.extend(latencies);
                back.push(w);
            }
            (back, all, ramp_began.elapsed())
        };
        let window_began = Instant::now();
        let ((back, latencies, ramp_elapsed), during) = with_audio(
            &r.host,
            call.host_handle,
            &mut r.guest,
            advance(Duration::from_secs(3600)),
            ramp,
        )
        .await;
        let during_window = window_began.elapsed();
        pool = back;
        resident += add;
        worst_gap = worst_gap.max(during.max_gap);

        let ramp_durable = instruments.as_ref().map(|(_, probe)| probe.take());
        let ramp_store = store_before.map(|before| snapshot().since(before));
        let appends = instruments.as_ref().map(|(_, probe)| {
            summary(
                probe
                    .take_samples()
                    .iter()
                    .map(|s| s.elapsed.as_micros().min(u32::MAX as u128) as u32)
                    .collect(),
            )
        });

        // The system is quiet again: measure memory, an idle second of the
        // call, and single operations against an old and a new Session.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let rss = resident_bytes();
        let db = database_bytes(&r.f);
        let quiet_began = Instant::now();
        let quiet = baseline(
            &r.host,
            call.host_handle,
            &mut r.guest,
            advance(Duration::from_secs(4)),
        )
        .await;
        let quiet_window = quiet_began.elapsed();

        let mut singles = serde_json::Map::new();
        {
            let w = &mut pool[0];
            let measure = |name: &str,
                           singles: &mut serde_json::Map<String, Value>,
                           value: Value,
                           before: Option<SqlCounts>| {
                let mut value = value;
                if let (Some(before), Some((_, probe))) = (before, &instruments) {
                    value["sql"] = counts(snapshot().since(before), probe.take());
                }
                singles.insert(name.into(), value);
            };
            let start = |instruments: &Option<(PilotRun, statement_probe::Probe)>| {
                instruments.as_ref().map(|(_, probe)| {
                    let _ = probe.take();
                    snapshot()
                })
            };

            let before = start(&instruments);
            let began = Instant::now();
            let latency = w.open(1).await;
            let _ = began;
            measure(
                "open_one_session",
                &mut singles,
                json!({"whole_us": latency[0]}),
                before,
            );
            resident += 1;
        }

        let seconds = ramp_elapsed.as_secs_f64();
        let mut row = json!({
            "row":"step","target":target,"resident":resident,"added":add,
            "ramp_seconds":seconds,"prepare_seconds":prepare_seconds,"client_connections":identities-100+2,"sessions_per_second": add as f64 / seconds,
            "setup_latency": summary(latencies),
            "rss_bytes":rss,"rss_delta_bytes": rss as i64 - rss_before as i64,
            "rss_per_added_session_bytes": (rss as f64 - rss_before as f64) / add as f64,
            "rss_per_resident_session_bytes": (rss as f64 - base_rss as f64) / resident as f64,
            "database_bytes":db,"database_bytes_per_added_session": (db as f64 - db_before as f64) / add as f64,
            "audio_during_ramp":heard(&during, during_window),
            "audio_quiet_at_step":heard(&quiet, quiet_window),
            "singles":singles,
            "elapsed_minutes": run.elapsed().as_secs_f64() / 60.0,
        });
        if let (Some(store), Some(durable)) = (ramp_store, ramp_durable) {
            let mut sql = counts(store, durable);
            sql["durable_statements_per_session"] = json!(durable.statements as f64 / add as f64);
            sql["durable_commits_per_session"] = json!(durable.commits as f64 / add as f64);
            sql["store_statements_per_session"] = json!(store.statements as f64 / add as f64);
            row["ramp_sql"] = sql;
            row["journal_append"] = appends.unwrap();
        }
        eprintln!("LOADROW {row}");
    }

    let allowed = idle.max_gap + Duration::from_millis(120);
    eprintln!(
        "LOADROW {}",
        json!({"row":"end","resident":resident,"idle_gap_ms":idle.max_gap.as_secs_f64()*1000.0,
               "worst_gap_during_load_ms":worst_gap.as_secs_f64()*1000.0,
               "allowed_gap_ms":allowed.as_secs_f64()*1000.0,
               "audio_undisturbed": worst_gap <= allowed,
               "minutes": run.elapsed().as_secs_f64()/60.0})
    );
    for pair in pool.into_iter().flat_map(|w| w.pairs) {
        pair.host.close();
        pair.guest.close();
    }
    r.host.close();
    r.guest.close();
    r.f.server.shutdown().await.unwrap();
    assert!(
        worst_gap <= allowed,
        "established audio gap {worst_gap:?} under load exceeds idle {:?} + 120 ms",
        idle.max_gap
    );
}
