#![recursion_limit = "256"]
//! Seeded command-sequence fuzzing against a running server.
//!
//! Cases, the chart oracle, the checks and the shrinker come from the
//! `connect-fuzz` crate; this program only executes steps through the public
//! clients (signed QUIC and HTTP) and reports what it saw. It reads no table
//! and installs no fault hook.
//!
//! - `regressions_replay_as_recorded` (default run): every replay file under
//!   `tests/fuzz/regressions/` still gives the findings its `expect` file names.
//! - `explore` (ignored; run by hand or by a gate script): fresh seeds.
//!   `CONNECT_FUZZ_SEED` first seed (default 1), `CONNECT_FUZZ_CASES` how many
//!   (default 10), `CONNECT_FUZZ_STEPS` steps per case (default 24),
//!   `CONNECT_FUZZ_REPLAY` one replay file instead of seeds,
//!   `CONNECT_FUZZ_OUT` where failing cases are written
//!   (default `target/fuzz-findings`), `CONNECT_FUZZ_SHRINK` runs spent on
//!   shrinking one failing case (default 30, 0 turns it off),
//!   `CONNECT_FUZZ_KILL=1` every case runs the installation as its own
//!   `connect serve` process, kills it at a seeded step (half the time with a
//!   command in flight), starts the successor in this process and goes on,
//!   `CONNECT_FUZZ_FULL` percent of the cases that run at a full journal
//!   (default 0),
//!   `CONNECT_FUZZ_QUIET` seconds to wait for open operations to close
//!   (default 20), `CONNECT_FUZZ_TRACE=1` prints every step.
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
// The shared fixture files take their names from this prelude.
#[allow(unused_imports)]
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

#[path = "fuzz/driver.rs"]
mod driver;

use connect_fuzz::{Case, Chart, Finding, Profile, Shrinker};
use std::path::PathBuf;

fn env_number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(default)
}

fn out_dir() -> PathBuf {
    std::env::var_os("CONNECT_FUZZ_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/fuzz-findings")
        })
}

/// What makes two findings "the same fault" while shrinking.
fn signature(case: &Case, finding: &Finding) -> (String, String) {
    (
        finding.check.clone(),
        case.steps
            .get(finding.step)
            .map(|step| step.kind.clone())
            .unwrap_or_default(),
    )
}

async fn judge(
    case: &Case,
    chart: &Chart,
    replay: Option<&Path>,
) -> (Vec<Finding>, Vec<connect_fuzz::Observation>) {
    let run = driver::run(case, replay).await;
    let mut findings = connect_fuzz::check(case, &run.observations, &driver::rules(), chart);
    findings.extend(run.findings);
    (findings, run.observations)
}

/// Run one case; on findings shrink it and write the replay file.
async fn examine(case: Case, chart: &Chart, label: &str, replay: Option<&Path>) -> Vec<Finding> {
    let (findings, observations) = judge(&case, chart, replay).await;
    if let Some(path) = replay {
        driver::verify_replay(path, &case, &observations).unwrap_or_else(|e| panic!("replay: {e}"));
    }
    if findings.is_empty() {
        return findings;
    }
    let wanted = signature(&case, &findings[0]);
    let mut shrinker = Shrinker::new(case.clone());
    let mut budget = env_number("CONNECT_FUZZ_SHRINK", 30);
    let (mut kept, mut kept_observations) = (findings.clone(), observations);
    while budget > 0 {
        let Some(candidate) = shrinker.candidate() else {
            break;
        };
        budget -= 1;
        let (again, seen) = judge(&candidate, chart, None).await;
        let same = again
            .iter()
            .any(|finding| signature(&candidate, finding) == wanted);
        if same {
            kept = again;
            kept_observations = seen;
        }
        shrinker.report(same);
    }
    let dir = out_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let name = format!("{label}-{}-{}", wanted.0, wanted.1.replace(['.', '@'], "_"));
    std::fs::write(dir.join(format!("{name}.json")), shrinker.best().to_json()).unwrap();
    std::fs::write(
        dir.join(format!("{name}.findings.json")),
        serde_json::to_string_pretty(&json!({"findings": kept, "observations": kept_observations}))
            .unwrap(),
    )
    .unwrap();
    for finding in &kept {
        eprintln!(
            "FUZZ FINDING {label} {} step {}: {}",
            finding.check, finding.step, finding.what
        );
    }
    eprintln!("FUZZ REPLAY {}", dir.join(format!("{name}.json")).display());
    kept
}

#[ignore = "exploration: run by hand or by the gate script with a budget"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explore() {
    let chart = Chart::load().unwrap();
    let mut total = Vec::new();
    if let Some(path) = std::env::var_os("CONNECT_FUZZ_REPLAY") {
        let case = Case::from_json(&std::fs::read_to_string(&path).unwrap()).unwrap();
        total.extend(examine(case, &chart, "replay", Some(Path::new(&path))).await);
    } else {
        let first = env_number("CONNECT_FUZZ_SEED", 1);
        let profile = Profile {
            steps: env_number("CONNECT_FUZZ_STEPS", 24) as usize,
            kill: env_number("CONNECT_FUZZ_KILL", 0) == 1,
            full: env_number("CONNECT_FUZZ_FULL", 0) as usize,
            ..Profile::default()
        };
        for seed in first..first + env_number("CONNECT_FUZZ_CASES", 10) {
            let started = std::time::Instant::now();
            let found = examine(
                connect_fuzz::generate(seed, &profile),
                &chart,
                &format!("seed{seed}"),
                None,
            )
            .await;
            eprintln!(
                "FUZZ seed {seed}: {} findings in {:?}",
                found.len(),
                started.elapsed()
            );
            total.extend(found);
        }
    }
    assert!(
        total.is_empty(),
        "{} findings; replay files are in {}",
        total.len(),
        out_dir().display()
    );
}

/// Each `<name>.json` under `tests/fuzz/regressions/` has `<name>.expect`:
/// one line per expected finding, `<check> <command>`; an empty file means the
/// case must run clean. A repaired fault therefore fails here until its
/// expectation is emptied, and a regression fails the other way round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn regressions_replay_as_recorded() {
    let chart = Chart::load().unwrap();
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fuzz/regressions");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .collect();
    files.sort();
    assert!(!files.is_empty(), "missing fuzz regression corpus");
    let strict = std::env::var_os("CONNECT_FUZZ_REQUIRE_CLEAN").is_some();
    let mut wrong = Vec::new();
    for file in files {
        let case = Case::from_json(&std::fs::read_to_string(&file).unwrap()).unwrap();
        let expect = std::fs::read_to_string(file.with_extension("expect")).unwrap();
        let mut expected: Vec<String> = expect
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(str::to_owned)
            .collect();
        expected.sort();
        expected.dedup();
        let (findings, observations) = judge(&case, &chart, Some(&file)).await;
        if let Err(error) = driver::verify_replay(&file, &case, &observations) {
            wrong.push(format!("{}: replay: {error}", file.display()));
        }
        let mut got: Vec<String> = findings
            .iter()
            .map(|finding| {
                let (check, kind) = signature(&case, finding);
                format!("{check} {kind}")
            })
            .collect();
        got.sort();
        got.dedup();
        if got != expected || (strict && !got.is_empty()) {
            wrong.push(format!(
                "{}: recorded {expected:?}, require clean={strict}, got {findings:?}",
                file.display()
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
