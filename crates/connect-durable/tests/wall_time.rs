//! Release wall time (WAL, synchronous=FULL, checkpoints off the write
//! path). Ignored in debug builds: run with `cargo test --release`.
//!
//! - 10,000 accept+finish pairs awaited one by one (20,000 commits): the
//!   number comparable with schema 1's 3.53 s;
//! - the same pairs from 64 concurrent callers, group commit off and on;
//! - journal facts at 1, 4 and 16 recipients, sequential and grouped.
mod common;
use common::*;
use connect_durable::*;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PAIRS: usize = 10_000;
const FACTS: usize = 5_000;
const CALLERS: usize = 64;
/// Generous ceiling for a shared developer Mac; the measured value is printed.
const CEILING: Duration = Duration::from_secs(20);

fn config(group: bool) -> Config {
    Config {
        group_jobs: if group { 256 } else { 1 },
        ..Config::default()
    }
}

async fn pair(durable: &Durable, fx: Fixture, i: usize) -> usize {
    let id = format!("op-{i}").into_bytes();
    let accept = durable
        .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
        .await
        .expect("accept");
    let handle = accept.value;
    let finish = durable
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
        .await
        .expect("finish");
    accept.group.max(finish.group)
}

async fn sequential_pairs(name: &str) -> Duration {
    let durable = Durable::open(&db(name), config(false)).expect("open");
    let fx = fixture(&durable).await;
    let started = Instant::now();
    for i in 0..PAIRS {
        pair(&durable, fx, i).await;
    }
    let elapsed = started.elapsed();
    assert_eq!(durable.counters().live_operations, PAIRS as i64);
    durable.close();
    elapsed
}

async fn concurrent_pairs(name: &str, group: bool) -> (Duration, usize) {
    let durable = Arc::new(Durable::open(&db(name), config(group)).expect("open"));
    let fx = fixture(&durable).await;
    let started = Instant::now();
    let mut tasks = Vec::new();
    for caller in 0..CALLERS {
        let durable = durable.clone();
        tasks.push(tokio::spawn(async move {
            let mut widest = 0;
            for i in (caller..PAIRS).step_by(CALLERS) {
                widest = widest.max(pair(&durable, fx, i).await);
            }
            widest
        }));
    }
    let mut widest = 0;
    for task in tasks {
        widest = widest.max(task.await.expect("join"));
    }
    let elapsed = started.elapsed();
    assert_eq!(durable.counters().live_operations, PAIRS as i64);
    (elapsed, widest)
}

#[cfg_attr(debug_assertions, ignore = "release-only wall-time measurement")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_thousand_accept_finish_pairs() {
    let sequential = sequential_pairs("wall-seq").await;
    let (no_group, widest_off) = concurrent_pairs("wall-c64-nogroup", false).await;
    let (group, widest_on) = concurrent_pairs("wall-c64-group", true).await;
    println!(
        "wall_time pairs={PAIRS} sequential_no_group_ms={} per_pair_us={} concurrent{CALLERS}_no_group_ms={} widest={widest_off} concurrent{CALLERS}_group_ms={} widest_group={widest_on}",
        sequential.as_millis(),
        sequential.as_micros() / PAIRS as u128,
        no_group.as_millis(),
        group.as_millis(),
    );
    assert_eq!(widest_off, 1);
    assert!(widest_on > 1, "concurrent callers share commits");
    assert!(sequential < CEILING, "{sequential:?}");
}

async fn facts(n: usize, group: bool) -> Duration {
    let durable = Arc::new(
        Durable::open(&db(&format!("wall-facts-{n}-{group}")), config(group)).expect("open"),
    );
    let fx = fixture(&durable).await;
    let audience: Arc<Vec<Recipient>> = Arc::new(
        durable
            .write(move |tx| {
                let mut all = vec![member(fx)];
                for i in 1..n {
                    all.push(Recipient {
                        recipient: tx.principal(fx.tenant, &format!("viewer-{i}"))?,
                        epoch: None,
                        membership: None,
                    });
                }
                Ok(all)
            })
            .await
            .expect("audience")
            .value,
    );
    let callers = if group { CALLERS } else { 1 };
    let started = Instant::now();
    let mut tasks = Vec::new();
    for caller in 0..callers {
        let durable = durable.clone();
        let audience = audience.clone();
        tasks.push(tokio::spawn(async move {
            for _ in (caller..FACTS).step_by(callers) {
                let audience = audience.clone();
                durable
                    .write(move |tx| {
                        tx.append(&event(fx, EventKind::ConnectionReplaced, None, &audience))
                    })
                    .await
                    .expect("append");
            }
        }));
    }
    for task in tasks {
        task.await.expect("join");
    }
    let elapsed = started.elapsed();
    let counters = durable.counters();
    assert_eq!(counters.journal_events, FACTS as i64);
    assert_eq!(counters.journal_deliveries, (FACTS * n) as i64);
    elapsed
}

#[cfg_attr(debug_assertions, ignore = "release-only wall-time measurement")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn journal_facts_at_1_4_and_16_recipients() {
    for n in [1usize, 4, 16] {
        let sequential = facts(n, false).await;
        let grouped = facts(n, true).await;
        println!(
            "wall_time facts={FACTS} recipients={n} sequential_ms={} per_fact_us={} concurrent{CALLERS}_group_ms={}",
            sequential.as_millis(),
            sequential.as_micros() / FACTS as u128,
            grouped.as_millis()
        );
    }
}
