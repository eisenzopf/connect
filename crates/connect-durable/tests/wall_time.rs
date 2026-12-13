//! Release wall time (WAL, synchronous=FULL, checkpoints off the write
//! path). Ignored in debug builds: run with `cargo test --release`.
//!
//! 10,000 accept+finish pairs:
//! - sequential: awaited one by one, group commit on (each job is alone, so
//!   20,000 commits);
//! - group commit at the cap: 512 concurrent callers, so batches fill to
//!   the 256-job cap; every job's acknowledgement latency (queued to
//!   committed) is recorded and p50/p99 reported.
mod common;
use common::*;
use connect_durable::*;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PAIRS: usize = 10_000;
const CALLERS: usize = 512;

fn config() -> Config {
    Config {
        group_jobs: 256,
        group_bytes: 1024 * 1024,
        queue: 4096,
        ..plain()
    }
}

/// One pair; returns the widest group and both acknowledgement latencies.
async fn pair(durable: &Durable, fx: Fixture, i: usize) -> (usize, [Duration; 2]) {
    // Time-ordered IDs, as our SDKs generate (UUIDv7 layout).
    let id = format!("{:016x}{i:016x}", 0x0193_0000_0000_7000u64).into_bytes();
    let queued = Instant::now();
    let accept = durable
        .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
        .await
        .expect("accept");
    let accepted_after = queued.elapsed();
    let handle = accept.value;
    let queued = Instant::now();
    let finish = durable
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
        .await
        .expect("finish");
    (
        accept.group.max(finish.group),
        [accepted_after, queued.elapsed()],
    )
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let at = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[at]
}

async fn sequential() -> (Duration, Vec<Duration>) {
    let durable = Durable::open(&db("wall-seq"), config()).expect("open");
    let fx = fixture(&durable).await;
    let mut latencies = Vec::with_capacity(PAIRS * 2);
    let started = Instant::now();
    for i in 0..PAIRS {
        let (widest, l) = pair(&durable, fx, i).await;
        assert_eq!(widest, 1, "sequential jobs commit alone");
        latencies.extend(l);
    }
    let elapsed = started.elapsed();
    assert_eq!(durable.counters().live_operations, PAIRS as i64);
    durable.close();
    (elapsed, latencies)
}

async fn grouped() -> (Duration, usize, Vec<Duration>) {
    let durable = Arc::new(Durable::open(&db("wall-group"), config()).expect("open"));
    let fx = fixture(&durable).await;
    let started = Instant::now();
    let mut tasks = Vec::new();
    for caller in 0..CALLERS {
        let durable = durable.clone();
        tasks.push(tokio::spawn(async move {
            let mut widest = 0;
            let mut latencies = Vec::new();
            for i in (caller..PAIRS).step_by(CALLERS) {
                let (w, l) = pair(&durable, fx, i).await;
                widest = widest.max(w);
                latencies.extend(l);
            }
            (widest, latencies)
        }));
    }
    let mut widest = 0;
    let mut latencies = Vec::with_capacity(PAIRS * 2);
    for task in tasks {
        let (w, l) = task.await.expect("join");
        widest = widest.max(w);
        latencies.extend(l);
    }
    let elapsed = started.elapsed();
    assert_eq!(durable.counters().live_operations, PAIRS as i64);
    (elapsed, widest, latencies)
}

#[cfg_attr(debug_assertions, ignore = "release-only wall-time measurement")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_thousand_accept_finish_pairs() {
    let (seq_elapsed, mut seq_lat) = sequential().await;
    let (group_elapsed, widest, mut group_lat) = grouped().await;
    seq_lat.sort_unstable();
    group_lat.sort_unstable();
    println!(
        "wall_time pairs={PAIRS} sequential_ms={} sequential_ack_p50_us={} sequential_ack_p99_us={} group{CALLERS}_ms={} widest_group={widest} group_ack_p50_us={} group_ack_p99_us={}",
        seq_elapsed.as_millis(),
        percentile(&seq_lat, 0.50).as_micros(),
        percentile(&seq_lat, 0.99).as_micros(),
        group_elapsed.as_millis(),
        percentile(&group_lat, 0.50).as_micros(),
        percentile(&group_lat, 0.99).as_micros(),
    );
    assert!(widest > 1, "concurrent callers share commits");
    assert!(widest <= 256, "the group cap holds: {widest}");
}
