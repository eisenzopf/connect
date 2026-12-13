//! Release wall time of 10,000 accept-plus-finish pairs, each its own
//! transaction (20,000 commits, WAL, synchronous=FULL), awaited one by one.
//! Ignored in debug builds: run with `cargo test --release`.
mod common;
use common::*;
use connect_durable::*;
use std::time::{Duration, Instant};

const PAIRS: usize = 10_000;
/// Generous ceiling for a shared developer Mac; the measured value is printed.
const CEILING: Duration = Duration::from_secs(20);

async fn run(config: Config, name: &str) -> (Duration, Cost) {
    let durable = Durable::open(&db(name), config).expect("open");
    let started = Instant::now();
    let mut total = Cost::default();
    for i in 0..PAIRS {
        let key = key(&format!("op-{i}"));
        let done = durable
            .write(move |tx| tx.accept(intent(&key)).map(accepted))
            .await
            .expect("accept");
        total = total + done.cost;
        let handle = done.value;
        let done = durable
            .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
            .await
            .expect("finish");
        total = total + done.cost;
    }
    let elapsed = started.elapsed();
    durable.close();
    (elapsed, total)
}

#[cfg_attr(debug_assertions, ignore = "release-only wall-time measurement")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ten_thousand_accept_finish_pairs() {
    let (plain, _) = run(Config::default(), "wall-plain").await;
    let (metered_time, cost) = run(metered(), "wall-metered").await;
    println!(
        "wall_time pairs={PAIRS} unmetered_ms={} per_pair_us={} metered_ms={} data_statements={} vm_steps={}",
        plain.as_millis(),
        plain.as_micros() / PAIRS as u128,
        metered_time.as_millis(),
        cost.data_statements(),
        cost.vm_steps
    );
    assert_eq!(cost.data_statements(), 2 * PAIRS as u64);
    assert!(plain < CEILING, "{plain:?}");
}
