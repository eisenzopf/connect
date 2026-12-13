//! The operation-ID unique index at carrier size (run explicitly:
//! `cargo test --release --test op_index -- --ignored --nocapture`).
//!
//! 10 million existing operations, then accepts with a cold page cache, for
//! time-ordered IDs (UUIDv7 layout, as our SDKs generate) and random IDs (a
//! third-party client). Per accept: latency (lone job, WAL,
//! `synchronous=FULL`), VM steps and pages written (WAL frames).
//!
//! Cold cache: the file is closed after the bulk load and reopened, so
//! SQLite's page cache is empty. The OS cache is dropped with `purge` when
//! the process may (it needs root on macOS); the result says which.
mod common;
use common::*;
use connect_durable::*;
use rusqlite::{params, Connection};
use std::path::Path;
use std::time::{Duration, Instant};

const EXISTING: i64 = 10_000_000;
const OWNERS: usize = 10_000;
const ACCEPTS: usize = 1_000;

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ids {
    TimeOrdered,
    Random,
}

/// The n-th operation ID: 16 bytes. Time-ordered: a UUIDv7-like layout, a
/// 48-bit millisecond clock that advances every 64 IDs, version nibble,
/// then a counter. Random: 16 random bytes.
fn operation_id(ids: Ids, n: u64, rng: &mut Lcg) -> [u8; 16] {
    // The variant bits overwrite the top of the counter, which stays far
    // below 2^56.
    let mut id = [0u8; 16];
    match ids {
        Ids::TimeOrdered => {
            let ms = 1_765_000_000_000u64 + n / 64;
            id[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
            id[6] = 0x70;
            id[8..16].copy_from_slice(&n.to_be_bytes());
            id[8] = 0x80 | (id[8] & 0x3F);
        }
        Ids::Random => {
            id[..8].copy_from_slice(&rng.next().to_be_bytes());
            id[8..].copy_from_slice(&rng.next().to_be_bytes());
        }
    }
    id
}

fn bulk_load(path: &Path, ids: Ids, owners: &[PrincipalKey]) -> Duration {
    let started = Instant::now();
    let mut c = Connection::open(path).expect("open");
    c.execute_batch("PRAGMA synchronous=OFF; PRAGMA cache_size=-2000000;")
        .expect("pragmas");
    let mut rng = Lcg(0x1D5 + ids as u64);
    let digest = [7u8; 32];
    let batch = 200_000;
    let mut op = 0i64;
    while op < EXISTING {
        let tx = c.transaction().expect("tx");
        {
            let mut insert = tx
                .prepare_cached("INSERT INTO durable_operations(op_k,tenant_k,owner_k,operation_id,command,digest,session_k,state,code,revision,owner_epoch,terminal_reserve,expires_at,accepted_at,finished_at) VALUES(?1,?2,?3,?4,2,?5,NULL,3,NULL,2,1,2,NULL,?6,?6)")
                .expect("prepare");
            for _ in 0..batch {
                op += 1;
                let owner = owners[(rng.next() % owners.len() as u64) as usize];
                let id = operation_id(ids, op as u64, &mut rng);
                insert
                    .execute(params![
                        op,
                        owner.tenant().get(),
                        owner.get(),
                        &id[..],
                        &digest[..],
                        1_765_000_000_000i64 + op
                    ])
                    .expect("insert");
            }
        }
        tx.commit().expect("commit");
        let _: i64 = c
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
            .expect("checkpoint");
    }
    drop(c);
    started.elapsed()
}

/// Try to drop the OS file cache. Returns what happened.
fn drop_os_cache() -> String {
    match std::process::Command::new("purge").output() {
        Ok(out) if out.status.success() => "purge: dropped".into(),
        Ok(out) => format!(
            "purge: not permitted (exit {:?}); OS cache not dropped",
            out.status.code()
        ),
        Err(_) => "purge: unavailable; OS cache not dropped".into(),
    }
}

struct Run {
    p50: Duration,
    p99: Duration,
    max: Duration,
    first_100_mean: Duration,
    vm_steps: f64,
    pages_written: f64,
}

async fn accepts(path: &Path, ids: Ids, owners: &[PrincipalKey], meter: bool, from: u64) -> Run {
    let config = Config {
        group_jobs: 1,
        checkpoint_every: 0,
        meter,
        ..metered()
    };
    let durable = Durable::open(path, config).expect("open");
    let side = Connection::open(path).expect("side");
    let _: i64 = side
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
        .expect("truncate");
    let mut rng = Lcg(0xACC + ids as u64 + from);
    let mut latencies = Vec::with_capacity(ACCEPTS);
    let mut steps = 0u64;
    for i in 0..ACCEPTS {
        let owner = owners[(rng.next() % owners.len() as u64) as usize];
        let id = operation_id(ids, from + i as u64, &mut rng).to_vec();
        let started = Instant::now();
        let done = durable
            .write(move |tx| {
                tx.accept(AcceptIntent {
                    owner,
                    operation_id: &id,
                    command: Command::ConnectionReplace,
                    digest: &DIGEST,
                    session: None,
                    terminal_reserve: Some(2),
                    expires_at: None,
                })
                .map(accepted)
            })
            .await
            .expect("accept");
        latencies.push(started.elapsed());
        steps += done.cost.vm_steps;
    }
    let frames: i64 = side
        .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| r.get(1))
        .expect("frames");
    durable.close();
    let first_100_mean = latencies[..100].iter().sum::<Duration>() / 100;
    let mut sorted = latencies.clone();
    sorted.sort_unstable();
    Run {
        p50: sorted[ACCEPTS / 2],
        p99: sorted[ACCEPTS * 99 / 100],
        max: sorted[ACCEPTS - 1],
        first_100_mean,
        vm_steps: steps as f64 / ACCEPTS as f64,
        pages_written: frames as f64 / ACCEPTS as f64,
    }
}

#[ignore = "builds two 10-million-row files; run explicitly in release"]
#[tokio::test]
async fn operation_id_index_at_ten_million_rows_cold() {
    for ids in [Ids::TimeOrdered, Ids::Random] {
        let path = db(&format!("op-index-{ids:?}"));
        let durable = Durable::open(&path, plain()).expect("open");
        let fx = fixture(&durable).await;
        let owners = principals(&durable, fx, "owner", OWNERS).await;
        durable.close();
        let load = bulk_load(&path, ids, &owners);
        let bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let cache = drop_os_cache();
        let cold = accepts(&path, ids, &owners, false, EXISTING as u64 + 1).await;
        let cache_metered = drop_os_cache();
        let metered_run = accepts(
            &path,
            ids,
            &owners,
            true,
            EXISTING as u64 + 1 + ACCEPTS as u64,
        )
        .await;
        println!(
            "op_index ids={ids:?} existing={EXISTING} file_mb={} load_s={:.1} {cache} cold_accept_p50_us={} p99_us={} max_us={} first100_mean_us={} pages_written/accept={:.2} | metered reopen ({cache_metered}): vm_steps/accept={:.1} pages_written/accept={:.2}",
            bytes / 1_000_000,
            load.as_secs_f64(),
            cold.p50.as_micros(),
            cold.p99.as_micros(),
            cold.max.as_micros(),
            cold.first_100_mean.as_micros(),
            cold.pages_written,
            metered_run.vm_steps,
            metered_run.pages_written,
        );
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }
}
