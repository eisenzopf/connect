//! Pages written per journal delivery and per accept+finish pair, schema v2
//! against schema 1, under WAL and synchronous=FULL.
//!
//! Pages written: with automatic checkpoints off, every page a commit
//! dirties is appended to the WAL as one frame, so the WAL's frame count
//! after a run (read with `PRAGMA wal_checkpoint`) is the pages written.
//! Pages stored: `dbstat` over the journal tables and their indexes.
//!
//! Schema 1 is replayed from its migration (`tests/fixtures/schema1.sql`)
//! with the statements its writers ran: one wide journal row per recipient
//! (UUID `id`, text recipient, conversation, kind, resource, correlation
//! and JSON body), AUTOINCREMENT, and text-keyed operations.
mod common;
use common::*;
use connect_durable::*;
use rusqlite::{params, Connection};
use std::path::Path;

const WARM: usize = 200;
const FACTS: usize = 2_000;
const PAIRS: usize = 2_000;

fn side(path: &Path) -> Connection {
    let c = Connection::open(path).expect("side connection");
    c.busy_timeout(std::time::Duration::from_secs(5))
        .expect("busy");
    c
}

/// Checkpoint and restart the WAL, so the next frames count from zero.
fn reset_wal(c: &Connection) {
    let (busy, _, _): (i64, i64, i64) = c
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .expect("truncate");
    assert_eq!(busy, 0, "checkpoint not blocked");
}

/// Frames in the WAL: pages written since the reset.
fn wal_frames(c: &Connection) -> i64 {
    c.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| r.get(1))
        .expect("passive")
}

fn stored(c: &Connection, names: &[&str]) -> (i64, i64) {
    let list = names
        .iter()
        .map(|n| format!("'{n}'"))
        .collect::<Vec<_>>()
        .join(",");
    c.query_row(
        &format!("SELECT COUNT(*), COALESCE(SUM(pgsize),0) FROM dbstat WHERE name IN ({list})"),
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .expect("dbstat")
}

fn v2_config() -> Config {
    Config {
        group_jobs: 1,
        checkpoint_every: 0,
        ..Config::default()
    }
}

struct Measured {
    written: f64,
    stored_pages: f64,
    stored_bytes: f64,
}

async fn v2_journal(n: usize) -> Measured {
    let path = db(&format!("pages-v2-{n}"));
    let durable = Durable::open(&path, v2_config()).expect("open");
    let fx = fixture(&durable).await;
    let audience = durable
        .write(move |tx| {
            let mut all = vec![member(fx)];
            for i in 1..n {
                all.push(Recipient {
                    recipient: tx.principal(fx.tenant, &format!("identity-{i:04}"))?,
                    epoch: Some(2),
                    membership: Some(Membership { epoch: 2 }),
                });
            }
            Ok(all)
        })
        .await
        .expect("audience")
        .value;
    let audience = std::sync::Arc::new(audience);
    let append = |audience: std::sync::Arc<Vec<Recipient>>| {
        durable
            .write(move |tx| tx.append(&event(fx, EventKind::ConnectionReplaced, None, &audience)))
    };
    for _ in 0..WARM {
        append(audience.clone()).await.expect("warm");
    }
    let c = side(&path);
    reset_wal(&c);
    for _ in 0..FACTS {
        append(audience.clone()).await.expect("append");
    }
    let frames = wal_frames(&c);
    let deliveries = ((WARM + FACTS) * n) as f64;
    let (pages, bytes) = stored(
        &c,
        &["durable_journal_events", "durable_journal_deliveries"],
    );
    Measured {
        written: frames as f64 / (FACTS * n) as f64,
        stored_pages: pages as f64 / deliveries,
        stored_bytes: bytes as f64 / deliveries,
    }
}

fn v1_open(name: &str) -> (std::path::PathBuf, Connection) {
    let path = db(name);
    let c = Connection::open(&path).expect("open");
    c.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0;",
    )
    .expect("pragmas");
    c.execute_batch(include_str!("fixtures/schema1.sql"))
        .expect("schema 1");
    (path, c)
}

fn uuid(n: u64) -> String {
    format!(
        "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
        n.wrapping_mul(2_654_435_761) as u32,
        (n >> 3) & 0xffff,
        n & 0xfff,
        (n >> 7) & 0xfff,
        n.wrapping_mul(0x9E37_79B9_7F4A_7C15) & 0xffff_ffff_ffff
    )
}

/// Schema 1's append: one INSERT of N wide rows per fact.
fn v1_fact(c: &Connection, n: usize, next_id: &mut u64) {
    c.execute_batch("BEGIN IMMEDIATE").expect("begin");
    let mut sql = String::from("INSERT INTO durable_journal(id,recipient,conversation_id,kind,operation_record_id,operation_id,recipient_participant_id,recipient_epoch,resource_kind,resource_id,resource_revision,source_kind,correlation_id,body_json,observed_at) VALUES ");
    let mut values: Vec<rusqlite::types::Value> = Vec::new();
    let conversation = uuid(1);
    let session = uuid(2);
    for i in 0..n {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?,?,NULL,NULL,?,2,'session',?,7,'connect-journal',?,?,?)");
        *next_id += 1;
        values.push(uuid(*next_id).into());
        values.push(format!("identity-{i:04}").into());
        values.push(conversation.clone().into());
        values.push("connection_replaced".to_owned().into());
        values.push(format!("participant-{i:04}").into());
        values.push(session.clone().into());
        values.push(session.clone().into());
        values.push(r#"{"connection_id":"c-1"}"#.to_owned().into());
        values.push(1_765_000_000_000i64.into());
    }
    c.prepare_cached(&sql)
        .expect("prepare")
        .execute(rusqlite::params_from_iter(values))
        .expect("insert");
    c.execute_batch("COMMIT").expect("commit");
}

fn v1_journal(n: usize) -> Measured {
    let (path, c) = v1_open(&format!("pages-v1-{n}"));
    let mut next_id = 0;
    for _ in 0..WARM {
        v1_fact(&c, n, &mut next_id);
    }
    let s = side(&path);
    reset_wal(&s);
    for _ in 0..FACTS {
        v1_fact(&c, n, &mut next_id);
    }
    let frames = wal_frames(&s);
    let deliveries = ((WARM + FACTS) * n) as f64;
    let (pages, bytes) = stored(
        &s,
        &[
            "durable_journal",
            "sqlite_autoindex_durable_journal_1",
            "durable_journal_recipient",
            "sqlite_sequence",
        ],
    );
    Measured {
        written: frames as f64 / (FACTS * n) as f64,
        stored_pages: pages as f64 / deliveries,
        stored_bytes: bytes as f64 / deliveries,
    }
}

#[tokio::test]
async fn pages_written_per_delivery_v2_against_schema_1() {
    for n in [1usize, 4, 16] {
        let v1 = v1_journal(n);
        let v2 = v2_journal(n).await;
        println!(
            "pages recipients={n} written_per_delivery v1={:.3} v2={:.3} ratio={:.2} | stored_pages_per_delivery v1={:.4} v2={:.4} | stored_bytes_per_delivery v1={:.0} v2={:.0}",
            v1.written,
            v2.written,
            v2.written / v1.written,
            v1.stored_pages,
            v2.stored_pages,
            v1.stored_bytes,
            v2.stored_bytes
        );
        assert!(v2.written < v1.written, "recipients={n}");
        assert!(v2.stored_bytes < v1.stored_bytes, "recipients={n}");
    }
}

fn v1_pairs() -> f64 {
    let (path, c) = v1_open("pages-v1-ops");
    let pair = |i: usize| {
        c.execute_batch("BEGIN IMMEDIATE").expect("begin");
        let id: i64 = c
            .prepare_cached("INSERT INTO durable_operations(tenant_id,owner_id,operation_id,command_type,digest,conversation_id,session_id,intent_json,state,attempt,revision,owner_epoch,expires_at,accepted_at) VALUES(?1,?2,?3,?4,?5,?6,?7,NULL,'accepted',1,1,?8,NULL,?9) RETURNING record_id")
            .expect("prepare")
            .query_row(
                params![
                    "tenant-1",
                    "identity-1",
                    uuid(i as u64 + 10_000),
                    "connection.replace",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    uuid(1),
                    uuid(2),
                    "process-12345-1765000000000",
                    1_765_000_000_000i64
                ],
                |r| r.get(0),
            )
            .expect("accept");
        c.execute_batch("COMMIT").expect("commit");
        c.execute_batch("BEGIN IMMEDIATE").expect("begin");
        c.prepare_cached("UPDATE durable_operations SET state='succeeded',code=NULL,outcome_json=NULL,finished_at=?2,revision=revision+1 WHERE record_id=?1 AND attempt=1 AND state IN ('accepted','committing')")
            .expect("prepare")
            .execute(params![id, 1_765_000_000_001i64])
            .expect("finish");
        c.execute_batch("COMMIT").expect("commit");
    };
    for i in 0..WARM {
        pair(i);
    }
    let s = side(&path);
    reset_wal(&s);
    for i in WARM..WARM + PAIRS {
        pair(i);
    }
    wal_frames(&s) as f64 / PAIRS as f64
}

async fn v2_pairs() -> f64 {
    let path = db("pages-v2-ops");
    let durable = Durable::open(&path, v2_config()).expect("open");
    let fx = fixture(&durable).await;
    let pair = |i: usize| {
        let id = uuid(i as u64 + 10_000).into_bytes();
        let durable = &durable;
        async move {
            let handle = durable
                .write(move |tx| tx.accept(intent(fx, &id)).map(accepted))
                .await
                .expect("accept")
                .value;
            durable
                .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
                .await
                .expect("finish");
        }
    };
    for i in 0..WARM {
        pair(i).await;
    }
    let s = side(&path);
    reset_wal(&s);
    for i in WARM..WARM + PAIRS {
        pair(i).await;
    }
    wal_frames(&s) as f64 / PAIRS as f64
}

#[tokio::test]
async fn pages_written_per_accept_finish_pair_v2_against_schema_1() {
    let v1 = v1_pairs();
    let v2 = v2_pairs().await;
    println!(
        "pages accept_finish_pair written_per_pair v1={v1:.3} v2={v2:.3} ratio={:.2}",
        v2 / v1
    );
    assert!(v2 <= v1);
}
