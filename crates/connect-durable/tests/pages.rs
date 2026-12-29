//! Journal layout acceptance (release; run with `--release --ignored` off):
//! statements, VM steps and pages written per fact at 1, 16 and 256
//! recipients, with facts spread over 1,000 active conversations, for the
//! v2 recipient-clustered layout and the v3 sequence-clustered layout, and
//! the catch-up read cost per recipient for both. WAL, `synchronous=FULL`,
//! automatic checkpoints off (as the writer runs), one transaction per fact.
//!
//! - Pages written: every page a commit dirties is one WAL frame, so the
//!   WAL's frame count over the measured window (`PRAGMA wal_checkpoint`)
//!   divided by the facts is pages written per fact.
//! - Pages stored: `dbstat` over the journal tables and their indexes.
//! - Statements and VM steps: SQLite's trace hook and a period-1 progress
//!   handler on the writing connection (data statements only).
//!
//! Both layouts are driven by the same raw statements the writer issues
//! (`journal.rs`), so only the clustering differs. The v3 writer itself is
//! then measured through `Durable` to confirm the harness.
mod common;
use common::*;
use connect_durable::*;
use rusqlite::types::Value;
use rusqlite::{params, Connection};
use std::cell::Cell;
use std::time::Instant;

const CONVERSATIONS: usize = 1_000;
const PRINCIPALS: i64 = 20_000;
const READERS: usize = 200;

thread_local! {
    static STATEMENTS: Cell<u64> = const { Cell::new(0) };
    static STEPS: Cell<u64> = const { Cell::new(0) };
}

fn traced(sql: &str) {
    let head = sql.trim_start().to_ascii_uppercase();
    if !(head.starts_with("BEGIN") || head.starts_with("COMMIT")) {
        STATEMENTS.set(STATEMENTS.get() + 1);
    }
}

fn meter(c: &mut Connection) {
    c.trace(Some(traced));
    c.progress_handler(
        1,
        Some(|| {
            STEPS.set(STEPS.get() + 1);
            false
        }),
    );
}

fn unmeter(c: &mut Connection) {
    c.trace(None);
    c.progress_handler(1, None::<fn() -> bool>);
}

fn snapshot() -> (u64, u64) {
    (STATEMENTS.get(), STEPS.get())
}

/// A small deterministic generator, so runs compare.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Layout {
    /// v2: deliveries PRIMARY KEY (recipient_k, seq); events by seq only.
    RecipientClustered,
    /// v3: deliveries PRIMARY KEY (seq, recipient_k); events by seq plus an
    /// index (conversation_k, seq).
    SeqClustered,
    /// Candidate small-fanout fast path on v3: up to two recipients are
    /// stored inline on the event row (`r1,e1,r2,e2`) and get no delivery
    /// rows; larger fanouts use the v3 deliveries table.
    SeqInline,
}

const EVENTS: &str = "CREATE TABLE events (
 seq INTEGER PRIMARY KEY, tenant_k INTEGER NOT NULL, conversation_k INTEGER NOT NULL,
 kind INTEGER NOT NULL, op_k INTEGER, resource_kind INTEGER NOT NULL,
 resource_k INTEGER NOT NULL, resource_revision INTEGER NOT NULL,
 source_kind INTEGER NOT NULL, correlation BLOB NOT NULL, body BLOB,
 observed_at INTEGER NOT NULL, delivery_total INTEGER NOT NULL);";

fn create(c: &Connection, layout: Layout) {
    c.execute_batch(EVENTS).expect("events");
    if layout == Layout::SeqInline {
        c.execute_batch(
            "ALTER TABLE events ADD COLUMN r1 INTEGER; ALTER TABLE events ADD COLUMN e1 INTEGER;
             ALTER TABLE events ADD COLUMN r2 INTEGER; ALTER TABLE events ADD COLUMN e2 INTEGER;",
        )
        .expect("inline columns");
    }
    match layout {
        Layout::RecipientClustered => c
            .execute_batch(
                "CREATE TABLE deliveries (recipient_k INTEGER NOT NULL, seq INTEGER NOT NULL, recipient_epoch INTEGER NOT NULL, PRIMARY KEY(recipient_k,seq)) WITHOUT ROWID;",
            )
            .expect("deliveries"),
        Layout::SeqClustered | Layout::SeqInline => c
            .execute_batch(
                "CREATE INDEX events_conversation ON events(conversation_k,seq);
                 CREATE TABLE deliveries (seq INTEGER NOT NULL, recipient_k INTEGER NOT NULL, recipient_epoch INTEGER NOT NULL, PRIMARY KEY(seq,recipient_k)) WITHOUT ROWID;",
            )
            .expect("deliveries"),
    }
}

/// Each conversation's members: `n` distinct principals drawn from a pool
/// of 20,000, so a recipient belongs to about `1000 n / 20000`
/// conversations.
fn audiences(n: usize, rng: &mut Lcg) -> Vec<Vec<i64>> {
    (0..CONVERSATIONS)
        .map(|_| {
            let mut members: Vec<i64> = Vec::with_capacity(n);
            while members.len() < n {
                let p = 1 + rng.below(PRINCIPALS as u64) as i64;
                if !members.contains(&p) {
                    members.push(p);
                }
            }
            members
        })
        .collect()
}

struct Writer<'c> {
    c: &'c Connection,
    layout: Layout,
    seq: i64,
    total: i64,
}

impl Writer<'_> {
    fn fact(&mut self, conversation: usize, members: &[i64]) {
        self.seq += 1;
        self.total += members.len() as i64;
        let seq = self.seq;
        self.c.execute_batch("BEGIN IMMEDIATE").expect("begin");
        let inline = self.layout == Layout::SeqInline && members.len() <= 2;
        let (r1, r2) = if inline {
            (members.first().copied(), members.get(1).copied())
        } else {
            (None, None)
        };
        let epoch = |r: Option<i64>| r.map(|_| 1i64);
        if self.layout == Layout::SeqInline {
            self.c
                .prepare_cached("INSERT INTO events(seq,tenant_k,conversation_k,kind,op_k,resource_kind,resource_k,resource_revision,source_kind,correlation,body,observed_at,delivery_total,r1,e1,r2,e2) VALUES(?1,1,?2,6,NULL,2,?3,7,1,?4,?5,?6,?7,?8,?9,?10,?11)")
                .expect("prepare")
                .execute(params![
                    seq,
                    conversation as i64 + 1,
                    conversation as i64 + 1,
                    &seq.to_be_bytes()[..],
                    &b"\x01\x02connection c-1"[..],
                    1_765_000_000_000i64 + seq,
                    self.total,
                    r1,
                    epoch(r1),
                    r2,
                    epoch(r2)
                ])
                .expect("event");
        } else {
            self.c
                .prepare_cached("INSERT INTO events(seq,tenant_k,conversation_k,kind,op_k,resource_kind,resource_k,resource_revision,source_kind,correlation,body,observed_at,delivery_total) VALUES(?1,1,?2,6,NULL,2,?3,7,1,?4,?5,?6,?7)")
                .expect("prepare")
                .execute(params![
                    seq,
                    conversation as i64 + 1,
                    conversation as i64 + 1,
                    &seq.to_be_bytes()[..],
                    &b"\x01\x02connection c-1"[..],
                    1_765_000_000_000i64 + seq,
                    self.total
                ])
                .expect("event");
        }
        if inline {
            self.c.execute_batch("COMMIT").expect("commit");
            return;
        }
        for chunk in members.chunks(256) {
            let mut sql = String::from("INSERT INTO deliveries(");
            sql.push_str(match self.layout {
                Layout::RecipientClustered => "recipient_k,seq",
                Layout::SeqClustered | Layout::SeqInline => "seq,recipient_k",
            });
            sql.push_str(",recipient_epoch) VALUES ");
            let mut values = Vec::with_capacity(chunk.len() * 3);
            for (i, member) in chunk.iter().enumerate() {
                if i > 0 {
                    sql.push(',');
                }
                sql.push_str("(?,?,?)");
                match self.layout {
                    Layout::RecipientClustered => {
                        values.push(Value::Integer(*member));
                        values.push(Value::Integer(seq));
                    }
                    Layout::SeqClustered | Layout::SeqInline => {
                        values.push(Value::Integer(seq));
                        values.push(Value::Integer(*member));
                    }
                }
                values.push(Value::Integer(1));
            }
            self.c
                .prepare_cached(&sql)
                .expect("prepare")
                .execute(rusqlite::params_from_iter(values))
                .expect("deliveries");
        }
        self.c.execute_batch("COMMIT").expect("commit");
    }
}

fn wal_frames(c: &Connection) -> i64 {
    c.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| r.get(1))
        .expect("passive")
}

fn truncate(c: &Connection) {
    let busy: i64 = c
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
        .expect("truncate");
    assert_eq!(busy, 0);
}

fn stored_pages(c: &Connection) -> i64 {
    c.query_row(
        "SELECT COUNT(*) FROM dbstat WHERE name IN ('events','events_conversation','deliveries')",
        [],
        |r| r.get(0),
    )
    .expect("dbstat")
}

struct Measured {
    statements: f64,
    vm_steps: f64,
    pages_written: f64,
    stored_pages_per_fact: f64,
    read_statements: f64,
    read_steps: f64,
    read_rows: f64,
    read_us: f64,
}

fn run(layout: Layout, n: usize) -> Measured {
    let (warm, measured) = match n {
        1 | 2 => (20_000, 5_000),
        16 => (20_000, 5_000),
        _ => (3_000, 500),
    };
    let path = db(&format!("layout-{layout:?}-{n}"));
    let mut c = Connection::open(&path).expect("open");
    c.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; PRAGMA synchronous=OFF;",
    )
    .expect("pragmas");
    create(&c, layout);
    let mut rng = Lcg(0xFACE + n as u64);
    let members = audiences(n, &mut rng);
    let mut writer = Writer {
        c: &c,
        layout,
        seq: 0,
        total: 0,
    };
    for i in 0..warm {
        let conversation = rng.below(CONVERSATIONS as u64) as usize;
        writer.fact(conversation, &members[conversation]);
        if i % 2_000 == 1_999 {
            truncate(writer.c);
        }
    }
    let cursor = writer.seq;
    let seq = writer.seq;
    let total = writer.total;
    truncate(&c);
    // The measured window: synchronous=FULL, one commit per fact, a fresh
    // WAL so its frames are this window's pages.
    c.execute_batch("PRAGMA synchronous=FULL;").expect("full");
    meter(&mut c);
    let before = snapshot();
    let mut writer = Writer {
        c: &c,
        layout,
        seq,
        total,
    };
    for _ in 0..measured {
        let conversation = rng.below(CONVERSATIONS as u64) as usize;
        writer.fact(conversation, &members[conversation]);
    }
    let after = snapshot();
    unmeter(&mut c);
    let frames = wal_frames(&c);
    let facts = measured as f64;
    let stored = stored_pages(&c) as f64 / (warm + measured) as f64;
    truncate(&c);
    drop(c);

    // Catch-up: READERS recipients, each a member of at least one
    // conversation, read everything after the window's start, on a fresh
    // connection (cold SQLite page cache).
    let mut c = Connection::open(&path).expect("reopen");
    let mut readers: Vec<(i64, Vec<i64>)> = Vec::new();
    let mut pick = Lcg(0xBEEF + n as u64);
    while readers.len() < READERS {
        let conversation = pick.below(CONVERSATIONS as u64) as usize;
        let who = members[conversation][pick.below(n as u64) as usize];
        if readers.iter().any(|(r, _)| *r == who) {
            continue;
        }
        let theirs: Vec<i64> = members
            .iter()
            .enumerate()
            .filter(|(_, m)| m.contains(&who))
            .map(|(i, _)| i as i64 + 1)
            .collect();
        readers.push((who, theirs));
    }
    meter(&mut c);
    let before_read = snapshot();
    let started = Instant::now();
    let mut rows = 0u64;
    for (who, conversations) in &readers {
        match layout {
            Layout::RecipientClustered => {
                let mut q = c
                    .prepare_cached("SELECT e.seq,d.recipient_epoch,e.conversation_k,e.kind,e.body FROM deliveries d JOIN events e ON e.seq=d.seq WHERE d.recipient_k=?1 AND d.seq>?2 ORDER BY d.seq LIMIT 1000")
                    .expect("prepare");
                rows += q
                    .query_map(params![who, cursor], |r| r.get::<_, i64>(0))
                    .expect("query")
                    .count() as u64;
            }
            Layout::SeqClustered => {
                let mut q = c
                    .prepare_cached("SELECT e.seq,d.recipient_epoch,e.conversation_k,e.kind,e.body FROM events e JOIN deliveries d ON d.seq=e.seq AND d.recipient_k=?1 WHERE e.conversation_k=?2 AND e.seq>?3 ORDER BY e.seq LIMIT 1000")
                    .expect("prepare");
                for conversation in conversations {
                    rows += q
                        .query_map(params![who, conversation, cursor], |r| r.get::<_, i64>(0))
                        .expect("query")
                        .count() as u64;
                }
            }
            Layout::SeqInline => {
                let mut q = c
                    .prepare_cached("SELECT e.seq,coalesce(d.recipient_epoch,CASE WHEN e.r1=?1 THEN e.e1 ELSE e.e2 END),e.conversation_k,e.kind,e.body FROM events e LEFT JOIN deliveries d ON d.seq=e.seq AND d.recipient_k=?1 WHERE e.conversation_k=?2 AND e.seq>?3 AND (e.r1=?1 OR e.r2=?1 OR d.recipient_k IS NOT NULL) ORDER BY e.seq LIMIT 1000")
                    .expect("prepare");
                for conversation in conversations {
                    rows += q
                        .query_map(params![who, conversation, cursor], |r| r.get::<_, i64>(0))
                        .expect("query")
                        .count() as u64;
                }
            }
        }
    }
    let elapsed = started.elapsed();
    let after_read = snapshot();
    unmeter(&mut c);
    let readers_n = READERS as f64;
    Measured {
        statements: (after.0 - before.0) as f64 / facts,
        vm_steps: (after.1 - before.1) as f64 / facts,
        pages_written: frames as f64 / facts,
        stored_pages_per_fact: stored,
        read_statements: (after_read.0 - before_read.0) as f64 / readers_n,
        read_steps: (after_read.1 - before_read.1) as f64 / readers_n,
        read_rows: rows as f64 / readers_n,
        read_us: elapsed.as_micros() as f64 / readers_n,
    }
}

#[cfg_attr(debug_assertions, ignore = "release-only page measurement")]
#[test]
fn pages_per_fact_v2_recipient_clustered_against_v3_seq_clustered() {
    for n in [1usize, 2, 16, 256] {
        let v2 = run(Layout::RecipientClustered, n);
        let v3 = run(Layout::SeqClustered, n);
        let inline = run(Layout::SeqInline, n);
        assert_eq!(inline.read_rows, v3.read_rows, "same entries at {n}");
        assert_eq!(v2.read_rows, v3.read_rows, "same entries at {n}");
        for (name, r) in [
            ("v2_recipient_clustered", &v2),
            ("v3_seq_clustered", &v3),
            ("v3_inline_small_fanout", &inline),
        ] {
            println!(
                "layout recipients={n} {name} statements/fact={:.2} vm_steps/fact={:.1} pages_written/fact={:.3} stored_pages/fact={:.3} catchup_statements/recipient={:.2} catchup_vm_steps/recipient={:.1} catchup_rows/recipient={:.1} catchup_us/recipient={:.1}",
                r.statements, r.vm_steps, r.pages_written, r.stored_pages_per_fact,
                r.read_statements, r.read_steps, r.read_rows, r.read_us
            );
        }
        assert_eq!(v2.statements, 2.0);
        assert_eq!(v3.statements, 2.0);
        if n >= 16 {
            assert!(
                v3.pages_written < v2.pages_written,
                "seq clustering writes fewer pages at {n}"
            );
        }
    }
}

/// The v3 writer itself, through `Durable`: data statements, VM steps and
/// pages written per fact over 1,000 conversations, plus an accept+finish
/// pair.
#[cfg_attr(debug_assertions, ignore = "release-only page measurement")]
#[tokio::test]
async fn pages_per_fact_through_the_v3_writer() {
    for n in [1usize, 2, 16, 256] {
        let path = db(&format!("pages-writer-{n}"));
        let durable = Durable::open(
            &path,
            Config {
                group_jobs: 1,
                checkpoint_every: 0,
                ..metered()
            },
        )
        .expect("open");
        let fx = fixture(&durable).await;
        let pool = principals(&durable, fx, "p", 2_000).await;
        let conversations: Vec<ConversationKey> = {
            let keys: Vec<ConversationKey> = (0..CONVERSATIONS)
                .map(|_| fx.new_conversation_key())
                .collect();
            let k2 = keys.clone();
            durable
                .write(move |tx| {
                    for key in &k2 {
                        tx.new_conversation(fx.tenant, *key)?;
                    }
                    Ok(())
                })
                .await
                .expect("conversations");
            keys
        };
        let mut rng = Lcg(0xC0DE + n as u64);
        let audiences: Vec<Vec<PrincipalKey>> = (0..CONVERSATIONS)
            .map(|_| {
                let mut m: Vec<PrincipalKey> = Vec::new();
                while m.len() < n {
                    let p = pool[rng.below(pool.len() as u64) as usize];
                    if !m.contains(&p) {
                        m.push(p);
                    }
                }
                m
            })
            .collect();
        let (warm, measured) = if n == 256 { (500, 300) } else { (2_000, 2_000) };
        let side = Connection::open(&path).expect("side");
        let mut steps = 0u64;
        let mut statements = 0u64;
        let mut frames = 0i64;
        for i in 0..warm + measured {
            if i == warm {
                truncate(&side);
            }
            let at = rng.below(CONVERSATIONS as u64) as usize;
            let conversation = conversations[at];
            let who = audiences[at].clone();
            let done = durable
                .write(move |tx| {
                    let r: Vec<Recipient> = who
                        .iter()
                        .map(|p| Recipient {
                            recipient: *p,
                            epoch: None,
                            membership: None,
                        })
                        .collect();
                    let mut e = event(fx, EventKind::ConnectionReplaced, None, &r);
                    e.conversation = conversation;
                    #[cfg(feature = "test-support")]
                    {
                        let (result, sql) = statement_probe::count_here(|| tx.append(&e));
                        // A later cheap append cannot mask an extra write,
                        // trigger, or lookup on this particular append.
                        assert_eq!(sql.writes, 2, "{n} recipients: {sql:?}");
                        assert_eq!(sql.reads, 0, "{n} recipients: {sql:?}");
                        assert_eq!((sql.triggers, sql.bodies), (0, 0), "{sql:?}");
                        result
                    }
                    #[cfg(not(feature = "test-support"))]
                    tx.append(&e)
                })
                .await
                .expect("append");
            assert_eq!(done.cost.data_statements(), 2, "{n} recipients at {i}");
            if i >= warm {
                steps += done.cost.vm_steps;
                statements += done.cost.data_statements();
            }
        }
        frames += wal_frames(&side);
        println!(
            "writer recipients={n} data_statements/fact={:.2} vm_steps/fact={:.1} pages_written/fact={:.3}",
            statements as f64 / measured as f64,
            steps as f64 / measured as f64,
            frames as f64 / measured as f64
        );
        assert_eq!(statements, 2 * measured as u64);
    }
    // An accept+finish pair (two commits).
    let path = db("pages-writer-pairs");
    let durable = Durable::open(
        &path,
        Config {
            group_jobs: 1,
            checkpoint_every: 0,
            ..metered()
        },
    )
    .expect("open");
    let fx = fixture(&durable).await;
    let side = Connection::open(&path).expect("side");
    let pairs = 2_000;
    for i in 0..pairs * 2 {
        if i == pairs {
            truncate(&side);
        }
        let id = format!("{:016x}", 0x0190_0000_0000_0000u64 + i as u64).into_bytes();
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
    println!(
        "writer accept+finish pages_written/pair={:.3}",
        wal_frames(&side) as f64 / pairs as f64
    );
}
