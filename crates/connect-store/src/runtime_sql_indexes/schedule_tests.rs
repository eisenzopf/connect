//! Component probes use the exact production statements, populated with
//! disposable metadata. No live credentials or application writer are used.
use super::*;
use crate::records::retention::PENDING_SELECTION;
use rusqlite::StatementStatus;
use std::sync::atomic::{AtomicUsize, Ordering};

const PRIOR: &str = "SELECT uuid FROM (
    SELECT uuid,0 AS priority,cutoff AS due FROM record_retention_jobs WHERE state='pending'
    UNION ALL SELECT uuid,1,retention_due FROM session_records r WHERE deleted=0
    AND retention_due<=?1 AND NOT EXISTS(
        SELECT 1 FROM record_retention_jobs j WHERE j.uuid=r.uuid AND j.state='pending')
    ) ORDER BY priority,due,uuid LIMIT ?2";

fn fixture(indexed: bool) -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("
        CREATE TABLE sessions(id TEXT PRIMARY KEY,conversation_id TEXT,created_at INT,state TEXT);
        CREATE INDEX sessions_conversation_created ON sessions(conversation_id,created_at,id);
        CREATE TABLE operations(record_id TEXT PRIMARY KEY,conversation_id TEXT,created_at INT,ledger_version INT,state TEXT);
        CREATE INDEX operations_conversation ON operations(conversation_id,created_at,record_id);
        CREATE TABLE voice_calls(conversation_id TEXT,state TEXT);
        CREATE TABLE sip_legs(conversation_id TEXT,state TEXT);
        CREATE TABLE session_records(uuid TEXT PRIMARY KEY,deleted INT,retention_due INT);
        CREATE INDEX record_retention_due ON session_records(retention_due,uuid) WHERE deleted=0 AND retention_due IS NOT NULL;
        CREATE TABLE record_retention_jobs(uuid TEXT,cutoff INT,state TEXT);
        CREATE UNIQUE INDEX one_pending_record_retention ON record_retention_jobs(uuid) WHERE state='pending';
    ").unwrap();
    for sql in INDEXES.split(';') {
        if sql.contains("idle_open_voice")
            || sql.contains("idle_open_sip")
            || (indexed
                && [
                    "pending_retention_order",
                    "idle_open_sessions",
                    "idle_open_operations",
                ]
                .iter()
                .any(|name| sql.contains(name)))
        {
            db.execute_batch(sql).unwrap();
        }
    }
    db
}

fn read(db: &Connection, query: &str, limit: i64) -> (Vec<String>, i32) {
    let mut statement = db.prepare(query).unwrap();
    let rows = statement
        .query_map([6, limit], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    (rows, statement.get_status(StatementStatus::VmStep))
}

#[test]
fn retention_priority_and_vm_steps_are_independent_of_due_and_pending_backlog() {
    for n in [100, 10_000, 50_000] {
        let db = fixture(true);
        db.execute_batch(&format!("
            WITH RECURSIVE t(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM t WHERE n<{n})
            INSERT INTO session_records SELECT printf('r%06d',n), n%23=0, CASE WHEN n%29!=0 THEN n%8 END FROM t;
            INSERT INTO record_retention_jobs VALUES('r000001',3,'applied'),('r000004',7,'superseded');
        ")).unwrap();
        for (profile, sql) in [
            ("due", ""),
            ("interleaved", "INSERT INTO record_retention_jobs SELECT uuid,8-retention_due,'pending' FROM session_records WHERE uuid<'r000012';"),
            ("pending", "INSERT INTO record_retention_jobs SELECT uuid,9-retention_due,'pending' FROM session_records WHERE uuid>='r000012' AND deleted=0 AND retention_due IN (0,2,4,6);")
        ] {
            db.execute_batch(sql).unwrap();
            for limit in [1,7,32] {
                let (before, previous) = read(&db, PRIOR, limit);
                let (after, steps) = read(&db, PENDING_SELECTION, limit);
                assert_eq!(after,before,"{profile} {n} limit {limit}");
                assert_eq!(after.len(),limit as usize);
                assert!(steps < 4_000, "selection examined the backlog: {steps}");
                if n >= 10_000 {
                    assert!(previous > steps*20, "counter {previous}, new {steps}");
                }
                if limit == 32 {
                    println!("retention {profile} rows={n} prior={previous} bounded={steps}");
                }
            }
        }
    }
}

fn blocker_cost(db: &Connection) -> (bool, usize) {
    let count = Arc::new(AtomicUsize::new(0));
    let steps = count.clone();
    db.progress_handler(
        1,
        Some(move || {
            steps.fetch_add(1, Ordering::Relaxed);
            false
        }),
    );
    let allowed = crate::sessions::ensure_conversation_closable(db, "c").is_ok();
    db.progress_handler(0, None::<fn() -> bool>);
    (allowed, count.load(Ordering::Relaxed))
}

#[test]
fn idle_blockers_ignore_only_terminal_history_at_bounded_cost() {
    for n in [100, 10_000, 50_000] {
        let db = fixture(true);
        db.execute_batch(&format!("
            WITH RECURSIVE t(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM t WHERE n<{n})
            INSERT INTO sessions SELECT 's'||n,'c',n,'ended' FROM t;
            INSERT INTO operations SELECT 'o'||id,conversation_id,created_at,1,'completed' FROM sessions;
            INSERT INTO operations VALUES('legacy','c',1,0,'unknown'),('other','d',1,1,'accepted');
        ")).unwrap();
        let (allowed, steps) = blocker_cost(&db);
        assert!(
            allowed && steps < 200,
            "rows={n} allowed={allowed} cost={steps}"
        );
        for (table, state, terminal) in [
            ("sessions", "accepted", "ended"),
            ("operations", "unknown", "failed"),
        ] {
            db.execute_batch(&format!(
                "UPDATE {table} SET state='{state}' WHERE conversation_id='c' AND created_at=2"
            ))
            .unwrap();
            assert!(!blocker_cost(&db).0);
            db.execute_batch(&format!(
                "UPDATE {table} SET state='{terminal}' WHERE conversation_id='c' AND created_at=2"
            ))
            .unwrap();
            assert!(blocker_cost(&db).0);
        }
        db.execute_batch("DROP INDEX idle_open_sessions; DROP INDEX idle_open_operations;")
            .unwrap();
        let (allowed, old) = blocker_cost(&db);
        assert!(allowed && old > steps * 10);
        println!("blockers rows={n} prior={old} bounded={steps}");
    }
}

#[test]
fn scheduling_partial_indexes_keep_one_statement_and_bounded_write_cost() {
    let prior = fixture(false);
    let indexed = fixture(true);
    for (name, sql) in [
        (
            "session enter",
            "INSERT INTO sessions VALUES('s','c',1,'accepted')",
        ),
        (
            "operation enter",
            "INSERT INTO operations VALUES('o','c',1,1,'accepted')",
        ),
        (
            "retention enter",
            "INSERT INTO record_retention_jobs VALUES('r',1,'pending')",
        ),
        (
            "session exit",
            "UPDATE sessions SET state='ended' WHERE id='s'",
        ),
        (
            "operation exit",
            "UPDATE operations SET state='completed' WHERE record_id='o'",
        ),
        (
            "retention exit",
            "UPDATE record_retention_jobs SET state='applied' WHERE uuid='r'",
        ),
        (
            "session closed",
            "INSERT INTO sessions VALUES('t','c',2,'ended')",
        ),
        (
            "operation closed",
            "INSERT INTO operations VALUES('p','c',2,1,'completed')",
        ),
    ] {
        let write = |db: &Connection| {
            let mut statement = db.prepare(sql).unwrap();
            assert_eq!(statement.execute([]).unwrap(), 1);
            statement.get_status(StatementStatus::VmStep)
        };
        let before = write(&prior);
        let after = write(&indexed);
        println!("{name} prior={before} partial={after}");
        assert!(
            (1..=90).contains(&(after - before)),
            "{name} {before} -> {after}"
        );
    }
}

#[test]
fn live_schema_installs_the_ordered_retention_access_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(crate::Store::initialize(&path, crate::Limits::default()).unwrap());
    let db = Connection::open(path).unwrap();
    let mut plan = db
        .prepare(&format!("EXPLAIN QUERY PLAN {PENDING_SELECTION}"))
        .unwrap();
    let rows = plan
        .query_map([6, 32], |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
        .join("\n");
    for index in [
        "pending_retention_order",
        "one_pending_record_retention",
        "record_retention_due",
    ] {
        assert!(rows.contains(index), "{rows}");
    }
}
