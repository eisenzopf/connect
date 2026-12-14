//! Exact candidate SQL with unrelated operation and closed-stream history.
use super::*;
use rusqlite::{Connection, Params, StatementStatus};

mod reconcile;

pub(super) const BATCHES: &str = "SELECT b.operation_record_id
    FROM session_codec_batches b CROSS JOIN operations o ON o.record_id=b.operation_record_id
    WHERE o.state IN ('accepted','preparing')
       OR (o.state='unknown' AND (
           NOT EXISTS (SELECT 1 FROM session_codec_targets t
                       WHERE t.batch_record_id=b.operation_record_id AND t.state='unknown')
           OR EXISTS (SELECT 1 FROM session_codec_targets t
                      LEFT JOIN operations child ON child.record_id=t.native_operation_record_id
                      WHERE t.batch_record_id=b.operation_record_id
                        AND (t.state IN ('queued','preparing')
                             OR (t.state='unknown' AND child.state IN ('completed','failed','cancelled'))))))
    ORDER BY CASE WHEN o.state='unknown' THEN 1 ELSE 0 END,o.rowid LIMIT ?1";

fn measure(db: &Connection, sql: &str, params: impl Params, wanted: &[&str]) -> (i32, i32) {
    let mut statement = db.prepare(sql).unwrap();
    let ids = statement
        .query_map(params, |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(ids, wanted);
    (
        statement.get_status(StatementStatus::FullscanStep),
        statement.get_status(StatementStatus::VmStep),
    )
}

#[test]
fn prior_closed_commands_and_unrelated_operations_do_not_drive_recovery_cost() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE operations(record_id TEXT PRIMARY KEY,state,expires_at,created_at,lease_expires_at);
         CREATE TABLE native_stream_operations(operation_record_id TEXT PRIMARY KEY,parent_record_id TEXT,
                                               closed,effect_started,attempt_runtime);
         CREATE UNIQUE INDEX native_stream_single_open ON native_stream_operations(parent_record_id)
             WHERE closed=0;
         CREATE TABLE session_codec_batches(operation_record_id TEXT PRIMARY KEY);
         CREATE TABLE session_codec_targets(batch_record_id,connection_id,state,native_operation_record_id,
                                            PRIMARY KEY(batch_record_id,connection_id));
         CREATE INDEX session_codec_pending ON session_codec_targets(state,batch_record_id);
         INSERT INTO operations VALUES ('expired','accepted',1,4,NULL),('abandoned','preparing',30,1,30),
                                        ('unleased','preparing',30,3,NULL),('live','preparing',30,5,30),
                                        ('unknown','unknown',1,6,NULL),('batch','accepted',30,7,NULL);
         INSERT INTO native_stream_operations VALUES ('expired','a',0,0,NULL),('abandoned','b',0,1,'old'),
                                                      ('unleased','c',0,1,'current'),('live','d',0,1,'current'),
                                                      ('unknown','e',0,1,'old');
         INSERT INTO session_codec_batches VALUES ('batch');",
    )
    .unwrap();
    let costs = || {
        let streams = measure(
            &db,
            STREAMS,
            (10, "current", 64),
            &["abandoned", "unleased", "expired"],
        );
        let batch = measure(&db, BATCHES, [64], &["batch"]);
        eprintln!(
            "legacy recovery (full scan steps, VM steps) streams={streams:?} batches={batch:?}"
        );
        (streams, batch)
    };
    let initial = costs();
    db.execute_batch(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<50000)
         INSERT INTO operations SELECT 'prior-'||i,'completed',1,1,NULL FROM n;
         INSERT INTO native_stream_operations
             SELECT record_id,record_id,1,1,'old' FROM operations WHERE state='completed';",
    )
    .unwrap();
    assert_eq!(costs(), initial);
}
