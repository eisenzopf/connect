use super::DEADLINE;
use rusqlite::{Connection, StatementStatus};

#[test]
fn deadlines_follow_live_lease_expiry_and_queue_not_history_or_uncertain_outcomes() {
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE operations(record_id TEXT PRIMARY KEY,state,expires_at,lease_expires_at);
         CREATE TABLE native_stream_operations(operation_record_id TEXT PRIMARY KEY,parent_record_id TEXT,
             closed,effect_started,attempt_runtime);
         CREATE UNIQUE INDEX native_stream_single_open ON native_stream_operations(parent_record_id)
             WHERE closed=0;
         CREATE TABLE session_codec_batches(operation_record_id TEXT PRIMARY KEY,expires_at);
         CREATE TABLE session_codec_targets(batch_record_id,state);
         CREATE INDEX session_codec_pending ON session_codec_targets(state,batch_record_id);
         INSERT INTO operations VALUES ('lease','preparing',90,40),('plain','accepted',60,NULL),
            ('unknown','unknown',1,1),('policy','accepted',80,NULL);
         INSERT INTO native_stream_operations VALUES ('lease','a',0,1,'owner'),('plain','b',0,0,NULL),
            ('unknown','c',0,1,'prior');
         INSERT INTO session_codec_batches VALUES ('policy',50);
         INSERT INTO session_codec_targets VALUES ('policy','queued');",
    ).unwrap();
    let deadline = |owner: &str| {
        let mut query = c.prepare(DEADLINE).unwrap();
        let result: Option<i64> = query.query_row([owner], |r| r.get(0)).unwrap();
        (
            result,
            query.get_status(StatementStatus::FullscanStep),
            query.get_status(StatementStatus::VmStep),
        )
    };
    let empty = deadline("owner");
    assert_eq!(empty.0, Some(40));
    assert_eq!(deadline("other").0, Some(0));
    // With no later index key, Next ends the queued range at EOF.
    // The first 'updated' key makes SQLite run the terminating IdxGT once.
    // Measure identical range boundaries with one and 50,000 settled rows.
    c.execute_batch(
        "INSERT INTO operations VALUES ('prior-1','completed',1,1);
         INSERT INTO native_stream_operations VALUES ('prior-1','prior-1',1,1,'prior');
         INSERT INTO session_codec_batches VALUES ('prior-1',1);
         INSERT INTO session_codec_targets VALUES ('prior-1','updated');",
    )
    .unwrap();
    let first = deadline("owner");
    assert_eq!((first.0, first.1), (empty.0, empty.1));
    assert!(first.2 <= empty.2 + 1, "{empty:?} -> {first:?}");
    c.execute_batch(
        "WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM n WHERE i<50000)
         INSERT INTO operations SELECT 'prior-'||i,'completed',1,1 FROM n;
         INSERT INTO native_stream_operations SELECT record_id,record_id,1,1,'prior' FROM operations WHERE state='completed' AND record_id<>'prior-1';
         INSERT INTO session_codec_batches SELECT record_id,1 FROM operations WHERE state='completed' AND record_id<>'prior-1';
         INSERT INTO session_codec_targets SELECT record_id,'updated' FROM operations WHERE state='completed' AND record_id<>'prior-1';"
    ).unwrap();
    let many = deadline("owner");
    assert_eq!(many, first);
    eprintln!("recovery (deadline, fullscan, VM) history=0 {empty:?}, 1 {first:?}, 50000 {many:?}");
    c.execute(
        "UPDATE operations SET lease_expires_at=NULL WHERE record_id='lease'",
        [],
    )
    .unwrap();
    assert_eq!(deadline("owner").0, Some(0));
    c.execute(
        "UPDATE operations SET state='unknown' WHERE record_id='lease'",
        [],
    )
    .unwrap();
    assert_eq!(deadline("owner").0, Some(50));
    c.execute(
        "UPDATE session_codec_targets SET state='unknown' WHERE batch_record_id='policy'",
        [],
    )
    .unwrap();
    assert_eq!(deadline("owner").0, Some(60));
    c.execute(
        "UPDATE operations SET state='cancelled' WHERE record_id='plain'",
        [],
    )
    .unwrap();
    assert_eq!(deadline("owner").0, None);
}
