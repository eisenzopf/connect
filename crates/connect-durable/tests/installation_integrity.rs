//! Missing schema metadata must not turn a recovery into a fresh install.
mod common;
use common::*;
use connect_durable::{installation_fingerprint, Durable};
use rusqlite::Connection;

#[test]
fn the_backup_reader_and_writer_refuse_incomplete_or_foreign_schema_before_changes() {
    for (case, mutation) in [
        ("orphan", "DROP TABLE durable_schema"),
        ("missing-table", "DROP TABLE durable_operation_outcomes"),
        ("missing-period", "DROP TABLE durable_journal_deliveries_p1"),
        (
            "missing-catalog",
            "DELETE FROM durable_journal_periods WHERE period=1",
        ),
        (
            "extra-period",
            "CREATE TABLE durable_journal_events_p3(seq INTEGER PRIMARY KEY)",
        ),
        (
            "missing-version",
            "DELETE FROM durable_schema WHERE version=4",
        ),
        (
            "future",
            "INSERT INTO durable_schema(version,applied_at) VALUES(999,1)",
        ),
        (
            "mixed",
            "INSERT INTO durable_schema(version,applied_at) VALUES(2,1)",
        ),
        (
            "trigger",
            "CREATE TRIGGER extra BEFORE DELETE ON durable_operations BEGIN SELECT 0; END",
        ),
    ] {
        let path = db(case);
        open(&path).close();
        assert!(installation_fingerprint(&path)
            .expect("read initial fingerprint")
            .is_some());
        let db = Connection::open(&path).expect("open fixture");
        db.execute_batch(mutation).expect("apply corruption");
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .expect("flush mutation");
        drop(db);
        let before = std::fs::read(&path).expect("capture corrupt file");
        assert!(
            installation_fingerprint(&path).is_err(),
            "backup accepted {case}"
        );
        assert!(
            Durable::open(&path, metered()).is_err(),
            "worker accepted {case}"
        );
        assert_eq!(
            std::fs::read(&path).expect("reread refused installation"),
            before,
            "rewrote {case}"
        );
    }
}
