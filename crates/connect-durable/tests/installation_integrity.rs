//! Missing schema metadata must not turn a recovery into a fresh install.
mod common;
use common::*;
use connect_durable::{installation_fingerprint, Durable};
use rusqlite::Connection;

#[test]
fn the_backup_reader_and_writer_refuse_incomplete_or_foreign_schema_before_changes() {
    for (case, mutation) in [
        ("orphan", "DROP TABLE durable_schema"),
        ("missing-index-version", "DELETE FROM durable_schema WHERE version=16"),
        ("wrong-subject", "DROP INDEX journal_subject; CREATE INDEX journal_subject ON durable_journal_facts(tenant_k,subject_kind,subject_k)"),
        ("wrong-phase", "DROP INDEX journal_phases; CREATE INDEX journal_phases ON durable_journal_facts(original_seq,seq)"),
        ("missing-table", "DROP TABLE durable_operation_outcomes"),
        (
            "unrenamed-reservation",
            "ALTER TABLE durable_operations RENAME COLUMN media_reservation TO video_reservation",
        ),
        (
            "missing-media-version",
            "DELETE FROM durable_schema WHERE version=12",
        ),
        ("unexpected-invitees","CREATE TABLE durable_session_invitees(bogus INTEGER)"),
        ("missing-facts", "DROP TABLE durable_journal_facts"),
        ("missing-deliveries", "DROP TABLE durable_journal_deliveries"),
        ("missing-terminal", "DROP INDEX journal_terminal"),
        ("missing-prefix", "DROP INDEX journal_prefix"),
        ("missing-position", "DROP INDEX journal_position"),
        ("missing-order-version", "DELETE FROM durable_schema WHERE version=14"),
        ("missing-retirement-version", "DELETE FROM durable_schema WHERE version=15"),
        ("extra-global-ledger", "CREATE TABLE durable_operation_purges(ledger INTEGER PRIMARY KEY)"),
        ("extra-tenant-ledger", "CREATE TABLE durable_tenant_purges(tenant_k INTEGER PRIMARY KEY)"),
        ("wrong-settlement", "DROP INDEX journal_settled; CREATE INDEX journal_settled ON durable_journal_facts(attempt_seq)"),
        ("extra-facts", "DELETE FROM durable_schema WHERE version=13"),
        (
            "extra-invitees",
            "DELETE FROM durable_schema WHERE version=11",
        ),
        (
            "unexpected-sessions",
            "CREATE TABLE durable_sessions(bogus INTEGER)",
        ),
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

// These installations predate private receipts. Build the v5 operation shape.
fn old_operation(db: &Connection, fx: Fixture, id: &[u8]) {
    assert_eq!(db.execute(
        "INSERT INTO durable_operations(op_k,tenant_k,owner_k,operation_id,command,digest,session_k,state,revision,owner_epoch,terminal_reserve,accepted_at)
         VALUES(1,?1,?2,?3,2,?4,?5,1,1,1,2,1)",
        rusqlite::params![fx.tenant.get(),fx.owner.get(),id,&DIGEST[..],fx.session.get()]
    ).unwrap(),1);
}

#[tokio::test]
async fn invitation_installation_preserves_preexisting_sessions_operations_and_fingerprint() {
    let path = db("pre-invitees");
    let durable = open(&path);
    let fx = fixture(&durable).await;
    durable.close();
    let expected = installation_fingerprint(&path).unwrap().unwrap();
    let database = Connection::open(&path).unwrap();
    fixture_before_invitations(&database);
    old_operation(&database, fx, b"original");
    database
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    drop(database);
    assert_eq!(installation_fingerprint(&path).unwrap(), Some(expected));
    open(&path).close();
    assert_eq!(installation_fingerprint(&path).unwrap(), Some(expected));
    assert_eq!(count(&path, "durable_operations"), 1);
    let db = Connection::open(&path).unwrap();
    assert_eq!(db.query_row("SELECT count(*) FROM sqlite_schema WHERE name IN (
       'durable_sessions','durable_session_invitees','durable_conversations','durable_members','durable_invitations')",
       [],|r|r.get::<_,u64>(0)).unwrap(),0);
}

#[test]
fn populated_membership_is_never_discarded_or_reinterpreted_as_recovery_evidence() {
    let path = db("v16-occupied");
    open(&path).close();
    let c = Connection::open(&path).unwrap();
    fixture_before_directory(&c);
    c.execute(
        "INSERT INTO durable_sessions(session_k,conversation_k) VALUES(42,17)",
        [],
    )
    .unwrap();
    drop(c);
    assert!(Durable::open(&path, metered()).is_err());
    assert_eq!(count(&path, "durable_sessions"), 1);
    assert_eq!(
        Connection::open(&path)
            .unwrap()
            .query_row("SELECT MAX(version) FROM durable_schema", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        16
    );
}

#[tokio::test]
async fn a_v5_installation_with_replacements_is_refused_before_migration() {
    use connect_durable::Error;
    for replaced in [false, true] {
        let path = db("pre-authority");
        let durable = open(&path);
        let fx = if replaced {
            Some(fixture(&durable).await)
        } else {
            None
        };
        durable.close();
        let database = Connection::open(&path).expect("open fixture");
        // Reproduce the exact table and open index before migration 6.
        fixture_before_invitations(&database);
        if let Some(fx) = fx {
            old_operation(&database, fx, b"unscoped");
        }
        database.execute_batch(
            "DELETE FROM durable_schema WHERE version>=6;
             DROP INDEX durable_offer_name;
             DROP INDEX durable_operations_published;
             ALTER TABLE durable_operations DROP COLUMN actor_participant_id;
             ALTER TABLE durable_operations DROP COLUMN actor_epoch;
             ALTER TABLE durable_operations DROP COLUMN initiator_identity;
             ALTER TABLE durable_operations DROP COLUMN retained_identity;
             ALTER TABLE durable_operations DROP COLUMN retained_connection_id;
             ALTER TABLE durable_operations DROP COLUMN candidate_connection_id;
             ALTER TABLE durable_operations DROP COLUMN replacement_transport; ALTER TABLE durable_operations DROP COLUMN video_reservation;
             DROP INDEX durable_operations_open;
             CREATE INDEX durable_operations_open ON durable_operations(state) WHERE state IN (1,2,6);
             PRAGMA wal_checkpoint(TRUNCATE)"
        ).expect("build v5 fixture");
        drop(database);
        let before = std::fs::read(&path).expect("snapshot v5");
        let fingerprint = installation_fingerprint(&path);
        let opened = Durable::open(&path, metered());
        if replaced {
            let reason = Error::Invalid("missing original replacement authority");
            assert_eq!(fingerprint, Err(reason.clone()));
            assert_eq!(opened.err(), Some(reason));
            assert_eq!(std::fs::read(&path).expect("refused installation"), before);
        } else {
            opened.expect("no historical replacements").close();
            assert_eq!(installation_fingerprint(&path), fingerprint);
            let database = Connection::open(&path).expect("inspect migration");
            assert_eq!(
                database
                    .query_row("SELECT max(version) FROM durable_schema", [], |row| row
                        .get::<_, i64>(0))
                    .expect("version"),
                17
            );
        }
    }
}

#[tokio::test]
async fn v13_and_v14_retire_empty_ledgers_without_losing_operation_ownership() {
    for version in [13, 14, 15] {
        let path = db("retire-ledgers");
        let durable = open(&path);
        let fx = fixture(&durable).await;
        durable.close();
        let expected = installation_fingerprint(&path).unwrap().unwrap();
        let raw = Connection::open(&path).unwrap();
        old_operation(&raw, fx, b"keep");
        if version == 13 {
            fixture_before_installation_order(&raw);
        } else if version == 14 {
            fixture_before_ledger_retirement(&raw);
        } else {
            fixture_before_receipt_indexes(&raw);
        }
        raw.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        drop(raw);
        assert_eq!(installation_fingerprint(&path).unwrap(), Some(expected));
        for _ in 0..2 {
            let reopened = open(&path);
            assert!(matches!(
                reopened.write(move |tx| tx.accept(intent(fx, b"keep"))).await.unwrap().value,
                connect_durable::Accept::Replay(record) if record.op.get() == 1
            ));
            reopened.close();
            assert_eq!(installation_fingerprint(&path).unwrap(), Some(expected));
            assert_no_legacy_purges(&path);
        }
    }
}

#[test]
fn legacy_purge_rows_or_missing_ledgers_refuse_backup_and_upgrade_without_changes() {
    for version in [13, 14] {
        for mutation in [
            "INSERT INTO durable_operation_purges VALUES(1,42,3,1000)",
            "INSERT INTO durable_operation_purges VALUES(2,1,1,1000)",
            "INSERT INTO durable_tenant_purges VALUES(1,3)",
            "DROP TABLE durable_operation_purges",
            "DROP TABLE durable_tenant_purges",
        ] {
            let path = db("reject-ledgers");
            open(&path).close();
            let raw = Connection::open(&path).unwrap();
            if version == 13 {
                fixture_before_installation_order(&raw);
            } else {
                fixture_before_ledger_retirement(&raw);
            }
            raw.execute_batch(mutation).unwrap();
            raw.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
                .unwrap();
            drop(raw);
            let before = std::fs::read(&path).unwrap();
            assert!(
                installation_fingerprint(&path).is_err(),
                "backup accepted v{version} {mutation}"
            );
            assert!(
                Durable::open(&path, metered()).is_err(),
                "writer accepted v{version} {mutation}"
            );
            assert_eq!(
                std::fs::read(&path).unwrap(),
                before,
                "rewrote v{version} {mutation}"
            );
        }
    }
}
