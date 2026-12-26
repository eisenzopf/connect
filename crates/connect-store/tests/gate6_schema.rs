//! Gate 6 schema, audience epochs, backup fidelity and incompatible-state safety.
#![allow(clippy::unwrap_used)]
use connect_protocol::Limits;
use connect_store::{Store, SCHEMA_VERSION};
use rusqlite::Connection;

use connect_store::SchemaStep::*;

fn seed(store: &Store, raw: &Connection) {
    // A raw writer remains unauthorized. The actual seed is issued by a
    // scoped unit. No SQL guard is disabled for this test.
    let denied = raw
        .execute("INSERT INTO conversations(id) VALUES('conv_one')", [])
        .unwrap_err();
    assert!(
        denied.to_string().contains("connect_store_writer_guard_v1"),
        "{denied}"
    );
    store.apply_schema_fixture_for_test(Seed).unwrap();
}

#[test]
fn gate6_backup_preserves_ids_audiences_unknown_effects_and_fences_live_claims() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
    assert_eq!(
        Store::inspect_snapshot(&path).unwrap().schema,
        SCHEMA_VERSION
    );
    let c = Connection::open(&path).unwrap();
    seed(&store, &c);
    let backup = dir.path().join("backup.sqlite3");
    let snapshot = store.backup(&backup).unwrap();
    assert_eq!(Store::inspect_snapshot(&backup).unwrap(), snapshot);
    let original_backup = std::fs::read(&backup).unwrap();
    let restored_path = dir.path().join("restored.sqlite3");
    std::fs::copy(&backup, &restored_path).unwrap();
    let restored = Store::open_owned_for_test(&restored_path, Limits::default()).unwrap();
    assert_eq!(
        restored.installation_id().unwrap(),
        snapshot.installation_id
    );
    assert_ne!(restored.runtime_epoch(), store.runtime_epoch());
    let c = Connection::open(&restored_path).unwrap();
    let connection: (String, u64, Option<String>) = c
        .query_row(
            "SELECT state,generation,observed_runtime_id FROM connections WHERE id='conn_retained'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(connection, ("interrupted".into(), 4, None));
    assert_eq!(
        c.query_row(
            "SELECT state FROM operations WHERE operation_id='op_one'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "unknown"
    );
    assert_eq!(
        c.query_row(
            "SELECT state FROM operation_effects WHERE id='effect_one'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "unknown"
    );
    assert_eq!(
        c.query_row(
            "SELECT membership_epoch FROM message_audiences WHERE participant_id='part_bob'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(std::fs::read(&backup).unwrap(), original_backup);
    assert_eq!(Store::inspect_snapshot(&backup).unwrap(), snapshot);
}

#[test]
fn gate6_incompatible_state_refusal_preserves_files_and_requires_explicit_new_path() {
    for previous_version in 18..SCHEMA_VERSION {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("previous.sqlite3");
        let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
        store.create_identity("preserve-me").unwrap();
        drop(store);
        let c = Connection::open(&path).unwrap();
        // This fixture changes the version header rather than running an old
        // binary. Restore its removed receipt table so historical backup
        // inspection has the shape belonging to that header.
        if previous_version < 32 {
            c.execute_batch("CREATE TABLE requests(actor TEXT,id TEXT,digest TEXT,operation TEXT,resources TEXT,result TEXT,PRIMARY KEY(actor,id))").unwrap();
        }
        c.execute_batch(&format!("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE; PRAGMA user_version={previous_version};"))
    .unwrap();
        drop(c);
        let original = std::fs::read(&path).unwrap();
        let error = Store::open_owned_for_test(&path, Limits::default())
            .err()
            .unwrap();
        assert_eq!(error.code, "unsupported-schema");
        assert!(
            error.message.contains("backup") && error.message.contains("new Gate 6 state path")
        );
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert!(Store::initialize_owned_for_test(&path, Limits::default()).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
        let backup = dir.path().join("preserved.sqlite3");
        let before = Store::backup_database(&path, &backup).unwrap();
        assert_eq!(
            Store::migrate(&path, &backup, &before).unwrap_err().code,
            "unsupported-schema"
        );
        assert_eq!(Store::inspect_snapshot(&backup).unwrap(), before);
        assert_eq!(std::fs::read(&path).unwrap(), original);
        let fresh = Store::initialize_owned_for_test(
            &dir.path().join("new-gate6.sqlite3"),
            Limits::default(),
        )
        .unwrap();
        assert_ne!(fresh.installation_id().unwrap(), before.installation_id);
    }
}

#[test]
fn gate6_constraints_reject_rebinding_stale_epoch_cross_owner_and_false_completion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
    let c = Connection::open(&path).unwrap();
    seed(&store, &c);
    for step in [
        RebindParticipant,
        ChangeEpochWithoutRemoval,
        OutOfRangeRevision,
        UnknownWithResult,
        StolenConnection,
        StaleReceipt,
        StaleReplacement,
    ] {
        let failure = store.apply_schema_fixture_for_test(step).unwrap_err();
        assert_eq!(
            failure.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation),
            "{step:?}: {failure}"
        );
    }
    store.apply_schema_fixture_for_test(Remove).unwrap();
    let failure = store
        .apply_schema_fixture_for_test(RejoinWithoutEpoch)
        .unwrap_err();
    assert_eq!(
        failure.sqlite_error_code(),
        Some(rusqlite::ErrorCode::ConstraintViolation),
        "{failure}"
    );
    store.apply_schema_fixture_for_test(Rejoin).unwrap();
    assert_eq!(
        c.query_row(
            "SELECT membership_epoch FROM message_audiences WHERE participant_id='part_bob'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        c.query_row(
            "SELECT membership_epoch FROM participants WHERE participant_id='part_bob'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        2
    );
    assert!(c
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .query([])
        .unwrap()
        .next()
        .unwrap()
        .is_none());
}

#[test]
fn gate6_snapshot_digest_covers_new_private_and_effect_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
    let c = Connection::open(&path).unwrap();
    seed(&store, &c);
    let mut before = Store::inspect_snapshot(&path).unwrap();
    for step in [
        ChangeVerification,
        ChangeProviderRef,
        ChangeObservation,
        ChangeAudience,
        ChangeFence,
        ChangeReceipt,
        SetPreferences,
    ] {
        store.apply_schema_fixture_for_test(step).unwrap();
        let after = Store::inspect_snapshot(&path).unwrap();
        assert_ne!(before.digest, after.digest);
        before = after;
    }
}
