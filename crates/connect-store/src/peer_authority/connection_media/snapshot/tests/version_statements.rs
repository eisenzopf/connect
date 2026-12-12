//! A version needs no SQL while nothing is committed, and no write hides from
//! it: not one by this process, and not one by a tool that ignores its lock.
use super::*;
use rusqlite::StatementStatus;
const PRAGMAS: [&str; 2] = ["PRAGMA data_version", "PRAGMA schema_version"];

fn runs(c: &Connection) -> [i32; 2] {
    PRAGMAS.map(|sql| {
        c.prepare_cached(sql)
            .unwrap()
            .get_status(StatementStatus::Run)
    })
}

#[test]
fn an_unchanged_database_is_known_without_sql() {
    let f = Fixture::new();
    let observation = f.store.packet_connections.observe().unwrap();
    let c = f.store.try_packet_connection(&observation).unwrap();
    let before = runs(&c);
    let first = version(&c, c.id()).unwrap();
    for _ in 0..256 {
        assert!(version(&c, c.id()).unwrap().same_database(first));
    }
    assert_eq!(runs(&c), before);
    // Inside a transaction the snapshot can be older than the last commit, so
    // SQLite has to say which one this connection reads.
    let transaction = c.unchecked_transaction().unwrap();
    version(&transaction, c.id()).unwrap();
    version(&transaction, c.id()).unwrap();
    drop(transaction);
    assert_eq!(runs(&c), before.map(|count| count + 2));
}

#[test]
fn a_version_changes_with_every_commit_here_and_every_write_from_outside() {
    let f = Fixture::new();
    let observation = f.store.packet_connections.observe().unwrap();
    let c = f.store.try_packet_connection(&observation).unwrap();
    let mut last = version(&c, c.id()).unwrap();
    let mut moved = || {
        let now = version(&c, c.id()).unwrap();
        assert_eq!(now.connection, last.connection);
        let moved = !now.same_database(last);
        last = now;
        moved
    };
    assert!(!moved());
    for name in ["one", "two"] {
        f.store.create_identity(name).unwrap();
        assert!(moved());
        assert!(!moved());
    }
    let external = Connection::open(f.store.path()).unwrap();
    external
        .execute("UPDATE packet_snapshot_test SET value=2", [])
        .unwrap();
    assert!(moved());
    assert_eq!(f.derive(&c).unwrap().0, 2);
    external
        .execute_batch("ALTER TABLE packet_snapshot_test ADD COLUMN statement_probe INTEGER")
        .unwrap();
    assert!(moved());
    external
        .execute("UPDATE packet_snapshot_test SET value=3", [])
        .unwrap();
    assert!(moved());
    assert_eq!(f.derive(&c).unwrap().0, 3);
}

#[test]
fn a_fact_read_right_after_a_write_is_read_again_once_the_log_is_older() {
    let f = Fixture::new();
    f.store.create_identity("other").unwrap();
    let observation = f.store.packet_connections.observe().unwrap();
    let c = f.store.try_packet_connection(&observation).unwrap();
    let captured = version(&c, c.id()).unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let later = version(&c, c.id()).unwrap();
    assert!(later.same_database(captured), "nothing was committed");
    assert!(!later.recent);
    let soon = Version {
        recent: true,
        ..captured
    };
    assert!(!media_clock_matches(soon, later, i64::MAX));
    assert!(media_clock_matches(later, later, i64::MAX));
}
