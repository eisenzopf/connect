//! Each projected read seals its SQLite snapshot on the original observer.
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
fn each_observation_reads_its_own_sqlite_counters() {
    let f = Fixture::new();
    let observation = f.store.packet_connections.observe().unwrap();
    let c = f.store.try_packet_connection(&observation).unwrap();
    let before = runs(&c);
    let first = version(&c, c.id()).unwrap();
    assert!(version(&c, c.id()).unwrap().same_database(first));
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
fn stable_compound_read_checks_only_capture_admission_and_completion() {
    let f = Fixture::new();
    let _clock = crate::test_clock::Clock::at(crate::now());
    let _other_observers = f
        .store
        .packet_connections
        .iter()
        .skip(1)
        .map(|slot| slot.lock().unwrap())
        .collect::<Vec<_>>();
    let counters = || runs(&f.store.packet_connections[0].lock().unwrap());
    let before = counters();
    let answer = f
        .store
        .try_current_packet_projection(
            |c| {
                f.derive(c)
                    .map(|(value, scopes)| (value, scopes, crate::now() + 5))
            },
            |_, value, _, _| Ok(*value),
        )
        .unwrap();
    assert_eq!(answer, 1);
    assert_eq!(counters(), before.map(|n| n + 3));
}
