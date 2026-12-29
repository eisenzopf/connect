//! The checks a routed incoming call passes before the Session host is
//! asked anything. The admitted call itself needs that host and is tested
//! in connect-service (tests/gate6_routed_call.rs).
#![allow(clippy::unwrap_used)]
use connect_protocol::Limits;
use connect_store::{IncomingCallName, Store};

fn name() -> IncomingCallName {
    IncomingCallName::new("trunk-a", "call-1", "from-tag", "+15550100").unwrap()
}

#[test]
fn a_restored_copy_takes_no_call_before_it_looks_anything_up() {
    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("original.sqlite3");
    let backup = dir.path().join("backup.sqlite3");
    let restored = dir.path().join("restored.sqlite3");
    {
        let store = Store::initialize_owned_for_test(&original, Limits::default()).unwrap();
        assert!(store.takes_incoming_calls());
        // The original gets as far as the credential, which nobody issued.
        assert_eq!(
            store
                .admit_routed_inbound_call("no-credential", "no-room", "nobody", &name())
                .unwrap_err()
                .code,
            "unauthorized"
        );
    }
    Store::backup_database(&original, &backup).unwrap();
    Store::backup_database(&backup, &restored).unwrap();
    let store = Store::open_owned_for_test(&restored, Limits::default()).unwrap();
    assert!(!store.takes_incoming_calls());
    let watch = rusqlite::Connection::open_with_flags(
        &restored,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let version = |c: &rusqlite::Connection| -> i64 {
        c.query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap()
    };
    let before = version(&watch);
    for _ in 0..2 {
        assert_eq!(
            store
                .admit_routed_inbound_call("no-credential", "no-room", "nobody", &name())
                .unwrap_err()
                .code,
            "authority-unavailable"
        );
        // The old unnamed entry takes the same path.
        assert_eq!(
            store
                .admit_routed_inbound_session("no-credential", "no-room", "nobody")
                .unwrap_err()
                .code,
            "authority-unavailable"
        );
    }
    assert_eq!(version(&watch), before, "nothing was committed");
}
