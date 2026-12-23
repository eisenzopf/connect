//! Which copy takes the incoming calls, without any provider or call.
#![allow(clippy::unwrap_used)]
use super::*;
use crate::authority_fences::MOVED_DEVICES;
use connect_protocol::Limits;
use std::path::PathBuf;

struct State {
    dir: tempfile::TempDir,
    original: PathBuf,
}
impl State {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let original = dir.path().join("original.sqlite3");
        drop(Store::initialize_owned_for_test(&original, Limits::default()).unwrap());
        let last = rusqlite::Connection::open(&original).unwrap();
        last.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .unwrap();
        Self { dir, original }
    }
    fn at(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }
}
fn takes(path: &Path) -> bool {
    let store = Store::open_owned_for_test(path, Limits::default()).unwrap();
    assert_eq!(
        store.require_provider_account().is_ok(),
        store.takes_incoming_calls()
    );
    store.takes_incoming_calls()
}
#[test]
fn a_new_installation_takes_the_account_and_no_copy_of_it_does() {
    let state = State::new();
    assert!(takes(&state.original));
    Store::backup_database(&state.original, &state.at("backup")).unwrap();
    assert!(!takes(&state.at("backup")));
    Store::backup_database(&state.at("backup"), &state.at("restored")).unwrap();
    assert!(!takes(&state.at("restored")));
    std::fs::copy(&state.original, state.at("by-hand")).unwrap();
    assert!(!takes(&state.at("by-hand")));
    let canonical = std::fs::canonicalize(&state.original).unwrap();
    MOVED_DEVICES.lock().unwrap().push(canonical);
    assert!(
        takes(&state.original),
        "another device number after a reboot"
    );
}
