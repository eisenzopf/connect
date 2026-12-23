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
fn take_over(path: &Path) -> Result<bool> {
    let owner = InstallationOwnership::acquire(path)?;
    Store::take_over_provider_account(&owner, path)
}
fn record(path: &Path) -> (String, i64) {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT provider_account_copy,provider_account_at FROM installation",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

#[test]
fn only_a_new_installation_or_an_explicit_takeover_takes_the_account() {
    let state = State::new();
    assert!(takes(&state.original));
    assert_eq!(record(&state.original).1, 0);
    let before = record(&state.original);
    let snapshot = Store::backup_database(&state.original, &state.at("backup")).unwrap();
    // The copy names nobody, and the original keeps its record.
    assert_eq!(record(&state.at("backup")), (String::new(), 0));
    assert_eq!(record(&state.original), before);
    let restored = state.at("restored");
    Store::backup_database(&state.at("backup"), &restored).unwrap();
    assert!(!takes(&restored));
    assert!(!takes(&restored), "a restart changes nothing");

    let from = crate::now();
    assert!(take_over(&restored).unwrap());
    let taken = record(&restored);
    assert!((from..=crate::now()).contains(&taken.1));
    // Only the first takeover counts, and it is no part of the content.
    assert!(!take_over(&restored).unwrap());
    assert_eq!(record(&restored), taken);
    assert_eq!(Store::inspect_snapshot(&restored).unwrap(), snapshot);
    assert!(takes(&restored));

    // The takeover holds for this copy alone.
    let again = state.at("restored-after-takeover");
    Store::backup_database(&restored, &again).unwrap();
    assert!(!takes(&again));
    assert!(takes(&restored));
}

#[test]
fn a_copy_made_by_hand_does_not_take_the_account() {
    let state = State::new();
    let folder = state.at("by-hand");
    std::fs::create_dir(&folder).unwrap();
    let copy = folder.join("original.sqlite3");
    // `cp -r` of the stopped state, with the write-ahead log if there is one.
    for end in ["", "-wal"] {
        let from = state.at(&format!("original.sqlite3{end}"));
        if from.exists() {
            std::fs::copy(from, folder.join(format!("original.sqlite3{end}"))).unwrap();
        }
    }
    assert_eq!(record(&copy), record(&state.original));
    assert!(!takes(&copy));
    assert!(take_over(&copy).unwrap());
    assert!(takes(&copy));
    assert!(takes(&state.original));
}

#[test]
fn a_new_device_number_keeps_the_account_and_a_new_owner_needs_a_takeover() {
    let state = State::new();
    let canonical = std::fs::canonicalize(&state.original).unwrap();
    let real = fences::fingerprint(&canonical).unwrap();
    MOVED_DEVICES.lock().unwrap().push(canonical.clone());
    assert_ne!(fences::fingerprint(&canonical).unwrap().0, real.0);
    assert!(takes(&state.original));
    assert!(!take_over(&state.original).unwrap());
    // Another owner, as after a chown. This process cannot open such a state,
    // so give the row the record that the earlier owner left.
    let (secret, copy): (String, String) = Connection::open(&canonical)
        .unwrap()
        .query_row("SELECT cursor_key,copy_id FROM installation", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    let earlier = fences::effect_identity(&secret, (real.0, real.1, real.2 + 1), &copy).unwrap();
    let writer = Connection::open(&canonical).unwrap();
    crate::authority_writer_boundary::own_offline(&writer).unwrap();
    writer
        .execute(
            "UPDATE installation SET provider_account_copy=?1",
            [&earlier],
        )
        .unwrap();
    drop(writer);
    assert!(!takes(&state.original));
    assert!(take_over(&state.original).unwrap());
    assert!(takes(&state.original));
}

#[test]
fn a_takeover_is_refused_while_the_server_runs_and_leaves_no_partial_record() {
    let state = State::new();
    let copy = state.at("copy");
    Store::backup_database(&state.original, &copy).unwrap();
    let running = Store::open_owned_for_test(&copy, Limits::default()).unwrap();
    assert!(take_over(&copy).is_err());
    drop(running);
    assert_eq!(record(&copy), (String::new(), 0));
    // Interrupted before its commit.
    let mut c = Connection::open(&copy).unwrap();
    crate::authority_writer_boundary::own_offline(&c).unwrap();
    let tx = c.transaction().unwrap();
    assert!(hold(&tx, &copy, crate::now()).unwrap());
    drop(tx);
    drop(c);
    assert_eq!(record(&copy), (String::new(), 0));
    assert!(!takes(&copy));
}
