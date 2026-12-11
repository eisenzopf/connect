#![allow(clippy::unwrap_used)]
use super::*;
use crate::{Scope, Store};
use connect_protocol::Limits;
use std::cell::Cell;

struct Fixture {
    _dir: tempfile::TempDir,
    owner: Arc<InstallationOwnership>,
    store: Arc<Store>,
    admin: crate::Actor,
    identity: String,
    credential: String,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let store = Arc::new(Store::initialize(&path, Limits::default()).unwrap());
        // The owner this open Store already holds, not a second one.
        let owner = InstallationOwnership::for_store(&path).unwrap();
        let admin = store.create_identity("administrator").unwrap().id;
        let key = store
            .issue(&admin, Scope::operator(), crate::now() + 600)
            .unwrap();
        let admin = store.authenticate(&key.token).unwrap();
        let identity = store.create_identity("caller").unwrap().id;
        let scope = Scope {
            operations: vec!["send".into()],
            recipients: vec![],
        };
        let credential = store
            .issue(&identity, scope, crate::now() + 300)
            .unwrap()
            .id;
        Self {
            _dir: dir,
            owner,
            store,
            admin,
            identity,
            credential,
        }
    }
    /// The identity's revoked flag, and whether this read ran SQL.
    fn revoked(&self, c: &Connection) -> (bool, bool) {
        let loaded = Cell::new(false);
        let value = read(c, "test-revoked", &[&self.identity], || {
            loaded.set(true);
            c.query_row(
                "SELECT revoked FROM identities WHERE id=?1",
                [&self.identity],
                |row| row.get::<_, bool>(0),
            )
            .map_err(|_| Error::storage())
        });
        (value.unwrap(), loaded.get())
    }
    fn set_revoked(&self, c: &Connection, revoked: bool) {
        c.execute(
            "UPDATE identities SET revoked=?2 WHERE id=?1",
            rusqlite::params![self.identity, revoked],
        )
        .unwrap();
    }
    fn writer(&self) -> Arc<crate::AuthorityGuardSet> {
        let scope = crate::AuthorityScope::identity(&self.identity, crate::AuthorityMode::Write);
        self.store.try_acquire_authority(&[scope.unwrap()]).unwrap()
    }
}

#[test]
fn a_fact_is_read_once_until_a_commit_changes_it() {
    let f = Fixture::new();
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (false, true));
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (false, false));

    // Any change to a source table drops it: over-dropping is always safe.
    let other = f.store.create_identity("unrelated").unwrap();
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (false, true));
    assert!(!other.id.is_empty());

    let held = f.writer();
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let tx = c.transaction().unwrap();
    f.set_revoked(&tx, true);
    // This Unit sees its own uncommitted row and shares it with nobody.
    assert_eq!(f.revoked(&tx), (true, true));
    assert_eq!(f.revoked(&tx), (true, true));
    assert_eq!(f.owner.facts().current(Kind::Authority), None);
    tx.commit().unwrap();
    drop(c);
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (true, true));
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (true, false));
}

#[test]
fn a_rolled_back_change_is_never_remembered() {
    let f = Fixture::new();
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (false, true));
    let held = f.writer();
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let tx = c.transaction().unwrap();
    f.set_revoked(&tx, true);
    assert_eq!(f.revoked(&tx), (true, true));
    tx.rollback().unwrap();
    assert_eq!(f.revoked(&c), (false, true));
    drop(c);
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (false, true));
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (false, false));
}

#[test]
fn a_reader_pinned_before_a_revocation_cannot_hide_it() {
    let f = Fixture::new();
    let mut reader = f.store.snapshot_reader.take(None).unwrap();
    let interval = Interval::begin(&reader, Some(&f.owner)).unwrap();
    let old = reader.transaction().unwrap();
    // The deferred transaction starts here and keeps this state.
    let count: i64 = old
        .query_row("SELECT count(*) FROM identities", [], |row| row.get(0))
        .unwrap();
    assert!(count > 0);

    let held = f.writer();
    let c = f.store.connection_with_authority(&held).unwrap();
    f.set_revoked(&c, true);
    drop(c);

    // Its own old view is honest, but must not become the remembered fact.
    assert_eq!(f.revoked(&old), (false, true));
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (true, true));
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (true, false));
    assert_eq!(f.revoked(&old), (false, true));
    drop(old);
    // Outside that transaction the same reader is current again.
    assert_eq!(f.revoked(&reader), (true, false));
    drop(interval);
    assert_eq!(f.revoked(&reader), (true, true));
}

#[test]
fn a_revoked_or_expired_credential_is_refused_at_once() {
    let f = Fixture::new();
    let actor = |at| {
        let c = f.store.connection().unwrap();
        crate::identity::actor_from_connection_at(&c, &f.credential, at).map(|a| a.identity_id)
    };
    assert_eq!(actor(crate::now()).unwrap(), f.identity);
    assert_eq!(actor(crate::now()).unwrap(), f.identity);
    // The remembered row never extends the credential's own expiry.
    assert_eq!(actor(crate::now() + 301).unwrap_err().code, "unauthorized");
    f.store.revoke(&f.admin, &f.credential).unwrap();
    assert_eq!(actor(crate::now()).unwrap_err().code, "unauthorized");
}

#[test]
fn concurrent_reads_never_return_a_state_older_than_a_finished_change() {
    let f = Fixture::new();
    let revoked = std::sync::atomic::AtomicBool::new(false);
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|threads| {
        for _ in 0..3 {
            threads.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    let Ok(mut reader) = f.store.snapshot_reader.take(None) else {
                        continue;
                    };
                    let finished = revoked.load(Ordering::Acquire);
                    let _interval = Interval::begin(&reader, Some(&f.owner));
                    let tx = reader.transaction().unwrap();
                    let (seen, _) = f.revoked(&tx);
                    assert!(seen || !finished, "read a state from before the revocation");
                }
            });
        }
        for _ in 0..200 {
            f.revoked(&f.store.connection().unwrap());
        }
        let held = f.writer();
        let c = f.store.connection_with_authority(&held).unwrap();
        f.set_revoked(&c, true);
        drop(c);
        revoked.store(true, Ordering::Release);
        for _ in 0..200 {
            assert!(f.revoked(&f.store.connection().unwrap()).0);
        }
        done.store(true, Ordering::Release);
    });
}

#[test]
fn a_state_fact_lasts_until_any_commit_and_never_covers_an_open_write() {
    let f = Fixture::new();
    let loads = Cell::new(0);
    let count = |c: &Connection| {
        read_state(c, "test-identities", &[], || {
            loads.set(loads.get() + 1);
            c.query_row("SELECT count(*) FROM identities", [], |r| {
                r.get::<_, i64>(0)
            })
            .map_err(|_| Error::storage())
        })
        .unwrap()
    };
    let first = count(&f.store.connection().unwrap());
    assert_eq!(count(&f.store.connection().unwrap()), first);
    assert_eq!(loads.get(), 1);

    let held = f.writer();
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let tx = c.transaction().unwrap();
    assert_eq!(count(&tx), first);
    assert_eq!(loads.get(), 1, "nothing written yet");
    f.set_revoked(&tx, true);
    count(&tx);
    count(&tx);
    assert_eq!(loads.get(), 3, "an open write reads its own rows");
    tx.commit().unwrap();
    assert_eq!(f.owner.facts().current(Kind::State), None);
    drop(c);
    drop(held);

    count(&f.store.connection().unwrap());
    count(&f.store.connection().unwrap());
    assert_eq!(loads.get(), 4);
    f.store.create_identity("another").unwrap();
    assert_eq!(count(&f.store.connection().unwrap()), first + 1);
    assert_eq!(loads.get(), 5);
}

#[test]
fn a_value_that_used_process_state_is_never_kept() {
    let f = Fixture::new();
    let loads = Cell::new(0);
    let c = f.store.connection().unwrap();
    for _ in 0..2 {
        read_state(&c, "outer", &[], || {
            read_state(&c, "inner", &[], || {
                loads.set(loads.get() + 1);
                used_process_state();
                Ok(())
            })
        })
        .unwrap();
    }
    assert_eq!(loads.get(), 2);
}

#[test]
fn a_remembered_first_read_still_fixes_what_the_transaction_sees() {
    let f = Fixture::new();
    let mut reader = f.store.snapshot_reader.take(None).unwrap();
    let _interval = Interval::begin(&reader, Some(&f.owner)).unwrap();
    f.revoked(&reader);
    // Other tests in this process write Stores that have no owner, which
    // clears every memory, so wait for a first read that came from it.
    for _ in 0..1_000 {
        if f.revoked(&reader) == (false, false) {
            break;
        }
    }
    let old = reader.transaction().unwrap();
    f.revoked(&old);
    let state = old.transaction_state(None).unwrap();
    assert_eq!(state, rusqlite::TransactionState::Read);

    let held = f.writer();
    let c = f.store.connection_with_authority(&held).unwrap();
    f.set_revoked(&c, true);
    drop(c);

    // Rows read after that commit belong to the same older state.
    let row: bool = old
        .query_row(
            "SELECT revoked FROM identities WHERE id=?1",
            [&f.identity],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!row, "one transaction saw two states");
    drop(old);
    assert_eq!(f.revoked(&reader), (true, true));
}
