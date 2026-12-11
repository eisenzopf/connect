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
fn a_state_fact_lasts_until_a_commit_changes_it_and_never_covers_an_open_write() {
    let f = Fixture::new();
    let loads = Cell::new(0);
    let count = |c: &Connection| {
        read_state(c, "test-identities", &[], || {
            loads.set(loads.get() + 1);
            c.query_row(
                "SELECT count(*) FROM identities WHERE revoked>=0",
                [],
                |r| r.get::<_, i64>(0),
            )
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

/// How often the scopes were derived, with `during` run inside the first one.
fn derivations(f: &Fixture, during: impl Fn()) -> usize {
    let count = Cell::new(0);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(5));
    let held = f.store.stable_authority(&wait, || {
        count.set(count.get() + 1);
        let c = f.store.connection()?;
        let tenant = tenant(&c, &f.identity)?;
        drop(c);
        if count.get() == 1 {
            during();
        }
        tenant.ok_or_else(Error::forbidden)?;
        let scope = crate::AuthorityScope::identity(&f.identity, crate::AuthorityMode::Read)?;
        Ok(vec![scope])
    });
    assert!(held.is_ok() || count.get() == 2);
    count.get()
}

#[test]
fn an_admission_is_derived_again_only_when_something_could_have_changed() {
    let f = Fixture::new();
    // A new second or a test beside this one may cost a repeat, never always.
    assert!((0..50).any(|_| derivations(&f, || ()) == 1));
    for name in ["first", "second", "third"] {
        assert_eq!(derivations(&f, used_process_state), 2);
        let commit = || drop(f.store.create_identity(name).unwrap());
        assert_eq!(derivations(&f, commit), 2);
    }
}

#[test]
fn a_revocation_during_admission_is_refused() {
    let f = Fixture::new();
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(5));
    let first = Cell::new(true);
    let held = f.store.stable_authority(&wait, || {
        let found = tenant(&*f.store.connection()?, &f.identity)?;
        if first.take() {
            let writer = f.writer();
            let c = f.store.connection_with_authority(&writer)?;
            f.set_revoked(&c, true);
        }
        found.ok_or_else(Error::forbidden)?;
        let scope = crate::AuthorityScope::identity(&f.identity, crate::AuthorityMode::Read)?;
        Ok(vec![scope])
    });
    assert_eq!(held.err().map(|error| error.code), Some("forbidden".into()));
}

/// Loads counted while `act` commits between two reads of one state fact.
/// Other tests in this process can clear every memory, so a fact that lasts
/// may need a few tries to show it; one that must not last never does.
fn loads_across(f: &Fixture, sql: &str, act: impl Fn(&Connection)) -> usize {
    let mut fewest = usize::MAX;
    for _ in 0..20 {
        let loads = Cell::new(0);
        let read = || {
            let c = f.store.connection().unwrap();
            read_state(&c, "outer", &[sql], || {
                read_state(&c, "inner", &[sql], || {
                    loads.set(loads.get() + 1);
                    c.query_row(sql, [&f.identity], |r| r.get::<_, Option<String>>(0))
                        .map_err(|_| Error::storage())
                })
            })
            .unwrap();
        };
        read();
        let held = f.writer();
        let c = f.store.connection_with_authority(&held).unwrap();
        act(&c);
        drop(c);
        drop(held);
        loads.set(0);
        read();
        fewest = fewest.min(loads.get());
    }
    fewest
}

#[test]
fn a_commit_drops_only_what_was_read_from_the_columns_it_changed() {
    let f = Fixture::new();
    let revoke = |c: &Connection| {
        c.execute(
            "UPDATE identities SET revoked=1-revoked WHERE id=?1",
            [&f.identity],
        )
        .unwrap();
    };
    let revoked = "SELECT CAST(revoked AS TEXT) FROM identities WHERE id=?1";
    let tenant = "SELECT tenant_id FROM identities WHERE id=?1";
    assert_eq!(loads_across(&f, revoked, revoke), 1, "the column it read");
    assert_eq!(loads_across(&f, tenant, revoke), 0, "another column");
    let held = |c: &Connection| {
        c.execute_batch("CREATE TABLE IF NOT EXISTS footprint_probe(n INTEGER); INSERT INTO footprint_probe VALUES(1)")
            .unwrap();
    };
    assert_eq!(
        loads_across(&f, tenant, held),
        1,
        "a changed schema drops everything"
    );
    let insert = |c: &Connection| {
        c.execute("INSERT INTO footprint_probe VALUES(2)", [])
            .unwrap();
    };
    assert_eq!(loads_across(&f, tenant, insert), 0, "another table");
    let clock = "SELECT strftime('%s','now') FROM identities WHERE id=?1";
    assert_eq!(
        loads_across(&f, clock, insert),
        1,
        "a value that uses the clock"
    );
}

#[test]
fn an_outer_fact_is_dropped_with_the_remembered_one_it_used() {
    let f = Fixture::new();
    let revoked = || -> (bool, bool) {
        let c = f.store.connection().unwrap();
        let inner = || {
            read_state(&c, "inner", &[], || {
                c.query_row(
                    "SELECT revoked FROM identities WHERE id=?1",
                    [&f.identity],
                    |r| r.get::<_, bool>(0),
                )
                .map_err(|_| Error::storage())
            })
        };
        // The outer load runs no statement of its own.
        let first = inner().unwrap();
        (first, read_state(&c, "outer", &[], inner).unwrap())
    };
    for step in 0..6 {
        let value = step % 2 == 1;
        {
            let held = f.writer();
            let c = f.store.connection_with_authority(&held).unwrap();
            f.set_revoked(&c, value);
        }
        assert_eq!(revoked(), (value, value));
        assert_eq!(revoked(), (value, value));
    }
}

#[test]
fn a_write_by_a_trigger_drops_what_was_read_from_its_table() {
    let f = Fixture::new();
    let c = f.store.connection().unwrap();
    c.execute_batch(
        "CREATE TABLE probe_a(n INTEGER); CREATE TABLE probe_b(n INTEGER);
         CREATE TRIGGER probe AFTER INSERT ON probe_a BEGIN INSERT INTO probe_b VALUES(new.n); END;",
    )
    .unwrap();
    drop(c);
    let copied = || {
        let c = f.store.connection().unwrap();
        read_state(&c, "probe", &[], || {
            c.query_row("SELECT count(*) FROM probe_b", [], |r| r.get::<_, i64>(0))
                .map_err(|_| Error::storage())
        })
        .unwrap()
    };
    for n in 0..4 {
        assert_eq!(copied(), n);
        let c = f.store.connection().unwrap();
        c.execute("INSERT INTO probe_a VALUES(?1)", [n]).unwrap();
    }
}

#[test]
fn a_transaction_that_wrote_keeps_using_only_what_it_did_not_change() {
    let f = Fixture::new();
    let query = |c: &Connection, sql: &str| -> i64 {
        one(c, sql, rusqlite::params![f.identity], |r| r.get(0)).unwrap()
    };
    let revoked = "SELECT revoked FROM identities WHERE id=?1";
    let exists = "SELECT count(*) FROM identities WHERE id=?1";
    let mut remembered = false;
    for _ in 0..20 {
        {
            let c = f.store.connection().unwrap();
            assert_eq!((query(&c, revoked), query(&c, exists)), (0, 1));
        }
        let held = f.writer();
        let mut c = f.store.connection_with_authority(&held).unwrap();
        let tx = c.transaction().unwrap();
        f.set_revoked(&tx, true);
        assert_eq!(query(&tx, revoked), 1, "its own change");
        let known = f.owner.facts().known();
        remembered |= footprint::unit_so_far(known, &tx).is_some();
        assert_eq!(query(&tx, exists), 1);
        drop(tx);
        assert_eq!(query(&c, revoked), 0, "rolled back");
    }
    assert!(remembered);
}

#[test]
fn a_query_is_kept_for_its_place_text_and_parameters_and_never_for_the_time() {
    let f = Fixture::new();
    let c = f.store.connection().unwrap();
    let echo = |value: &dyn rusqlite::ToSql| -> String {
        one(
            &c,
            "SELECT typeof(?1)||':'||?1",
            rusqlite::params![value],
            |r| r.get(0),
        )
        .unwrap()
    };
    for _ in 0..2 {
        assert_eq!(echo(&1_i64), "integer:1");
        assert_eq!(echo(&"1"), "text:1");
        assert_eq!(echo(&"i1"), "text:i1");
    }
    let calls = Cell::new(0);
    for _ in 0..2 {
        one(
            &c,
            "SELECT strftime('%s','now')",
            rusqlite::params![],
            |r| {
                calls.set(calls.get() + 1);
                r.get::<_, String>(0)
            },
        )
        .unwrap();
    }
    assert_eq!(calls.get(), 2);
    assert_eq!(
        row(
            &c,
            "SELECT id FROM identities WHERE id='none'",
            rusqlite::params![],
            |r| { r.get::<_, String>(0) }
        )
        .unwrap(),
        None
    );
}
