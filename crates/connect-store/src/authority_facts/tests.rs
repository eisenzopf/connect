#![allow(clippy::unwrap_used)]
use super::*;
use crate::changed_rows::Changed as _;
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
        // These tests change identity rows and watch each read see them. An
        // installed Session owner would answer from its directory instead.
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
        let value = one(
            c,
            "SELECT revoked FROM identities WHERE id=?1",
            &[&self.identity],
            |row| {
                loaded.set(true);
                row.get::<_, bool>(0)
            },
        );
        (value.unwrap(), loaded.get())
    }
    fn set_revoked(&self, c: &Connection, revoked: bool) {
        c.execute(
            "UPDATE identities SET revoked=?2 WHERE id=?1",
            rusqlite::params![self.identity, revoked],
        )
        .changed();
    }
    fn writer(&self) -> Arc<crate::AuthorityGuardSet> {
        let scope = crate::AuthorityScope::identity(&self.identity, crate::AuthorityMode::Write);
        self.store.try_acquire_authority(&[scope.unwrap()]).unwrap()
    }
}

#[test]
fn every_lookup_steps_the_statement_even_with_a_persistent_owner() {
    let f = Fixture::new();
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (false, true));
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (false, true));

    // An unrelated commit cannot change the answer.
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
    tx.commit().unwrap();
    drop(c);
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (true, true));
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (true, true));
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
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (false, true));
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
    assert_eq!(f.revoked(&f.store.connection().unwrap()), (true, true));
    assert_eq!(f.revoked(&old), (false, true));
    drop(old);
    // Outside that transaction the same reader is current again.
    assert_eq!(f.revoked(&reader), (true, true));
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
fn the_first_read_fixes_the_snapshot_even_after_an_identical_lookup() {
    let f = Fixture::new();
    let mut reader = f.store.snapshot_reader.take(None).unwrap();
    let _interval = Interval::begin(&reader, Some(&f.owner)).unwrap();
    f.revoked(&reader);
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
fn scope_growth_refuses_the_original_turn_after_one_fresh_check() {
    let f = Fixture::new();
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(5));
    let calls = Cell::new(0);
    let scope = |name| crate::AuthorityScope::identity(name, crate::AuthorityMode::Read).unwrap();
    let result = f.store.stable_authority(&wait, || {
        used_process_state();
        calls.set(calls.get() + 1);
        let mut scopes = vec![scope(&f.identity)];
        if calls.get() > 1 {
            scopes.push(scope(&f.admin.identity_id));
        }
        Ok(scopes)
    });
    assert_eq!(result.err().map(|e| e.code), Some("authority-busy".into()));
    assert_eq!(calls.get(), 2);
    // The failed admission released all guards. A new turn may now
    // acquire the entire current set.
    let _writer = f.writer();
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

#[test]
fn each_read_runs_its_own_mapper_and_sql_including_misses_and_savepoint_rollback() {
    let f = Fixture::new();
    let held = f.writer();
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let mut tx = c.transaction().unwrap();
    let sql = "SELECT revoked FROM identities WHERE id=?1";
    let reads = Cell::new(0);
    let read_all = |c: &Connection, id: &str, mask: bool| {
        all(c, sql, &[&id], |row| {
            reads.set(reads.get() + 1);
            Ok(row.get::<_, bool>(0)? ^ mask)
        })
        .unwrap()
    };
    for mask in [false, true, false] {
        assert_eq!(read_all(&tx, &f.identity, mask), vec![mask]);
    }
    assert_eq!(reads.get(), 3);
    assert!(read_all(&tx, "absent", false).is_empty());
    assert!(row(&tx, sql, &[&f.identity], |_| Err::<bool, _>(
        rusqlite::Error::InvalidQuery
    ))
    .is_err());
    {
        let mut sp = tx.savepoint().unwrap();
        f.set_revoked(&sp, true);
        assert_eq!(read_all(&sp, &f.identity, false), vec![true]);
        sp.rollback().unwrap();
    }
    assert_eq!(read_all(&tx, &f.identity, false), vec![false]);
    tx.commit().unwrap();
    assert_eq!(read_all(&c, &f.identity, false), vec![false]);
    assert_eq!(reads.get(), 6);
}

#[test]
fn an_empty_answer_is_read_again_on_every_invocation() {
    use rusqlite::StatementStatus::VmStep;
    let f = Fixture::new();
    let c = f.store.connection().unwrap();
    let sql = "SELECT id FROM identities WHERE id=?1";
    let statement = c.prepare_cached(sql).unwrap();
    statement.reset_status(VmStep);
    drop(statement);
    for _ in 0..3 {
        let missing: Option<String> = row(&c, sql, &[&"absent"], |r| r.get(0)).unwrap();
        assert!(missing.is_none());
        assert!(c.prepare_cached(sql).unwrap().reset_status(VmStep) > 0);
    }
}

#[test]
fn commit_during_grouped_reads_runs_derivation_only_once_at_the_original_snapshot() {
    let f = Fixture::new();
    let reader = f.store.snapshot_reader.take(None).unwrap();
    let _interval = Interval::begin(&reader, Some(&f.owner)).unwrap();
    steady(&reader, |c| {
        assert_eq!(f.revoked(c), (false, true));
        let held = f.writer();
        f.set_revoked(&*f.store.connection_with_authority(&held)?, true);
        assert_eq!(f.revoked(c), (false, true));
        steady(c, |nested| {
            assert_eq!(f.revoked(nested), (false, true));
            Ok(())
        })
    })
    .unwrap();
    assert_eq!(f.revoked(&reader), (true, true));
}

#[test]
fn no_result_invalidation_triggers_are_installed() {
    let f = Fixture::new();
    let c = f.store.connection().unwrap();
    let triggers: Vec<String> = all(
        &c,
        "SELECT name FROM sqlite_temp_schema WHERE type='trigger' AND
        (name GLOB 'connect_fact_*' OR name GLOB 'connect_operation_names_*'
        OR sql LIKE '%connect_store_operation_row_v1%')",
        &[],
        |r| r.get(0),
    )
    .unwrap();
    assert!(triggers.is_empty(), "{triggers:?}");
}

#[test]
fn journal_limits_use_exact_transaction_local_counts() {
    let f = Fixture::new();
    let count = |c: &Connection| -> u64 {
        c.query_row(
            "SELECT (SELECT COUNT(*) FROM journal)+(SELECT COUNT(*) FROM task_events)",
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    let add = |c: &Connection, id: &str| {
        c.execute(
            "INSERT INTO task_events(id,task_id,actor_id,created_at,data_json)
             VALUES(?1,'none','none',0,'{}')",
            [id],
        )
        .unwrap();
        // The writer states its own row. Nothing watches the table.
        crate::authority_writer_boundary::occupancy::journal(c, 1).unwrap();
    };
    let held = f.writer();
    let mut c = f.store.connection_with_authority(&held).unwrap();
    c.pragma_update(None, "foreign_keys", false).unwrap();
    thread_local! { static READS: Cell<u64> = const { Cell::new(0) }; }
    c.trace(Some(|_| READS.set(READS.get() + 1)));
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    // At most one fold builds the budget. After that only an unowned commit
    // elsewhere in this process can require another.
    let built = Cell::new(None);
    let fits = |limit: u64| {
        let epoch = unowned_writes();
        READS.set(0);
        let fits = crate::tasks::budget::journal(&tx, limit, 0).unwrap();
        let warm = built.get() == Some(epoch) && epoch == unowned_writes();
        assert!(READS.get() <= u64::from(!warm), "{} reads", READS.get());
        built.set(Some(unowned_writes()));
        fits
    };
    let start = count(&tx);
    assert!(fits(start));
    for n in 1..=3 {
        add(&tx, &format!("event-{n}"));
        // Never too low: the limit is refused as soon as it is passed.
        assert!(!fits(start + n - 1));
        assert!(fits(start + n));
    }
    // Non-journal rows do not alter the exact count.
    f.set_revoked(&tx, true);
    assert!(fits(start + 3));
    tx.rollback().unwrap();
    assert_eq!(count(&c), start);
}

/// Use an isolated process so a deliberate unidentified write in the final
/// counter-test cannot disturb another test's statement or VM budget.
#[test]
fn opening_another_database_does_not_change_the_admission_epoch() {
    const CHILD: &str = "CONNECT_TEST_ISOLATED_FACT_INVALIDATION";
    if std::env::var_os(CHILD).is_none() {
        let test = concat!(
            module_path!(),
            "::opening_another_database_does_not_change_the_admission_epoch"
        )
        .split_once("::")
        .unwrap()
        .1;
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let output = String::from_utf8_lossy(&result.stdout);
        assert!(
            result.status.success() && output.contains("1 passed"),
            "{output}"
        );
        return;
    }
    let first = Fixture::new();
    let read = || first.revoked(&first.store.connection().unwrap());
    assert_eq!(read(), (false, true));
    assert_eq!(read(), (false, true));
    let epoch = unowned_writes();
    let other = Fixture::new();
    let admin = Store::open_administration(other.store.path(), Default::default()).unwrap();
    assert_eq!(
        admin.installation_id().unwrap(),
        other.store.installation_id().unwrap()
    );
    let _ = other.store.create_identity("other-only").unwrap();
    assert_eq!(
        unowned_writes(),
        epoch,
        "an unrelated handle invalidated all installations"
    );
    assert_eq!(read(), (false, true));

    let held = first.writer();
    first.set_revoked(&first.store.connection_with_authority(&held).unwrap(), true);
    assert_eq!(read(), (true, true));
    drop(held);
    assert_eq!(read(), (true, true));
    let seen = Seen::begin(Some(first.owner.clone())).unwrap();
    let change = Change::begin(None);
    assert!(!seen.holds());
    assert!(Seen::begin(Some(first.owner.clone())).is_none());
    drop(change);
    assert!(!seen.holds());
    assert_eq!(unowned_writes(), epoch + 2);
    assert_eq!(read(), (true, true));
}

#[test]
fn mounted_read_refuses_an_in_progress_publication_and_a_crossing_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
    let who = store.create_identity("reader").unwrap().id;
    let key = store
        .issue(&who, Scope::operator(), crate::now() + 300)
        .unwrap();
    let admin = store.revalidate(&key.id).unwrap();
    let owner = store.require_runtime_owner().unwrap();
    let sibling = Store::open_with_ownership(&path, Limits::default(), &owner).unwrap();
    let read = store.connection().unwrap();
    let epoch = MountedRead::begin(&read).unwrap().unwrap();
    assert_eq!(epoch.finish(17).unwrap(), 17);
    {
        let _change = Change::begin(Some(owner.clone()));
        assert!(MountedRead::begin(&read).is_err_and(|e| e.code == "authority-busy"));
    }
    let pending = MountedRead::begin(&read).unwrap().unwrap();
    let actor = crate::identity::actor_from_connection(&read, &key.id).unwrap();
    assert_eq!(actor.identity_id, who);
    sibling.revoke(&admin, &key.id).unwrap();
    assert!(pending
        .finish(17)
        .is_err_and(|e| e.code == "authority-busy"));
    assert!(crate::identity::actor_from_connection(&read, &key.id)
        .is_err_and(|e| e.code == "unauthorized"));
}
