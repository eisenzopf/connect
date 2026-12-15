//! Exercise the ordered capacity callbacks against a fresh Store schema.
//! The worker integration tests in runtime_journal::tests::holds cover
//! publication, savepoint cleanup and the real offer/replacement receipts.
#![allow(clippy::unwrap_used)]
use super::*;
use crate::runtime_journal::{
    append_runtime_journal_in, register_runtime_journal_writer, RuntimeJournalEntry,
};
use durable::{Error, OpKey, ServerKey, TransitionCapacity};
use rusqlite::TransactionBehavior::Immediate;
use std::cell::Cell;

struct Fixture {
    store: Store,
    writer: Connection,
    limits: Limits,
    row: RuntimeJournalEntry,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new(spare: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("budget.sqlite3");
        let mut store = Store::initialize(&path, Default::default()).unwrap();
        let owner = store.create_identity("owner").unwrap().id;
        let peer = store.create_identity("peer").unwrap().id;
        let key = store
            .issue(&owner, crate::Scope::operator(), crate::now() + 3600)
            .unwrap();
        let connect_protocol::Outcome::Conversation(conversation) = store
            .execute(
                &key.id,
                &connect_protocol::Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![peer]),
                },
            )
            .unwrap()
        else {
            panic!("expected Conversation");
        };
        let row = RuntimeJournalEntry::operation(
            "offer-accept".into(),
            owner,
            conversation.id,
            "operation_updated".into(),
            serde_json::json!({"operation_id":"offer","record_id":"9","state":"accepted","command_type":"connection.offer"}).to_string(),
            1,
            None,
        );
        let writer = Connection::open(&path).unwrap();
        assert!(register_runtime_journal_writer(&writer));
        let used: u64 = writer
            .query_row(
                "SELECT (SELECT COUNT(*) FROM journal)+(SELECT COUNT(*) FROM task_events)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        store.limits.journal_events = used + spare;
        store.limits.operation_receipts = 3;
        let limits = Limits::new(&store).unwrap();
        Self {
            store,
            writer,
            limits,
            row,
            _dir: dir,
        }
    }
}

#[test]
fn warm_permits_cover_both_holds_and_the_single_immediate_append_without_sql() {
    // Unowned Store commits anywhere in the process invalidate permits.
    // Isolate the exact statement budget and deliberate epoch invalidation.
    const ISOLATED: &str = "CONNECT_TEST_ISOLATED_TERMINAL_PERMITS";
    if std::env::var_os(ISOLATED).is_none() {
        let test = concat!(
            module_path!(),
            "::warm_permits_cover_both_holds_and_the_single_immediate_append_without_sql"
        )
        .split_once("::")
        .unwrap()
        .1;
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--test-threads=1"])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        return;
    }

    thread_local! { static SQL: Cell<u64> = const { Cell::new(0) }; }
    let mut f = Fixture::new(10);
    f.writer.trace(Some(|_| SQL.set(SQL.get() + 1)));
    let b = &f.limits;
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    SQL.set(0);
    b.reserve_replace(&tx, OpKey::from_raw(1), 1, 3, 1).unwrap();
    assert_eq!(
        SQL.replace(0),
        1,
        "initial occupancy and legacy obligations"
    );
    b.reserve_replace(&tx, OpKey::from_raw(2), 1, 3, 2).unwrap();
    b.reserve_offer(&tx, OpKey::from_raw(3), 1, 3, 3).unwrap();
    assert_eq!(b.book.totals().charged, 2 + 2 + 3 + 2);
    assert_eq!(b.append(&tx, 1, &[], None).unwrap(), 0);
    assert_eq!(SQL.get(), 0, "warm holds and acceptance need no SQL reads");
    assert_eq!(append_runtime_journal_in(&tx, &[f.row]).unwrap(), 1);
    assert!(matches!(
        b.reserve_replace(&tx, OpKey::from_raw(4), 1, 1, 3),
        Err(Error::Busy)
    ));
    tx.commit().unwrap();

    b.release(OpKey::from_raw(2));
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    b.reserve_replace(&tx, OpKey::from_raw(5), 1, 1, 3).unwrap();
    crate::authority_facts::unowned_commit();
    SQL.set(0);
    b.reserve_replace(&tx, OpKey::from_raw(6), 1, 1, 3).unwrap();
    assert_eq!(
        SQL.get(),
        1,
        "an unowned commit forces a fresh capacity check"
    );
    tx.commit().unwrap();
}

#[test]
fn a_store_commit_preempts_only_unused_permits_and_rollback_releases_only_the_new_hold() {
    let mut f = Fixture::new(8);
    let b = &f.limits;
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    b.reserve_replace(&tx, OpKey::from_raw(1), 1, 3, 1).unwrap();
    tx.commit().unwrap();
    // Six permits were free before this competing write. Five remain,
    // enough for the offer's later deliveries but not for its acceptance.
    assert_eq!(f.store.append_runtime_journal(&[f.row]).unwrap(), 1);
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    assert!(matches!(
        b.reserve_offer(&tx, OpKey::from_raw(2), 1, 3, 2),
        Err(Error::Busy)
    ));
    assert_eq!(b.book.totals().charged, 2);
    b.reserve_replace(&tx, OpKey::from_raw(2), 1, 6, 2).unwrap();
    assert_eq!(b.book.totals().charged, 7);
    tx.rollback().unwrap();
    b.rolled_back(0, None);
    b.release(OpKey::from_raw(2));
    assert_eq!(b.book.totals().charged, 2);
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    b.reserve_replace(&tx, OpKey::from_raw(2), 1, 6, 2).unwrap();
    assert_eq!(b.book.totals().charged, 7);
    assert!(matches!(b.append(&tx, 1, &[], None), Err(Error::Busy)));
    tx.commit().unwrap();
}

#[test]
fn large_holds_preserve_receipt_limits_writer_scope_and_duplicate_guards() {
    let mut f = Fixture::new(256 + 2);
    let b = &f.limits;
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    b.reserve_replace(&tx, OpKey::from_raw(1), 1, 257, 1)
        .unwrap();
    b.reserve_replace(&tx, OpKey::from_raw(2), 1, 1, 2).unwrap();
    tx.commit().unwrap();
    let op = OpKey::from_raw(3);
    assert!(matches!(
        b.reserve_replace(&f.writer, op, 1, 1, 3),
        Err(Error::Storage)
    ));
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    assert!(matches!(
        b.reserve_replace(&tx, op, 1, 1, 4),
        Err(Error::Busy)
    ));
    assert!(matches!(
        b.reserve_offer(&tx, op, 1, 1, -1),
        Err(Error::Storage)
    ));
    assert!(matches!(
        b.reserve_offer(&tx, OpKey::from_raw(1), 1, 1, 3),
        Err(Error::Conflict(_))
    ));
    b.reserve_replace(&tx, op, 1, 1, 3).unwrap();
    assert_eq!(b.book.totals().charged, 258);
    assert!(matches!(b.append(&tx, 1, &[], None), Err(Error::Busy)));
    tx.commit().unwrap();
}

fn config(store: &Store) -> durable::Config {
    durable::Config {
        installation_id: [4; 16],
        id_secret: [3; 32],
        transition_journal: Some(
            store
                .session_capacity(crate::runtime_transition_journal())
                .unwrap(),
        ),
        ..Default::default()
    }
}

#[test]
fn permits_cannot_be_lent_to_another_installation_or_an_ownerless_handle() {
    let mut first = Fixture::new(8);
    let other = Fixture::new(0);
    let tx = first.writer.transaction_with_behavior(Immediate).unwrap();
    first
        .limits
        .reserve_replace(&tx, OpKey::from_raw(1), 1, 3, 1)
        .unwrap();
    tx.commit().unwrap();

    let setup = config(&first.store);
    assert!(matches!(
        durable::Durable::open(other.store.path(), setup.clone()),
        Err(Error::Forbidden(_))
    ));
    let unknown = first._dir.path().join("must-not-create.sqlite3");
    assert!(matches!(
        durable::Durable::open(&unknown, setup.clone()),
        Err(Error::Forbidden(_))
    ));
    assert!(!unknown.exists());
    let admin = Store::open_administration(first.store.path(), Default::default()).unwrap();
    assert!(admin
        .session_capacity(crate::runtime_transition_journal())
        .is_err());
    assert_eq!(first.limits.book.totals().charged, 2);
    assert_eq!(other.limits.book.totals().charged, 0);
    durable::Durable::open(first.store.path(), setup)
        .unwrap()
        .close();
}

#[test]
fn memory_writer_requires_the_exact_private_uri_and_live_owner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory");
    let owner = Store::acquire_ephemeral_ownership(&path).unwrap();
    let store = Store::initialize_ephemeral(&path, Default::default(), &owner).unwrap();
    let setup = config(&store);
    let open = |target: &Store, setup| {
        let lease = target.claim_ephemeral_journal().unwrap();
        let uri = lease.uri().to_owned();
        durable::Durable::open_ephemeral(&uri, setup, lease)
    };
    let other_path = dir.path().join("other");
    let other_owner = Store::acquire_ephemeral_ownership(&other_path).unwrap();
    let other = Store::initialize_ephemeral(&other_path, Default::default(), &other_owner).unwrap();
    assert!(matches!(
        open(&other, setup.clone()),
        Err(Error::Forbidden(_))
    ));
    assert!(matches!(
        durable::Durable::open(&path, setup.clone()),
        Err(Error::Forbidden(_))
    ));
    open(&store, setup.clone()).unwrap().close();
    // Cloning the configuration must not keep this activation alive.
    drop(owner);
    assert!(store.claim_ephemeral_journal().is_err());
    let next_owner = Store::acquire_ephemeral_ownership(&path).unwrap();
    let next = Store::initialize_ephemeral(&path, Default::default(), &next_owner).unwrap();
    assert!(matches!(open(&next, setup), Err(Error::Forbidden(_))));
    open(&next, config(&next)).unwrap().close();
}

#[tokio::test]
async fn owner_retirement_after_charging_rolls_back_the_group_and_fences_warm_permits() {
    let mut f = Fixture::new(8);
    let setup = config(&f.store);
    let db = durable::Durable::open(f.store.path(), setup.clone()).unwrap();
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    f.limits
        .reserve_replace(&tx, OpKey::from_raw(1), 1, 3, 1)
        .unwrap();
    tx.commit().unwrap();
    let owner = f.store.require_runtime_owner().unwrap();
    let row = f.row.clone();
    let result = db
        .write(move |tx| {
            tx.append_transition_journal(&[row])?;
            owner.retire();
            Ok(())
        })
        .await;
    assert!(matches!(result, Err(Error::Forbidden(_))));
    // An uncharged job on this same writer cannot escape the group fence.
    let provision = db.write(|tx| tx.provision_tenant("tnt_late")).await;
    assert!(matches!(provision, Err(Error::Forbidden(_))));
    // Period maintenance runs outside the ordinary grouped writer.
    assert!(matches!(db.close_period().await, Err(Error::Forbidden(_))));
    let periods: u64 = f
        .writer
        .query_row("SELECT COUNT(*) FROM durable_journal_periods", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(periods, 1);
    assert_eq!(f.limits.book.totals().charged, 2);
    let actual: u64 = f
        .writer
        .query_row(
            "SELECT COUNT(*) FROM journal WHERE id='offer-accept'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(actual, 0);
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    assert!(matches!(
        f.limits.reserve_replace(&tx, OpKey::from_raw(2), 1, 1, 2),
        Err(Error::Forbidden(_))
    ));
    assert!(matches!(
        f.limits.append(&tx, 1, &[], None),
        Err(Error::Forbidden(_))
    ));
    tx.rollback().unwrap();
    db.close();
    assert!(matches!(
        durable::Durable::open(f.store.path(), setup),
        Err(Error::Forbidden(_))
    ));
}

#[test]
fn retirement_during_writer_setup_cannot_publish_the_first_period_or_activate() {
    static RETIRE: Mutex<Option<Arc<InstallationOwnership>>> = Mutex::new(None);
    let f = Fixture::new(8);
    *RETIRE.lock().unwrap() = Some(f.store.require_runtime_owner().unwrap());
    let journal = durable::TransitionJournal::new(
        |c| {
            let ready = register_runtime_journal_writer(c);
            RETIRE.lock().unwrap().take().unwrap().retire();
            ready
        },
        |_, _| Ok(None),
        |c, rows| append_runtime_journal_in(c, rows).map_err(|_| Error::Storage),
        RuntimeJournalEntry::bound_bytes,
    );
    let mut setup = config(&f.store);
    setup.transition_journal = Some(f.store.session_capacity(journal).unwrap());
    assert!(matches!(
        durable::Durable::open(f.store.path(), setup),
        Err(Error::Forbidden(_))
    ));
    let periods: u64 = f
        .writer
        .query_row("SELECT COUNT(*) FROM durable_journal_periods", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(periods, 0);
}
