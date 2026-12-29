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

mod capacity;

struct Fixture {
    store: Store,
    writer: Connection,
    limits: Limits,
    row: RuntimeJournalEntry,
    member: connect_protocol::membership::MemberView,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new(spare: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("budget.sqlite3");
        let mut store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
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
        let member = store
            .membership_snapshot(&key.id, &conversation.id)
            .unwrap()
            .participants
            .into_iter()
            .find(|m| m.identity_id == owner)
            .unwrap();
        // Ordinary entries compete with addressed device receipts. A real
        // connection offer needs the sealed admission used by Device below.
        let row = RuntimeJournalEntry::operation(
            "offer-accept".into(),
            owner,
            conversation.id,
            "operation_updated".into(),
            serde_json::json!({"operation_id":"offer","record_id":"9","state":"accepted","command_type":"session.end"}).to_string(),
            1,
            None,
        );
        let used = durable_usage(&store);
        store.limits.journal_events = used.0 + spare;
        store.limits.operation_receipts = used.1 + 2;
        let store = store.reopened_for_test();
        Self::over(store, dir, member, row)
    }
    fn over(
        store: Store,
        dir: tempfile::TempDir,
        member: connect_protocol::membership::MemberView,
        row: RuntimeJournalEntry,
    ) -> Self {
        let writer = Connection::open(store.path()).unwrap();
        assert!(register_runtime_journal_writer(&writer));
        crate::membership::journal::register(
            &writer,
            &std::sync::Arc::downgrade(&store.require_runtime_owner().unwrap()),
        )
        .unwrap();
        let limits = Limits::new(&store).unwrap();
        Self {
            store,
            writer,
            limits,
            member,
            row,
            _dir: dir,
        }
    }
    /// Rebuild from journal bytes, with no previous in-process totals.
    fn restart(self) -> Self {
        let Self {
            store,
            writer,
            limits,
            member,
            row,
            _dir: dir,
        } = self;
        let (path, configured) = (store.path().to_owned(), store.limits().clone());
        drop((limits, writer, store));
        let store = Store::open_owned_for_test(&path, configured).unwrap();
        Self::over(store, dir, member, row)
    }
    fn db(&self) -> Arc<durable::Durable> {
        self.store.test_writer().unwrap()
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
    // The fixture's own admissions have already built the shared budget.
    b.book.invalidate_occupancy();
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
    // The ordered writer reports each inserted row to the shared budget.
    b.record_ordinary(1).unwrap();
    let address: (String, u64) = tx
        .query_row(
            "SELECT recipient_participant_id, recipient_epoch FROM journal WHERE id='offer-accept'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        address,
        (f.member.participant_id.clone(), f.member.membership_epoch)
    );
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
fn installed_counters_transfer_once_and_unwind_both_rollback_boundaries() {
    const ISOLATED: &str = "CONNECT_TEST_ISOLATED_OCCUPANCY";
    if std::env::var_os(ISOLATED).is_none() {
        let test = concat!(
            module_path!(),
            "::installed_counters_transfer_once_and_unwind_both_rollback_boundaries"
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
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return;
    }
    let mut f = Fixture::new(3);
    let _config = config(&f.store);
    let book = &f.limits.book;
    let before = book.occupancy().unwrap().unwrap();
    let spent = (before.0 + 1, before.1);
    let rows = std::slice::from_ref(&f.row);
    {
        let mut writer = f.store.connection_for_local_mutation().unwrap();
        let tx = writer.transaction_with_behavior(Immediate).unwrap();
        let mark = f.store.authority_writer_boundary.operation_mark().unwrap();
        tx.execute_batch("SAVEPOINT quota").unwrap();
        assert_eq!(append_runtime_journal_in(&tx, rows).unwrap(), 1);
        assert_eq!(book.occupancy().unwrap(), Some(spent));
        assert_eq!(append_runtime_journal_in(&tx, rows).unwrap(), 0);
        assert_eq!(book.occupancy().unwrap(), Some(spent));
        tx.execute_batch("ROLLBACK TO quota; RELEASE quota")
            .unwrap();
        f.store
            .authority_writer_boundary
            .restore_operations(mark)
            .unwrap();
        assert_eq!(book.occupancy().unwrap(), Some(before));
        assert_eq!(append_runtime_journal_in(&tx, rows).unwrap(), 1);
        tx.rollback().unwrap();
    }
    assert_eq!(book.occupancy().unwrap(), Some(before));
    assert_eq!(f.store.append_runtime_journal(rows).unwrap(), 1);
    assert_eq!(book.occupancy().unwrap(), Some(spent));
    assert_eq!(crate::tasks::budget::restore(&f.writer).unwrap(), spent);

    thread_local! { static SQL: Cell<u64> = const { Cell::new(0) }; }
    f.writer.trace(Some(|_| SQL.set(SQL.get() + 1)));
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    SQL.set(0);
    f.limits
        .reserve_replace(&tx, OpKey::from_raw(1), 1, 3, 1)
        .unwrap();
    assert!(matches!(
        f.limits.reserve_replace(&tx, OpKey::from_raw(2), 1, 1, 2),
        Err(Error::Busy)
    ));
    assert_eq!(
        SQL.get(),
        0,
        "even the first permit miss uses resident occupancy"
    );
    tx.commit().unwrap();
}

#[test]
fn dropped_application_group_restores_the_exact_delivery_and_receipt_allowance() {
    let mut f = Fixture::new(3);
    let _config = config(&f.store);
    let used = durable_usage(&f.store);
    f.store.limits.operation_receipts = used.1 + 1;
    let mut writer = f.store.connection_for_local_mutation().unwrap();
    for _ in 0..2 {
        let tx =
            durable::MovementTransaction::new(writer.transaction_with_behavior(Immediate).unwrap());
        let receipt = f.store.reserve_application_receipt(&tx).unwrap();
        let deliveries = f.store.reserve_journal_deliveries(&tx, 3).unwrap();
        assert_eq!(pending(&tx), (used.0 + 3, used.1 + 1));
        assert_eq!(
            f.store.reserve_application_receipt(&tx).err().unwrap().code,
            "capacity-exceeded"
        );
        assert_eq!(
            f.store
                .reserve_journal_deliveries(&tx, 1)
                .err()
                .unwrap()
                .code,
            "capacity-exceeded"
        );
        drop(tx);
        drop(deliveries);
        drop(receipt);
        assert_eq!(pending(&writer), used);
    }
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
    // The same configuration reaches its own installation, whose one writer
    // is already open.
    assert!(matches!(
        durable::Durable::open(first.store.path(), setup),
        Err(Error::Busy)
    ));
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
    let db = f.db();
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
    let path = f.store.path().to_owned();
    drop(db);
    drop(f.store);
    assert!(matches!(
        durable::Durable::open(&path, setup),
        Err(Error::Forbidden(_))
    ));
}

#[test]
fn retirement_during_writer_setup_cannot_publish_the_first_period_or_activate() {
    static RETIRE: Mutex<Option<Arc<InstallationOwnership>>> = Mutex::new(None);
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("setup.sqlite3"), Default::default()).unwrap();
    *RETIRE.lock().unwrap() = Some(store.require_runtime_owner().unwrap());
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
    let mut setup = config(&store);
    setup.transition_journal = Some(store.session_capacity(journal).unwrap());
    assert!(matches!(
        durable::Durable::open(store.path(), setup),
        Err(Error::Forbidden(_))
    ));
    let periods: u64 = Connection::open(store.path())
        .unwrap()
        .query_row("SELECT COUNT(*) FROM durable_journal_periods", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(periods, 0);
}

/// Exercise the installed Store projector and the real durable worker. The
/// one-person offer needs one acceptance, two finish rows and one retirement.
#[derive(Clone)]
struct Device {
    issuer: durable::PrincipalKey,
    member: connect_protocol::membership::MemberView,
    room: i64,
}

impl Device {
    async fn new(f: &Fixture, db: &durable::Durable) -> Self {
        let member = f.member.clone();
        let identity = member.identity_id.clone();
        let tenant = f.store.identity_durable_keys(&identity).unwrap().tenant_id;
        let issuer = db
            .write(move |tx| {
                let t = match tx.reads().tenant_by_id(&tenant)? {
                    Some(t) => t,
                    None => tx.provision_tenant(&tenant)?,
                };
                match tx.reads().principal_by_id(t, &identity)? {
                    Some(p) => Ok(p),
                    None => tx.provision_principal(t, &identity),
                }
            })
            .await
            .unwrap()
            .value;
        let room = f
            .store
            .conversation_key(&member.conversation_id)
            .unwrap()
            .unwrap();
        Self {
            issuer,
            member,
            room,
        }
    }

    fn event(&self, op: OpKey, state: &str, revision: u64) -> RuntimeJournalEntry {
        let m = &self.member;
        let record = durable::IdCodec::new(&[3; 32]).unwrap().encode(op);
        let mut body = serde_json::json!({
            "operation_id":"installed-offer","record_id":record,"state":state,
            "session_id":"installed-session","connection_id":"installed-connection",
            "command_type":"connection.offer","accepted_revision":1,"code":null
        });
        let kind = if state == "accepted" {
            body["offer_subjects"] = serde_json::json!([m.identity_id]);
            "operation_accepted"
        } else {
            "operation_updated"
        };
        RuntimeJournalEntry::operation(
            format!("rt-{record}-{revision}-0"),
            m.identity_id.clone(),
            m.conversation_id.clone(),
            kind.into(),
            body.to_string(),
            revision,
            Some((m.participant_id.clone(), m.membership_epoch)),
        )
    }

    fn admit(&self, tx: &mut durable::Tx<'_>, allow: bool) -> durable::Result<durable::Accepted> {
        use durable::device_ledger::{Recipient, Scope};
        let m = &self.member;
        let subjects = [m.identity_id.clone()];
        let request = [8; 32];
        let digest = durable::offer_audience_digest(&request, &subjects);
        let source = durable::OperationSource {
            conversation_id: m.conversation_id.clone(),
            session_id: "installed-session".into(),
            connection_id: Some("installed-connection".into()),
            expected_revision: Some(1),
            authority: Some(durable::OperationAuthority::Offer(
                durable::OfferAuthority {
                    actor_participant_id: m.participant_id.clone(),
                    actor_epoch: m.membership_epoch,
                    initiator_identity: m.identity_id.clone(),
                },
            )),
        };
        let recipients = [Recipient {
            identity: m.identity_id.clone(),
            principal: self.issuer,
            participant: m.participant_id.clone(),
            epoch: m.membership_epoch,
        }];
        let intent = durable::AcceptIntent {
            owner: self.issuer,
            operation_id: b"installed-offer",
            command: durable::Command::ConnectionOffer,
            digest: &digest,
            session: None,
            terminal_reserve: Some(2),
            expires_at: Some(2_100_000_000_000),
            journal: Some(self.room),
        };
        let durable::Accept::New(h) = tx.accept_device_with_source(
            intent,
            &source,
            Scope {
                target: Some(("fixture-endpoint", "fixture-device")),
                request_digest: &request,
                subjects: &subjects,
                recipients: Some(&recipients),
            },
        )?
        else {
            panic!("expected fresh device acceptance")
        };
        tx.append_transition_journal(&[self.event(h.op(), "accepted", 1)])?;
        tx.guard_accept_commit(&h, move || allow)?;
        Ok(h)
    }
}

/// The room's own opening is addressed too: one delivery for each member.
const ROOM: (u64, u64) = (2, 1);

fn assert_addressed(f: &Fixture, addressed: u64, charged: u64) {
    let actual:u64=f.writer.query_row(
        "SELECT count(*) FROM durable_journal_deliveries d JOIN durable_journal_facts f ON f.seq=d.seq
            WHERE f.subject_kind IN (12,13)",[],|r|r.get(0)).unwrap();
    assert_eq!(actual, addressed);
    {
        let t = f.limits.book.totals();
        assert_eq!(
            (t.addressed, t.charged, t.covered),
            (ROOM.0 + addressed, charged, 0)
        );
    }
    assert_eq!(
        pending(&f.store.connection().unwrap()),
        (ROOM.0 + addressed + charged, ROOM.1)
    );
}

#[tokio::test]
async fn addressed_capacity_rolls_back_a_lost_guard_and_rebuilds_exactly_once_per_writer() {
    let mut f = Fixture::new(4);
    let db = f.db();
    let device = Device::new(&f, &db).await;
    let refused = device.clone();
    assert!(matches!(
        db.write(move |tx| refused.admit(tx, false)).await,
        Err(Error::Forbidden(_))
    ));
    assert_addressed(&f, 0, 0);
    assert!(!db.device_name_taken("installed-connection").unwrap());
    db.write(move |tx| device.admit(tx, true)).await.unwrap();
    assert_addressed(&f, 1, 3);
    assert!(matches!(
        durable::Durable::open(f.store.path(), config(&f.store)),
        Err(Error::Busy)
    ));
    assert_addressed(&f, 1, 3);
    drop(db);
    for _ in 0..2 {
        f = f.restart();
        assert_addressed(&f, 1, 3);
        assert_eq!(
            f.store
                .append_runtime_journal(&[f.row.clone()])
                .unwrap_err()
                .code,
            "capacity-exceeded"
        );
    }
}

#[tokio::test]
async fn only_a_registered_unknown_retains_addressed_retirement_across_restart() {
    for registered in [false, true] {
        let f = Fixture::new(4);
        let db = f.db();
        let device = Device::new(&f, &db).await;
        let offer = device.clone();
        let h = db
            .write(move |tx| offer.admit(tx, true))
            .await
            .unwrap()
            .value;
        let op = h.op();
        let (_, attempt) = db
            .write(move |tx| {
                tx.begin_effect_kept(
                    &h,
                    durable::EffectIntent {
                        provider: durable::Provider::DeviceSignal,
                        provider_ref: None,
                    },
                )
            })
            .await
            .unwrap()
            .value;
        db.write(move |tx| {
            let row = tx.close_operation(
                op,
                durable::OperationState::Committing,
                2,
                durable::Close::Unknown,
            )?;
            if registered {
                tx.record_device_registration(&row, 1)?;
            }
            tx.append_transition_journal(&[device.event(op, "unknown", 3)])?;
            tx.lose_effect_outcome(attempt)?;
            Ok(())
        })
        .await
        .unwrap();
        assert_addressed(&f, 2, u64::from(registered));
        drop(db);
        let f = f.restart();
        assert_addressed(&f, 2, u64::from(registered));
    }
}

#[test]
fn a_full_installation_only_owes_the_live_end_and_rollback_releases_its_hold() {
    let mut f = Fixture::new(0);
    let b = &f.limits;
    let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
    let op = OpKey::from_raw(1);
    // No space for an ordinary control or for a fresh replacement.
    assert!(matches!(
        b.reserve_offer(&tx, op, 1, 1, 1),
        Err(Error::Busy)
    ));
    assert!(matches!(
        b.reserve_replace(&tx, op, 1, 1, 1),
        Err(Error::Busy)
    ));
    assert_eq!(b.book.totals().charged, 0);

    // Exactly one finish belongs to this end. It cannot fund ordinary
    // events or another command under the same key.
    b.reserve_connection_end(op, 1).unwrap();
    assert_eq!(b.book.totals().charged, 1);
    assert!(matches!(
        b.reserve_connection_end(op, 1),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(b.append(&tx, 1, &[], None), Err(Error::Busy)));
    b.rolled_back(0, None);
    b.release(op);
    assert_eq!(b.book.totals().charged, 0);
    assert!(matches!(
        b.reserve_offer(&tx, op, 1, 1, 1),
        Err(Error::Busy)
    ));
}
