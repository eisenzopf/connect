//! One Rust budget answers every admission. SQLite is folded only to build
//! it. The direct folds below are the independent check on that budget.
use super::*;
use connect_protocol::{messages::MessageDraft, Operation, Outcome};

mod charges;

/// Unowned commits elsewhere in this process discard every count. Run the
/// body alone, so a lost debit cannot be hidden by a rebuild.
fn isolated(name: &str) -> bool {
    const ISOLATED: &str = "CONNECT_TEST_ISOLATED_CAPACITY";
    if std::env::var_os(ISOLATED).is_some() {
        return true;
    }
    let module = module_path!().split_once("::").unwrap().1;
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("{module}::{name}"), "--test-threads=1"])
        .env(ISOLATED, "1")
        .output()
        .unwrap();
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    false
}

struct Room {
    store: Store,
    key: String,
    owner: String,
    cid: String,
    dir: tempfile::TempDir,
}

impl Room {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("room.sqlite3"), Default::default())
                .unwrap();
        let owner = store.create_identity("owner").unwrap().id;
        let peer = store.create_identity("peer").unwrap().id;
        let key = store
            .issue(&owner, crate::Scope::operator(), crate::now() + 3600)
            .unwrap()
            .id;
        let Outcome::Conversation(conversation) = store
            .execute(
                &key,
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![peer]),
                },
            )
            .unwrap()
        else {
            panic!("expected Conversation");
        };
        Self {
            store,
            key,
            owner,
            cid: conversation.id,
            dir,
        }
    }
    fn activate(&self) {
        self.store
            .session_capacity(crate::runtime_transition_journal())
            .unwrap();
    }
    fn send(&self, id: &str, body: &str) -> connect_protocol::Result<Outcome> {
        self.store.execute(
            &self.key,
            &Operation::Send {
                request_id: id.into(),
                conversation_id: self.cid.clone(),
                message: MessageDraft::text_all(body),
            },
        )
    }
    /// Store a body as installations did before the journal. No command
    /// writes this table now, but its bytes still count.
    fn history(&self, id: &str, body: &str) {
        let scopes = {
            let c = self.store.connection().unwrap();
            crate::authority_admission::conversation_scopes(
                &c,
                &self.cid,
                crate::AuthorityMode::Write,
            )
            .unwrap()
        };
        let held = self.store.try_acquire_authority(&scopes).unwrap();
        let mut c = self.store.connection_with_authority(&held).unwrap();
        c.pragma_update(None, "foreign_keys", false).unwrap();
        let tx = c.transaction_with_behavior(Immediate).unwrap();
        self.insert(&tx, id, body);
        tx.commit().unwrap();
        c.pragma_update(None, "foreign_keys", true).unwrap();
    }
    fn insert(&self, tx: &Connection, id: &str, body: &str) {
        let sender = crate::audience::member(tx, &self.owner, &self.cid, true).unwrap();
        // A historical body predates this room's journaled opening. Its
        // audience source would name a Conversation row that is not there.
        let source: String = tx
            .query_row(
                "SELECT sql FROM main.sqlite_schema WHERE name='register_message_source'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        tx.execute_batch("DROP TRIGGER main.register_message_source")
            .unwrap();
        // Imports reserve the body through the installation owner. SQL only
        // stores the historical bytes and cannot debit the live Rust ledger.
        self.store
            .authority_writer_boundary
            .message_body(body)
            .unwrap();
        tx.execute(
            "INSERT INTO messages(id,conversation_id,sender,body,sender_participant_id,accepted_at,
             audience_mode) VALUES(?1,?2,?3,?4,?5,?6,'explicit')",
            rusqlite::params![
                id,
                self.cid,
                self.owner,
                body,
                sender.participant_id,
                crate::now()
            ],
        )
        .unwrap();
        tx.execute_batch(&source).unwrap();
    }
    fn budget(&self) -> ((u64, u64), u64) {
        budget(&self.store)
    }
    /// Read without the budget.
    fn raw(&self) -> Connection {
        Connection::open(self.store.path()).unwrap()
    }
    fn table_bytes(&self) -> u64 {
        self.raw()
            .query_row(
                "SELECT COALESCE(SUM(length(CAST(body AS BLOB))),0) FROM messages",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }
}

/// The resident count. It never rebuilds, so a lost debit shows here.
fn budget(store: &Store) -> ((u64, u64), u64) {
    let owner = store.require_runtime_owner().unwrap();
    let book = owner.facts().session_budget();
    (
        book.occupancy().unwrap().expect("resident occupancy"),
        book.message_bytes().unwrap().expect("resident bytes"),
    )
}

#[test]
fn table_and_journal_bodies_share_one_ledger_that_a_restart_rebuilds_exactly() {
    if !isolated("table_and_journal_bodies_share_one_ledger_that_a_restart_rebuilds_exactly") {
        return;
    }
    let room = Room::new();
    // Nine bytes in seven characters. Only the byte length is correct.
    room.history("early", "café né");
    room.activate();
    assert_eq!(room.budget().1, 9);
    room.history("table", "12345");
    assert_eq!(room.budget().1, 14, "a table commit debits its own body");
    room.send("journal", "héllo").unwrap();
    assert_eq!(
        room.table_bytes(),
        14,
        "the new body is only in the journal"
    );
    assert_eq!(room.budget().1, 20);
    // An exact replay stores nothing and spends nothing.
    room.send("journal", "héllo").unwrap();
    let spent = room.budget();
    assert_eq!(spent.1, 20);

    let Room {
        store, key, dir, ..
    } = room;
    drop(store);
    let store =
        Store::open_owned_for_test(&dir.path().join("room.sqlite3"), Default::default()).unwrap();
    store
        .session_capacity(crate::runtime_transition_journal())
        .unwrap();
    assert_eq!(budget(&store), spent);
    let c = Connection::open(store.path()).unwrap();
    let fold = crate::tasks::budget::fold(&c).unwrap();
    assert_eq!(
        (fold.events, fold.receipts, fold.bytes),
        (spent.0 .0, spent.0 .1, 14)
    );
    let journal: u64 = {
        let mut rows = c.prepare("SELECT body FROM durable_journal_facts").unwrap();
        let bodies = rows.query_map([], |r| r.get::<_, Vec<u8>>(0)).unwrap();
        bodies
            .filter_map(|b| serde_json::from_slice::<serde_json::Value>(&b.unwrap()).ok())
            .filter_map(|v| {
                v.pointer("/change/operation/message/body")
                    .and_then(|b| b.as_str().map(|b| b.len() as u64))
            })
            .sum()
    };
    assert_eq!(journal, 6);
    assert_eq!(fold.bytes + journal, spent.1);
    drop(key);
}

/// ALIGN-050. Permits are worked out ahead of time. Rows of a call's own
/// facts arrive without one, so the permits from before them are void and
/// nothing more is accepted at a journal those rows have filled. (Test by
/// the adversarial validator.)
#[test]
fn permits_do_not_outlive_the_rows_of_a_call() {
    use durable::TransitionCapacity as _;
    if !isolated("permits_do_not_outlive_the_rows_of_a_call") {
        return;
    }
    let mut room = Room::new();
    room.activate();
    let used = room.budget().0 .0;
    let addressed = {
        let owner = room.store.require_runtime_owner().unwrap();
        let n = owner.facts().session_budget().totals().addressed;
        n
    };
    room.store.limits.journal_events = used + addressed + 5;
    let remaining = room.store.device_journal_room();
    let limits = Limits::new(&room.store).unwrap();
    assert_eq!(remaining(), Some(5));
    {
        let _updating = limits.book.totals();
        assert_eq!(remaining(), None, "no wait on the writer");
    }
    let mut raw = room.raw();
    let tx = raw.transaction_with_behavior(Immediate).unwrap();
    limits.append(&tx, 1, &[], None).unwrap();
    limits.record_deliveries(1).unwrap();
    // A call's joined, started or left facts arrive.
    assert_eq!(remaining(), Some(4));
    limits.record_session_deliveries(4).unwrap();
    assert_eq!(remaining(), Some(0));
    assert!(
        matches!(limits.append(&tx, 1, &[], None), Err(durable::Error::Busy)),
        "work accepted at a full journal"
    );
}

#[test]
fn an_aborted_group_leaves_both_parts_of_the_byte_ledger_unchanged() {
    if !isolated("an_aborted_group_leaves_both_parts_of_the_byte_ledger_unchanged") {
        return;
    }
    let room = Room::new();
    room.activate();
    room.history("table", "12345");
    let before = room.budget();
    {
        let scopes = {
            let c = room.store.connection().unwrap();
            crate::authority_admission::conversation_scopes(
                &c,
                &room.cid,
                crate::AuthorityMode::Write,
            )
            .unwrap()
        };
        let held = room.store.try_acquire_authority(&scopes).unwrap();
        let mut c = room.store.connection_with_authority(&held).unwrap();
        c.pragma_update(None, "foreign_keys", false).unwrap();
        let tx = c.transaction_with_behavior(Immediate).unwrap();
        let write = |body: &str| room.insert(&tx, body, body);
        let mark = room
            .store
            .authority_writer_boundary
            .operation_mark()
            .unwrap();
        tx.execute_batch("SAVEPOINT body").unwrap();
        write("123456789");
        assert_eq!(room.budget().1, 14);
        tx.execute_batch("ROLLBACK TO body; RELEASE body").unwrap();
        room.store
            .authority_writer_boundary
            .restore_operations(mark)
            .unwrap();
        assert_eq!(room.budget(), before);
        write("1");
        assert_eq!(room.budget().1, 6);
        tx.rollback().unwrap();
        c.pragma_update(None, "foreign_keys", true).unwrap();
    }
    assert_eq!(room.budget(), before);

    let before = room.budget();
    let raw = room.raw();
    raw.execute_batch(
        "CREATE TRIGGER fault BEFORE INSERT ON durable_journal_facts
         BEGIN SELECT RAISE(ABORT,'injected storage failure'); END;",
    )
    .unwrap();
    assert_eq!(
        room.send("journal", "hello").unwrap_err().code,
        "storage-unavailable"
    );
    assert_eq!(room.budget(), before);
    raw.execute_batch("DROP TRIGGER fault").unwrap();
    room.send("journal", "hello").unwrap();
    assert_eq!(room.budget().1, before.1 + 5);
    let owner = room.store.require_runtime_owner().unwrap();
    let mut c = room.store.connection_for_local_mutation().unwrap();
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    owner.facts().session_budget().invalidate_occupancy();
    owner.facts().session_budget().activate(&tx).unwrap();
    assert_eq!(
        room.budget().1,
        before.1 + 5,
        "a refold keeps journaled bodies"
    );
}

#[test]
fn two_writers_race_for_the_last_message_bytes_and_table_admission_counts_journaled_bodies() {
    if !isolated(
        "two_writers_race_for_the_last_message_bytes_and_table_admission_counts_journaled_bodies",
    ) {
        return;
    }
    let mut room = Room::new();
    room.activate();
    room.history("table", "12345");
    room.store.limits.message_storage_bytes = 10;
    assert_eq!(
        room.send("over", "123456").unwrap_err().code,
        "capacity-exceeded"
    );
    let barrier = std::sync::Barrier::new(2);
    let race = |id: &'static str| {
        let (barrier, room) = (&barrier, &room);
        move || {
            barrier.wait();
            room.send(id, "hello")
        }
    };
    let results = std::thread::scope(|s| {
        [s.spawn(race("one")), s.spawn(race("two"))].map(|h| h.join().unwrap())
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results.into_iter().find_map(|r| r.err()).unwrap().code,
        "capacity-exceeded"
    );
    assert_eq!(room.budget().1, 10);
    let mut c = room.store.connection_for_local_mutation().unwrap();
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    let fits = |bytes| crate::conversations::capacity(&tx, 0, bytes, &room.store).unwrap();
    assert!(fits(0), "an exactly full ledger admits work without a body");
    assert!(
        !fits(1),
        "a table body cannot reuse a journaled body's bytes"
    );
}

#[test]
fn two_writers_race_for_the_last_journal_permit() {
    if !isolated("two_writers_race_for_the_last_journal_permit") {
        return;
    }
    let mut f = Fixture::new(1);
    let _config = config(&f.store);
    f.store.limits.operation_receipts = durable_usage(&f.store).1;
    let full = f.limits.journal;
    assert_eq!(durable_usage(&f.store).0, full - 1);
    let c = f.store.connection().unwrap();
    assert!(!crate::tasks::budget::receipts(&c, f.store.limits.operation_receipts, 1).unwrap());
    assert!(crate::tasks::budget::receipts(&c, f.store.limits.operation_receipts, 0).unwrap());
    assert!(crate::tasks::budget::journal(&c, full, 1).unwrap());
    drop(c);
    let rows = ["one", "two"].map(|id| {
        RuntimeJournalEntry::operation(
            id.into(),
            f.member.identity_id.clone(),
            f.member.conversation_id.clone(),
            "operation_updated".into(),
            serde_json::json!({"operation_id":"offer","record_id":"9","state":"accepted","command_type":"session.end"}).to_string(),
            1,
            None,
        )
    });
    let barrier = std::sync::Barrier::new(2);
    let results = std::thread::scope(|s| {
        let write = |row| {
            let (barrier, store) = (&barrier, &f.store);
            move || {
                barrier.wait();
                store.append_runtime_journal(std::slice::from_ref(row))
            }
        };
        [s.spawn(write(&rows[0])), s.spawn(write(&rows[1]))].map(|h| h.join().unwrap())
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results.into_iter().find_map(|r| r.err()).unwrap().code,
        "capacity-exceeded"
    );
    assert_eq!(durable_usage(&f.store).0, full);
    let raw = Connection::open(f.store.path()).unwrap();
    assert_eq!(
        crate::tasks::budget::fold(&raw).unwrap().events + ROOM.0,
        full
    );
    let c = f.store.connection().unwrap();
    assert!(!crate::tasks::budget::journal(&c, full, 1).unwrap());
}

#[test]
fn every_phase_answers_from_the_resident_budget_without_reading_the_database() {
    if !isolated("every_phase_answers_from_the_resident_budget_without_reading_the_database") {
        return;
    }
    thread_local! { static SQL: Cell<u64> = const { Cell::new(0) }; }
    let room = Room::new();
    room.activate();
    room.history("table", "12345");
    let (store, limits) = (&room.store, &room.store.limits);
    let mut c = store.connection_for_local_mutation().unwrap();
    let answers = |c: &Connection| {
        SQL.set(0);
        let events = crate::tasks::budget::journal(c, limits.journal_events, 1);
        let receipts = crate::tasks::budget::receipts(c, limits.operation_receipts, 1);
        let bytes = crate::tasks::budget::message_bytes(c, 5, 0);
        let more = crate::tasks::budget::message_bytes(c, 5, 1);
        assert_eq!(SQL.get(), 0, "admission scanned the database");
        [events, receipts, bytes, more]
    };
    c.trace(Some(|_| SQL.set(SQL.get() + 1)));
    let fits = |c: &Connection| answers(c).map(|answer| answer.unwrap());
    assert_eq!(fits(&c), [true, true, true, false], "no transaction");
    let tx = c.transaction().unwrap();
    let _: i64 = tx
        .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))
        .unwrap();
    assert_eq!(fits(&tx), [true, true, true, false], "read snapshot");
    tx.commit().unwrap();
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    assert_eq!(fits(&tx), [true, true, true, false], "writer");
    tx.commit().unwrap();

    // A foreign commit discards the count. A reader refuses until the next
    // writer has rebuilt it under its own lock.
    crate::authority_facts::unowned_commit();
    for answer in answers(&c) {
        assert_eq!(answer.unwrap_err().code, "authority-busy");
    }
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    assert!(crate::tasks::budget::message_bytes(&tx, 5, 0).unwrap());
    tx.commit().unwrap();
    assert_eq!(fits(&c), [true, true, true, false], "rebuilt");
    c.trace(None);
}

#[test]
fn a_connection_without_an_installation_owner_is_refused_in_every_phase() {
    let room = Room::new();
    let admin = Store::open_administration(room.store.path(), Default::default()).unwrap();
    let mut c = admin.connection().unwrap();
    let refused = |c: &Connection| {
        let limits = &admin.limits;
        for answer in [
            crate::tasks::budget::journal(c, limits.journal_events, 1),
            crate::tasks::budget::receipts(c, limits.operation_receipts, 1),
            crate::tasks::budget::message_bytes(c, limits.message_storage_bytes, 1),
            crate::conversations::capacity(c, 1, 1, &admin),
        ] {
            assert_eq!(answer.unwrap_err().code, "authority-unavailable");
        }
    };
    refused(&c);
    let tx = c.transaction_with_behavior(Immediate).unwrap();
    refused(&tx);
}

/// The insert charges its own body; nothing watches the table. A rollback
/// returns exactly that charge, and a commit keeps it.
#[test]
fn a_table_insert_charges_its_own_bytes_until_its_transaction_rolls_back() {
    if !isolated("a_table_insert_charges_its_own_bytes_until_its_transaction_rolls_back") {
        return;
    }
    let room = Room::new();
    room.history("other", "1");
    room.activate();
    let before = room.budget();
    assert_eq!(before.1, 1);
    let scopes = {
        let c = room.store.connection().unwrap();
        crate::authority_admission::conversation_scopes(&c, &room.cid, crate::AuthorityMode::Write)
            .unwrap()
    };
    let held = room.store.try_acquire_authority(&scopes).unwrap();
    let mut c = room.store.connection_with_authority(&held).unwrap();
    c.pragma_update(None, "foreign_keys", false).unwrap();
    for keep in [false, true] {
        let tx = c.transaction_with_behavior(Immediate).unwrap();
        // Historical import is the only table path. The current Send path
        // uses the journal and is exercised by the concurrent writer test.
        let body = "né";
        room.insert(&tx, "historical", body);
        assert_eq!(room.budget().1, 4, "two letters, three bytes");
        if keep {
            tx.commit().unwrap();
        } else {
            tx.rollback().unwrap();
            assert_eq!(room.budget(), before);
        }
    }
    c.pragma_update(None, "foreign_keys", true).unwrap();
    drop(c);
    drop(held);
    assert_eq!(room.budget().1, 4);
    assert_eq!(room.table_bytes(), 4);
}

/// Its count is still resident, so only the owner check can refuse.
#[test]
fn a_retired_owner_admits_nothing_on_its_resident_budget() {
    let room = Room::new();
    room.activate();
    let limits = &room.store.limits;
    let owner = room.store.require_runtime_owner().unwrap();
    let c = room.store.connection().unwrap();
    let ask = || {
        [
            crate::tasks::budget::journal(&c, limits.journal_events, 1),
            crate::tasks::budget::receipts(&c, limits.operation_receipts, 1),
            crate::tasks::budget::message_bytes(&c, limits.message_storage_bytes, 1),
        ]
    };
    owner.retire();
    for answer in ask() {
        assert_eq!(answer.unwrap_err().code, "forbidden");
    }
}

#[test]
fn a_private_voice_transcript_charges_its_body_once_and_only_when_it_commits() {
    if !isolated("a_private_voice_transcript_charges_its_body_once_and_only_when_it_commits") {
        return;
    }
    let mut room = Room::new();
    room.activate();
    room.history("table", "12345");
    let members = room
        .store
        .membership_snapshot(&room.key, &room.cid)
        .unwrap()
        .participants;
    let audience: Vec<_> = members
        .iter()
        .map(|m| {
            (
                m.identity_id.clone(),
                m.participant_id.clone(),
                m.membership_epoch,
            )
        })
        .collect();
    let transcript = |room: &Room, until: i64| {
        let mut c = room.store.connection_for_local_mutation().unwrap();
        let tx = c.transaction_with_behavior(Immediate).unwrap();
        room.store.append_private_voice(
            tx,
            "root",
            "session",
            "candidate",
            "delivery",
            &room.cid,
            &audience,
            &room.owner,
            "pmsg_transcript",
            "spoken é",
            until,
        )
    };
    let body = "spoken é".len() as u64;
    let later = crate::now() + 600;
    room.store.limits.message_storage_bytes = 5 + body - 1;
    assert_eq!(
        transcript(&room, later).unwrap_err().code,
        "capacity-exceeded"
    );
    room.store.limits.message_storage_bytes += 1;
    // Refused after the fact was appended: the debit unwinds with the group.
    assert_eq!(transcript(&room, 0).unwrap_err().code, "forbidden");
    assert_eq!(room.budget().1, 5);
    for _ in 0..2 {
        transcript(&room, later).unwrap();
        assert_eq!(room.budget().1, 5 + body);
    }
    assert_eq!(room.store.audit_message_bytes(), (5, body));
}

mod task_offer;

/// Probe: a confirmed switch at a journal that a call's own uncheckable rows
/// carried over the limit.
#[test]
fn a_confirmed_switch_is_saved_at_an_overfull_journal() {
    use durable::TransitionCapacity as _;
    if !isolated("a_confirmed_switch_is_saved_at_an_overfull_journal") {
        return;
    }
    let mut room = Room::new();
    room.activate();
    let used = room.budget().0 .0;
    let owner = room.store.require_runtime_owner().unwrap();
    let addressed = owner.facts().session_budget().totals().addressed;
    let limit = used + addressed + 5;
    room.store.limits.journal_events = limit;
    let limits = Limits::new(&room.store).unwrap();
    let mut raw = room.store.connection_for_local_mutation().unwrap();
    let tx = raw.transaction_with_behavior(Immediate).unwrap();
    let book = owner.facts().session_budget();
    let go = |n: &str| {
        let r = book.movement(&tx, limit, 1, 1, 2);
        eprintln!(
            "{n}: total {} limit {limit} -> {:?}",
            {
                let t = book.totals();
                used + t.addressed
            },
            r.as_ref().map(|_| ()).map_err(|e| e.code.clone())
        );
        r.is_ok()
    };
    let before = book.totals().addressed;
    let debit = book.movement(&tx, limit, 1, 1, 2).unwrap();
    assert_eq!(
        book.totals().addressed,
        before + 3,
        "the switch's own rows are counted"
    );
    drop(debit);
    assert_eq!(book.totals().addressed, before, "and taken back");
    limits.record_session_deliveries(5).unwrap();
    let full = go("exactly full");
    limits.record_session_deliveries(1).unwrap();
    let over = go("one joined fact later");
    assert!(full && over, "full {full} over {over}");
}
/// Probe: charge, permits and rollback of an invitation.
#[test]
fn an_invitation_is_checked_and_taken_back() {
    use durable::TransitionCapacity as _;
    if !isolated("an_invitation_is_checked_and_taken_back") {
        return;
    }
    let mut room = Room::new();
    room.activate();
    let used = room.budget().0 .0;
    let owner = room.store.require_runtime_owner().unwrap();
    let totals = || {
        let b = owner.facts().session_budget();
        let t = b.totals();
        (
            t.addressed,
            t.sessions.promised.rows,
            t.sessions.promised.receipts,
            t.sessions.kept,
        )
    };
    let limit = used + totals().0 + 20;
    room.store.limits.journal_events = limit;
    let limits = Limits::new(&room.store).unwrap();
    let mut raw = room.raw();
    let tx = raw.transaction_with_behavior(Immediate).unwrap();
    limits.append(&tx, 1, &[], None).unwrap();
    let c = |rows, promised| durable::SessionCharge {
        admission: true,
        rows,
        receipts: 1,
        before: Default::default(),
        after: durable::SessionPromise {
            rows: promised,
            receipts: 4,
        },
    };
    let zero = totals();
    assert!(limits.charge_session(&tx, &c(2, 19)).is_err(), "too wide");
    assert_eq!(totals(), zero);
    limits.charge_session(&tx, &c(2, 17)).unwrap();
    assert_eq!(totals().1, zero.1 + 17);
    assert!(
        limits.append(&tx, 4, &[], None).is_err(),
        "permits ignore the promise"
    );
    drop(tx);
    {
        let c = room.store.connection_for_local_mutation().unwrap();
        assert!(
            !crate::tasks::budget::journal(&c, limit, 4).unwrap(),
            "task ignores the promise"
        );
    }
    let tx = raw.transaction_with_behavior(Immediate).unwrap();
    assert!(
        limits.charge_session(&tx, &c(2, 2)).is_err(),
        "second invitation"
    );
    limits.rollback_session(&c(2, 17));
    assert_eq!(totals(), zero, "taken back");
    limits.record_session_deliveries(15).unwrap();
    assert!(
        limits.charge_session(&tx, &c(2, 4)).is_err(),
        "saved rows count"
    );
}
