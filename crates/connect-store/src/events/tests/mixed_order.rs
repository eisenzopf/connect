//! SDK-003 / TX-020 and SDK-025 / TX-021 retain one installation cursor.
//! SQL is an independent oracle here, never the installed rank reader.
use super::*;
use crate::journal_append::{append_new, JournalRow};

fn check_order(c: &Connection) -> connect_durable::JournalCut {
    let head = order::cut(c, 0).unwrap();
    let expected = c
        .query_row(
            "SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name='journal'),0),
          coalesce((SELECT max(seq) FROM durable_journal_facts),0),floor
          FROM journal_retention WHERE singleton=1",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            },
        )
        .unwrap();
    assert_eq!((head.ordinary, head.sessions, head.floor), expected);
    let end = head.ordinary + head.sessions;
    for rank in 0..=end + 1 {
        let prefix: i64 = c.query_row(
            "SELECT coalesce(max(seq),0) FROM durable_journal_facts WHERE seq+ordinary_anchor<=?1",
            [rank], |r| r.get(0),
        ).unwrap();
        let cut = order::cut(c, rank).unwrap();
        assert_eq!(cut.session_prefix, prefix);
        if cut.session_hit {
            assert_eq!(order::session_rank(c, prefix).unwrap(), rank);
        } else if rank <= end {
            assert_eq!(order::ordinary_rank(c, rank - prefix).unwrap(), rank);
        }
    }
    head
}

#[test]
fn mounted_mixed_order_keeps_conflict_slots_rollback_floor_and_recovery() {
    let f = Fixture::new();
    let initial = check_order(&f.store.connection().unwrap());
    {
        let mut c = f.conversation_fixture_writer();
        crate::journal_append::append_all(&c, &[]).unwrap();
        let tx = c.transaction().unwrap();
        crate::journal_append::append_all(&tx, &[]).unwrap();
        tx.commit().unwrap();
    }
    let unchanged = check_order(&f.store.connection().unwrap());
    assert_eq!(unchanged.ordinary, initial.ordinary);
    assert_eq!(unchanged.sessions, initial.sessions);
    let cursor = f.snapshot(1, 1).cursor;
    let row = |id: &str| JournalRow {
        observed_at: Some(1),
        ..JournalRow::new(id, &f.ids[1], &f.cid, "conversation_changed")
    };
    {
        let mut c = f.conversation_fixture_writer();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        assert_eq!(
            append_new(&tx, &[row("ordered"), row("ordered")]).unwrap(),
            1
        );
        assert_eq!(check_order(&tx).ordinary, initial.ordinary + 2);
        let mark = f.store.authority_writer_boundary.operation_mark().unwrap();
        tx.execute_batch("SAVEPOINT order_tail").unwrap();
        assert_eq!(append_new(&tx, &[row("tail")]).unwrap(), 1);
        tx.execute_batch("ROLLBACK TO order_tail; RELEASE order_tail")
            .unwrap();
        f.store
            .authority_writer_boundary
            .restore_operations(mark)
            .unwrap();
        assert_eq!(check_order(&tx).ordinary, initial.ordinary + 2);
        tx.rollback().unwrap();
        assert_eq!(check_order(&c), initial);
    }
    {
        let c = f.conversation_fixture_writer();
        assert_eq!(
            append_new(&c, &[row("ordered"), row("ordered")]).unwrap(),
            1
        );
        assert_eq!(append_new(&c, &[row("ordered")]).unwrap(), 0);
        assert_eq!(check_order(&c).ordinary, initial.ordinary + 3);
    }
    f.send("after-gap", 1, "after ordinary slots");
    let after = check_order(&f.store.connection().unwrap());
    assert!(after.sessions > initial.sessions);
    assert!(!f.events(1, &cursor, 1).resync_required);
    assert_eq!(
        f.store
            .prune_conversation_journal(crate::now() - 31 * 86400, 32)
            .unwrap(),
        1
    );
    let pruned = check_order(&f.store.connection().unwrap());
    assert_eq!(pruned.ordinary, after.ordinary);
    assert_eq!(pruned.floor, initial.ordinary + 1);
    assert!(f.events(1, &cursor, 1).resync_required);
    let Fixture {
        dir,
        session_host,
        store,
        ..
    } = f;
    drop(session_host);
    drop(store);
    let restored =
        Store::open_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    let recovered = check_order(&restored.connection().unwrap());
    assert_eq!(
        (recovered.ordinary, recovered.floor),
        (pruned.ordinary, pruned.floor)
    );
    assert!(recovered.sessions >= pruned.sessions);
}

#[test]
fn sdk_003_snapshot_and_sdk_025_events_do_not_query_rank_on_mounted_owner() {
    thread_local! {
        static STATEMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static RANK_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        STATEMENTS.set(STATEMENTS.get() + 1);
        let text = sql.to_ascii_lowercase().replace(char::is_whitespace, "");
        if [
            "sqlite_sequence",
            "journal_retention",
            "max(seq)fromdurable_journal_facts",
            "seq+ordinary_anchor",
            "f.seq+f.ordinary_anchor",
            "orderbyordinary_anchordesc",
        ]
        .iter()
        .any(|s| text.contains(*s))
        {
            RANK_READS.set(RANK_READS.get() + 1);
        }
    }
    let f = Fixture::new();
    f.store
        .snapshot_reader
        .take(None)
        .unwrap()
        .trace(Some(trace));
    let snapshot = f.snapshot(1, 1);
    f.store.snapshot_reader.take(None).unwrap().trace(None);
    assert!(
        STATEMENTS.replace(0) > 0,
        "snapshot reader trace was not installed"
    );
    assert_eq!(RANK_READS.replace(0), 0);
    f.send("rank-trace", 1, "visible after refresh");
    {
        let mut c = f.store.connection().unwrap();
        c.trace(Some(trace));
        STATEMENTS.set(0);
        let cut = order::cut(&c, 0).unwrap();
        assert!(cut.sessions > 0);
        let end = order::session_rank(&c, cut.sessions).unwrap();
        assert_eq!(order::cut(&c, end).unwrap().session_prefix, cut.sessions);
        assert_eq!(high_watermark(&c).unwrap(), cut.ordinary);
        assert_eq!(STATEMENTS.get(), 0, "rank-only lookup issued SQL");
    }
    let page = f.events(1, &snapshot.cursor, 1);
    f.store.connection().unwrap().trace(None);
    assert_eq!(page.events.len(), 1);
    assert!(STATEMENTS.get() > 0, "catch-up trace was not installed");
    assert_eq!(RANK_READS.get(), 0);
}

#[test]
fn mounted_inbox_skips_later_ordinary_allocations_without_losing_the_boundary() {
    thread_local! {
        static SQL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static ORDINARY: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        SQL.set(SQL.get() + 1);
        if sql.contains("visible_journal") {
            ORDINARY.set(ORDINARY.get() + 1);
        }
    }

    let f = Fixture::new();
    let narrow = f
        .store
        .issue(
            &f.ids[1],
            Scope::messaging(vec![f.ids[2].clone()]),
            crate::now() + 300,
        )
        .unwrap();
    f.send("early-private", 2, "another audience");
    f.send("early", 1, "before ordinary");
    {
        let c = f.conversation_fixture_writer();
        let row = || JournalRow::new("between", &f.ids[1], &f.cid, "conversation_changed");
        assert_eq!(append_new(&c, &[row(), row()]).unwrap(), 1);
    }
    f.send("late", 1, "after ordinary");

    let page = |key: &str, cursor, limit| {
        let Outcome::Inbox { events, cursor } = f
            .store
            .execute(
                key,
                &Operation::Inbox {
                    cursor,
                    wait_ms: 0,
                    limit,
                },
            )
            .unwrap()
        else {
            panic!("missing inbox")
        };
        (events, cursor)
    };
    f.store.connection().unwrap().trace(Some(trace));
    SQL.set(0);
    // A narrow reader consumes a position without learning the source.
    let (hidden, position) = page(&narrow.id, None, 1);
    assert!(hidden.is_empty());
    assert!(position.is_some());
    let (first, after) = page(&f.keys[1], None, 1);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].message.as_ref().unwrap().body, "before ordinary");
    assert_eq!(
        SQL.get(),
        0,
        "a later ordinary row caused SQL on an earlier page"
    );

    // The page spanning both streams must stop at the ordinary event,
    // even though both available message positions would fill the limit.
    let (together, _) = page(&f.keys[1], None, 2);
    assert_eq!(together.len(), 2);
    assert_eq!(together[0].id, first[0].id);
    assert_eq!(together[1].id, "between");
    assert!(ORDINARY.get() > 0, "ordinary query trace was not installed");
    let (middle, next) = page(&f.keys[1], after, 1);
    assert_eq!(middle.len(), 1);
    assert_eq!(middle[0].id, "between");
    let (last, _) = page(&f.keys[1], next, 1);
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].message.as_ref().unwrap().body, "after ordinary");
    f.store.connection().unwrap().trace(None);
}

/// A page that stops at the hidden-receipt bound must not take a later
/// ordinary event, or its cursor would pass a message that was never read.
#[test]
fn an_inbox_page_that_stops_among_hidden_receipts_takes_nothing_after_them() {
    use connect_protocol::receipts::ClientReceiptState;
    let f = Fixture::new();
    let page = |cursor: Option<String>, limit| {
        let Outcome::Inbox { events, cursor } = f
            .store
            .execute(
                &f.keys[0],
                &Operation::Inbox {
                    cursor,
                    wait_ms: 0,
                    limit,
                },
            )
            .unwrap()
        else {
            panic!("missing inbox")
        };
        (events, cursor)
    };
    let ordinary = |id: &str| {
        let c = f.conversation_fixture_writer();
        let row = JournalRow::new(id, &f.ids[0], &f.cid, "conversation_changed");
        assert_eq!(append_new(&c, &[row]).unwrap(), 1);
    };
    let preferences = |id: &str, on: bool| {
        f.store
            .execute(
                &f.keys[1],
                &Operation::ReceiptPreferencesSet {
                    request_id: id.into(),
                    conversation_id: f.cid.clone(),
                    delivery: on,
                    read: on,
                },
            )
            .unwrap();
    };
    let send = |key: &str, id: &str, to: usize| {
        let Outcome::Accepted { message_id, .. } = f
            .store
            .execute(
                key,
                &Operation::Send {
                    request_id: id.into(),
                    conversation_id: f.cid.clone(),
                    message: MessageDraft::text(
                        MessageAudience::Participants(vec![f.participant(to)]),
                        id,
                    ),
                },
            )
            .unwrap()
        else {
            panic!("missing message")
        };
        message_id
    };
    preferences("on", true);
    let messages = (0..129)
        .map(|n| send(&f.keys[0], &format!("sent-{n}"), 1))
        .collect::<Vec<_>>();
    let mut start = None;
    loop {
        let (events, next) = page(start.clone(), 100);
        if events.is_empty() && next == start {
            break;
        }
        start = next;
    }
    ordinary("early");
    // Two reports on each message: 258 receipts, two more than one read scans.
    for (n, message) in messages.iter().enumerate() {
        for (name, state) in [
            ("delivered", ClientReceiptState::Delivered),
            ("read", ClientReceiptState::Read),
        ] {
            f.store
                .execute(
                    &f.keys[1],
                    &Operation::MessageReceipt {
                        request_id: format!("{name}-{n}"),
                        conversation_id: f.cid.clone(),
                        message_id: message.clone(),
                        state,
                    },
                )
                .unwrap();
        }
    }
    preferences("off", false);
    let visible = send(&f.keys[1], "visible", 0);
    ordinary("late");

    let (first, next) = page(start, 3);
    assert_eq!(
        first.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        ["early"]
    );
    let (second, _) = page(next, 3);
    assert_eq!(second.len(), 2);
    assert_eq!(second[0].message.as_ref().unwrap().id, visible);
    assert_eq!(second[1].id, "late");
}

#[test]
fn event_page_skips_only_ordinary_rows_beyond_visible_lookahead() {
    thread_local! {
        static ORDINARY: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        if sql.contains("visible_journal") {
            ORDINARY.set(ORDINARY.get() + 1);
        }
    }

    let f = Fixture::new();
    let start = f.snapshot(1, 1).cursor;
    f.send("first", 1, "before");
    f.send("hidden", 2, "other audience");
    f.send("second", 1, "lookahead");
    {
        let c = f.conversation_fixture_writer();
        let row = || JournalRow::new("other", &f.ids[2], &f.cid, "conversation_changed");
        assert_eq!(append_new(&c, &[row(), row()]).unwrap(), 1);
    }
    f.send("last", 1, "after");

    f.store.connection().unwrap().trace(Some(trace));
    ORDINARY.set(0);
    let first = f.events(1, &start, 1);
    assert!(first.has_more);
    assert_eq!(first.events.len(), 1);
    assert_eq!(ORDINARY.get(), 0);
    let second = f.events(1, &first.cursor, 1);
    assert!(second.has_more);
    assert_eq!(second.events.len(), 1);
    assert!(
        ORDINARY.get() > 0,
        "lookahead crossed an ordinary allocation"
    );
    let last = f.events(1, &second.cursor, 1);
    assert!(!last.has_more);
    assert_eq!(last.events.len(), 1);
    let all = f.events(1, &start, 10);
    assert!(!all.has_more);
    assert_eq!(all.events.len(), 3);
    // Each opaque cursor has its own nonce. Compare the event identities
    // and resume both final positions through the public reader.
    let paged = [first.events, second.events, last.events].concat();
    assert!(all
        .events
        .iter()
        .zip(&paged)
        .all(|(a, b)| a.event_id == b.event_id && a.data == b.data));
    for position in [last.cursor, all.cursor] {
        let next = f.events(1, &position, 1);
        assert!(next.events.is_empty() && !next.has_more);
    }
    f.store.connection().unwrap().trace(None);
}

#[test]
fn mounted_event_page_binds_the_prepared_member_and_rechecks_on_release() {
    let f = Fixture::new();
    let after = f.snapshot(1, 1).cursor;
    f.send("addressed", 1, "one recipient");
    let other = f.participant(2);
    let mut c = f.store.connection().unwrap();
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let actor = actor_from_connection(&tx, &f.keys[1]).unwrap();
    let tokens = cursor::EventKey::new(&tx);
    let mut plan = admission::prepare(
        &tx,
        &actor,
        &f.cid,
        &EventQuery {
            after: Some(after),
            limit: Some(1),
            ..Default::default()
        },
        &f.store,
        &tokens,
        None,
    )
    .unwrap();
    assert!(!plan.needs_resync);
    let project = |plan: &admission::Prepared| journal::page(&tx, &actor, &f.cid, plan, &tokens);
    let (events, _, more) = project(&plan).unwrap();
    assert_eq!(events.len(), 1);
    assert!(!more);
    assert!(matches!(&events[0].event.data, JournalData::Message(m) if m.body == "one recipient"));

    // An active member from another audience, a different admission epoch
    // or a withdrawn appearance cannot borrow this projection.
    let member = plan.member.clone();
    plan.member.identity_id = f.ids[2].clone();
    assert_eq!(project(&plan).err().unwrap().code, "forbidden");
    plan.member = member.clone();
    plan.member.membership_epoch += 1;
    assert_eq!(project(&plan).err().unwrap().code, "forbidden");
    plan.member = member.clone();
    plan.member.active = false;
    assert_eq!(project(&plan).err().unwrap().code, "forbidden");

    // Release still checks the current participant and epoch independently
    // of the view that authorized the selected delivery.
    let fresh = actor_from_connection(&tx, &f.keys[1]).unwrap();
    let release = |participant: &str, epoch| {
        check_page_actor(&tx, &f.cid, &actor, &fresh, participant, epoch)
    };
    release(&member.participant_id, member.membership_epoch).unwrap();
    assert_eq!(
        release(&other, member.membership_epoch).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        release(&member.participant_id, member.membership_epoch + 1)
            .unwrap_err()
            .code,
        "forbidden"
    );
}
