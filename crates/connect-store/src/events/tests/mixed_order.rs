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
