//! ALIGN-022/052, RT-8. The imported prefix and the owner's sends share
//! one cursor. Its position survives restart, not its reader's appearance.
use super::Room;
use crate::{AuthorityMode, AuthorityScope};
use connect_protocol::{
    messages::{HistoryQuery, MessageDraft},
    Operation, Outcome,
};

fn send(room: &Room, id: &str) {
    let mut message = MessageDraft::text_all(id);
    message.msg_id = Some(id.into());
    room.store
        .execute(
            &room.key,
            &Operation::Send {
                request_id: format!("send-{id}"),
                conversation_id: room.cid.clone(),
                message,
            },
        )
        .unwrap();
}

fn page(
    room: &Room,
    key: &str,
    cursor: Option<&str>,
    since: Option<&str>,
) -> connect_protocol::Result<(Vec<String>, Option<String>)> {
    let mut c = room.store.connection()?;
    let actor = crate::identity::actor_from_connection(&c, key)?;
    thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    SQL.set(0);
    c.trace(Some(|_| SQL.set(SQL.get() + 1)));
    let result = crate::conversation_queries::history_query(
        &c,
        &actor,
        &room.cid,
        &HistoryQuery {
            cursor: cursor.map(str::to_owned),
            since_msg_id: since.map(str::to_owned),
            limit: Some(1),
            ..Default::default()
        },
        100,
    );
    c.trace(None);
    assert_eq!(
        SQL.get(),
        0,
        "mounted history cannot consult the retired prefix"
    );
    let Outcome::History { messages, next } = result? else {
        panic!("expected a history page")
    };
    assert!(messages.len() <= 1);
    Ok((messages.into_iter().map(|m| m.id).collect(), next))
}

fn addressed_room() -> (Room, String) {
    let room = Room::seeded(1);
    let peer = room
        .store
        .issue(
            &room.bob,
            crate::Scope::collaboration(vec!["*".into()]),
            crate::now() + 600,
        )
        .unwrap()
        .id;
    {
        let held = room
            .store
            .try_acquire_authority(&[
                AuthorityScope::conversation(&room.cid, AuthorityMode::Write).unwrap(),
                AuthorityScope::identity(&room.alice, AuthorityMode::Write).unwrap(),
                AuthorityScope::identity(&room.bob, AuthorityMode::Write).unwrap(),
            ])
            .unwrap();
        let mut c = room.store.connection_with_authority(&held).unwrap();
        let tx = c.transaction().unwrap();
        assert_eq!(tx.execute(
            "INSERT INTO main.message_audiences(message_id,conversation_id,participant_id,membership_epoch,purpose)
             SELECT 'source',conversation_id,participant_id,membership_epoch,
                CASE WHEN identity_id=?2 THEN 'sender' ELSE 'recipient' END
             FROM main.participants WHERE conversation_id=?1",
            rusqlite::params![room.cid, room.alice],
        ).unwrap(), 2);
        tx.commit().unwrap();
    }
    (room, peer)
}

#[test]
fn imported_receipt_uses_the_mounted_addresses_and_refuses_a_new_epoch() {
    if !crate::session_control::ending::budget::isolated_capacity(
        module_path!(),
        "imported_receipt_uses_the_mounted_addresses_and_refuses_a_new_epoch",
    ) {
        return;
    }
    let (mut room, peer) = addressed_room();
    let writer = crate::artifacts::bind_test_writer(&room.store, &[&room.alice, &room.bob]);
    let read = Operation::MessageReceipt {
        request_id: "read-import".into(),
        conversation_id: room.cid.clone(),
        message_id: "source".into(),
        state: connect_protocol::receipts::ClientReceiptState::Read,
    };
    thread_local! { static LEGACY: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    LEGACY.set(0);
    {
        let mut c = room.store.connection().unwrap();
        assert!(crate::messages::journal::index(&c).is_some());
        let owner = crate::authority_facts::active_owner(&c).unwrap();
        assert!(owner
            .facts()
            .session_budget()
            .occupancy()
            .unwrap()
            .is_some());
        let actor = crate::identity::actor_from_connection(&c, &peer).unwrap();
        c.trace(Some(|sql| {
            let sql = sql.to_ascii_lowercase();
            if sql.contains("message_audiences")
                || sql.contains("from messages")
                || sql.contains("join messages")
                || sql.contains("main.messages")
            {
                LEGACY.set(LEGACY.get() + 1);
            }
        }));
        let admit =
            |id| crate::recipient_receipts::acknowledge_authority(&c, &actor, &room.cid, id);
        assert_eq!(
            admit("source").unwrap(),
            [room.bob.clone(), room.alice.clone()]
        );
        assert_eq!(admit("missing").unwrap_err().code, "forbidden");
    }
    assert_eq!(
        room.store.execute(&room.key, &read).unwrap_err().code,
        "forbidden"
    );
    let original = room.store.execute(&peer, &read).unwrap();
    assert!(matches!(&original, Outcome::ReceiptAcknowledged(report)
        if report.message_id == "source" && report.conversation_id == room.cid));
    assert_eq!(room.store.execute(&peer, &read).unwrap(), original);
    room.store.connection().unwrap().trace(None);
    assert_eq!(LEGACY.get(), 0);
    drop(writer);
    room.store = room.store.reopened_for_test();
    assert_eq!(room.store.execute(&peer, &read).unwrap(), original);
    let count: i64 = room
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE mutation_id='read-import'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    room.readmit_bob();
    assert_eq!(
        room.store.execute(&peer, &read).unwrap_err().code,
        "forbidden"
    );
}

#[test]
fn mixed_history_cursor_crosses_restart_without_replaying_a_withdrawn_epoch() {
    let (mut room, peer) = addressed_room();
    let writer = crate::artifacts::bind_test_writer(&room.store, &[&room.alice, &room.bob]);
    // Send names deliberately sort in reverse chronological order.
    send(&room, "z-first");
    send(&room, "a-second");
    let (ids, prefix) = page(&room, &peer, None, None).unwrap();
    assert_eq!(ids, ["source"]);
    let prefix = prefix.unwrap();
    let (ids, first) = page(&room, &peer, Some(&prefix), None).unwrap();
    assert_eq!(ids, ["z-first"]);
    let first = first.unwrap();
    drop(writer);
    room.store = room.store.reopened_for_test();
    assert_eq!(
        page(&room, &peer, Some(&prefix), None).unwrap().0,
        ["z-first"]
    );
    let (ids, tail) = page(&room, &peer, Some(&first), Some("source")).unwrap();
    assert_eq!(ids, ["a-second"]);
    let tail = tail.unwrap();
    assert_eq!(
        page(&room, &peer, Some(&tail), None).unwrap(),
        (Vec::<String>::new(), None)
    );
    assert!(
        matches!(page(&room, &room.key, Some(&prefix), None), Err(e) if e.code == "invalid-request")
    );

    room.readmit_bob();
    send(&room, "new-appearance");
    for cursor in [&prefix, &first, &tail] {
        assert_eq!(
            page(&room, &peer, Some(cursor), None).unwrap().0,
            ["new-appearance"]
        );
    }
    for id in ["source", "z-first", "a-second"] {
        assert!(
            matches!(page(&room, &peer, Some(&tail), Some(id)), Err(e) if e.code == "forbidden")
        );
    }
}
