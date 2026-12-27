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

#[test]
fn mixed_history_cursor_crosses_restart_without_replaying_a_withdrawn_epoch() {
    let mut room = Room::seeded(1);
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
