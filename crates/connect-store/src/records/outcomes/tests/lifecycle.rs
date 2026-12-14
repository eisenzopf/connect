use super::*;
use connect_protocol::events::{JournalData, RecordAvailability};
use rusqlite::{params, Connection};

fn finish(c: &Connection, f: &Fixture, sid: &str, reason: &str) -> connect_protocol::Result<()> {
    c.execute(
        "UPDATE sessions SET state='ended',ended_reason=?2,updated_at=200 WHERE id=?1",
        params![sid, reason],
    )
    .unwrap();
    let session = crate::session_control::view(c, "conv_one", sid)?;
    crate::session_control::emit_invitation_decision(c, "conv_one", sid, "end", &session, &f.store)
}

#[test]
fn invalid_terminal_snapshot_refuses_the_whole_append_instead_of_losing_the_fact() {
    let f = Fixture::new();
    {
        let mut c = f.writer();
        let tx = c.transaction().unwrap();
        assert!(finish(&tx, &f, "sess_one", &"x".repeat(513)).is_err());
        let written: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM journal WHERE kind='session_control'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(written, 0);
        tx.rollback().unwrap();
    }
    assert_eq!(f.store.session_lifecycle_hint_watermark().unwrap(), 0);
    assert!(f.store.pending_record_intents(1).unwrap().is_empty());
    let mut c = f.writer();
    let tx = c.transaction().unwrap();
    finish(&tx, &f, "sess_one", "finished").unwrap();
    tx.commit().unwrap();
    drop(c);
    assert_eq!(f.store.session_lifecycle_hint_watermark().unwrap(), 1);
}

#[test]
fn terminal_and_record_ready_cross_a_page_and_reopen_with_their_original_keys() {
    let f = Fixture::new();
    let mut originals = Vec::new();
    for i in 0..9 {
        let sid = format!("sess_order_{i}");
        {
            let mut c = f.writer();
            let tx = c.transaction().unwrap();
            tx.execute("INSERT INTO sessions(id,conversation_id,initiator_id,participant_id,state,media,created_at,updated_at)
                VALUES(?1,'conv_one','id_a','id_b','accepted','[\"audio\"]',100,100)",[&sid]).unwrap();
            tx.execute("INSERT INTO session_participants SELECT ?1,conversation_id,tenant_id,participant_id,membership_epoch,role,state
                FROM session_participants WHERE session_id='sess_one'",[&sid]).unwrap();
            finish(&tx, &f, &sid, "finished").unwrap();
            tx.commit().unwrap();
        }
        let original = f.pending();
        assert_eq!(original.scope.session_id, sid);
        assert!(f
            .store
            .finalize_record_intent(&original.uuid, |i| Ok(encoded(i)))
            .unwrap());
        originals.push((sid, original.uuid));
    }
    let before = f.store.session_lifecycle_hint_page(1).unwrap();
    assert_eq!(before.len(), Store::LIFECYCLE_PAGE_SIZE);
    assert_eq!(before.last().unwrap().0, 17);
    let path = f.store.path().to_owned();
    drop(f.store);
    let store = Store::open(&path, Limits::default()).unwrap();
    let mut rows = store.session_lifecycle_hint_page(1).unwrap();
    assert_eq!(rows, before);
    rows.extend(store.session_lifecycle_hint_page(17).unwrap());
    assert!(store.session_lifecycle_hint_page(18).unwrap().is_empty());
    assert_eq!(store.session_lifecycle_hint_watermark().unwrap(), 18);
    assert_eq!(rows.len(), 17);
    for (index, (seq, room, event, _)) in rows.into_iter().enumerate() {
        assert_eq!(seq, index as u64 + 2);
        assert_eq!(room, "conv_one");
        let (sid, id) = &originals[(seq as usize - 1) / 2];
        match event {
            JournalData::SessionEnded(fact) if seq % 2 == 1 => assert_eq!(&fact.session.id, sid),
            JournalData::Record(RecordAvailability::Ready {
                session_id, uuid, ..
            }) if seq % 2 == 0 => {
                assert_eq!(&session_id, sid);
                assert_eq!(&uuid, id);
            }
            _ => panic!("wrong event at {seq}"),
        }
    }
}
