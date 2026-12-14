//! The controlled Store observation creates an immutable join audience.
//! It does not assert that a physical adapter produced packets.
use super::*;
use crate::session_control::ending::budget::delivery_cost;

#[test]
fn teardown_reserves_every_left_delivery_and_the_departure_receipt() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let cost = |limit| {
        delivery_cost(
            &f.store.connection().unwrap(),
            origin.conversation_id(),
            origin.session_id(),
            limit,
        )
    };
    let (base, facts) = cost(u64::MAX).unwrap();
    assert!(base >= 2);
    assert_eq!(facts, 0);
    let read = f.store.try_native_media_read(&origin, None).unwrap();
    f.store
        .record_native_connection_flow(&origin, &read, &observed(&origin))
        .unwrap();
    let recipients=f.store.connection().unwrap().query_row("SELECT json_array_length(audience_json) FROM session_participant_facts WHERE session_id=?1 AND kind='session_participant_joined'",[origin.session_id()],|r|r.get::<_,u64>(0)).unwrap();
    assert!(recipients > 0);
    assert!(matches!(cost(1), Err(connect_durable::Error::Busy)));
    assert_eq!(cost(2).unwrap(), (base + recipients, 1));
}

#[test]
fn four_public_departures_keep_each_revision_and_roll_back_a_mid_batch_failure() {
    use connect_protocol::session_control::{Action, Request};
    let (f, _, _, origin) = parent_permissions_origin(true, true, true, false, true);
    let peers: Vec<_> = (1..4)
        .map(|actor| activation::completed_peer(&f, actor))
        .collect();
    for peer in &peers {
        activation::record(&f, peer);
    }
    activation::record(&f, &origin);
    let sid = origin.session_id();
    let request = Request {
        operation_id: "multi-end".into(),
        conversation_id: f.cid.clone(),
        session_id: sid.into(),
        by_participant: None,
        expected_revision: None,
        action: Action::End {
            reason_code: 200,
            reason: "finished".into(),
        },
    };
    reconnect_fixture_change(&f, |c| {
        let joined = || {
            c.query_row("SELECT count(*) FROM session_connected_presence WHERE session_id=?1 AND state='joined'",[sid],|row|row.get::<_,u64>(0)).unwrap()
        };
        assert_eq!(joined(), 4);
        let initial = crate::session_control::view(c, &f.cid, sid).unwrap();
        let close = |tx: &rusqlite::Transaction<'_>| {
            crate::session_control::terminal(tx, &request, "ended", "finished").unwrap();
            crate::session_participant_lifecycle::ended(tx, &f.store, &f.cid, sid)
        };
        c.execute_batch("CREATE TEMP TRIGGER refuse_second BEFORE INSERT ON session_participant_facts
            WHEN NEW.kind='session_participant_left' AND EXISTS(SELECT 1 FROM session_participant_facts
            WHERE session_id=NEW.session_id AND kind=NEW.kind)
            BEGIN SELECT RAISE(ABORT,'second departure refused'); END;").unwrap();
        let tx = c.unchecked_transaction().unwrap();
        assert!(close(&tx).is_err());
        let written:u64=tx.query_row("SELECT count(DISTINCT resource_revision) FROM journal WHERE kind='session_participant_left'",[],|r|r.get(0)).unwrap();
        assert_eq!(written, 1);
        tx.rollback().unwrap();
        assert_eq!(joined(), 4);
        assert_eq!(
            crate::session_control::view(c, &f.cid, sid).unwrap(),
            initial
        );
        c.execute_batch("DROP TRIGGER refuse_second").unwrap();
        let tx = c.unchecked_transaction().unwrap();
        let result = close(&tx).unwrap();
        tx.commit().unwrap();
        assert_eq!(joined(), 0);
        assert_eq!(result.revision, initial.revision + 5);
        assert_eq!(
            result,
            crate::session_control::view(c, &f.cid, sid).unwrap()
        );
        let revisions=c.prepare("SELECT DISTINCT resource_revision FROM journal WHERE kind='session_participant_left'
            ORDER BY resource_revision").unwrap().query_map([],|r|r.get::<_,u64>(0)).unwrap()
            .collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(
            revisions,
            ((initial.revision + 2)..=result.revision).collect::<Vec<_>>()
        );
    });
}
