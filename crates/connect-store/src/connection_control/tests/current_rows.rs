//! Reads that once answered from a remembered result must see a row change on
//! the very next call, in the same second, with nothing remembered between.
use super::*;
use connect_protocol::events::SnapshotQuery;

fn write(f: &Fixture, sql: &str, params: impl rusqlite::Params) {
    let writer = f.controlled_conversation_writer(0);
    let c = f.store.connection_with_authority(&writer).unwrap();
    assert!(matches!(c.execute(sql, params), Ok(1..)), "{sql}");
}

/// The offer's own operation, as its owner sees it.
fn offer_record(f: &Fixture) -> (String, String) {
    let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT record_id,operation_id FROM operations WHERE owner_id=?1 AND command_type='connection.offer' ORDER BY created_at LIMIT 1",
            [owner],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

#[test]
fn an_operation_status_read_sees_its_row_change_at_once() {
    let f = Fixture::new();
    let _origin = consultation_reads::ready(&f, 0);
    let (record, operation) = offer_record(&f);
    let get = || {
        f.store
            .execute_operation_action(
                &f.keys[0],
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: operation.clone(),
                },
            )
            .unwrap()
    };
    let before = get();
    write(
        &f,
        "UPDATE operations SET revision=revision+1 WHERE record_id=?1",
        [&record],
    );
    assert_eq!(get().revision, before.revision + 1, "operation row");
}

/// Control receipts are written once, at completion, and never change. What
/// can go stale is the answer "no receipt yet": the next call after the
/// receipt is written must find it.
#[test]
fn a_control_receipt_read_sees_a_new_receipt_at_once() {
    let f = Fixture::new();
    let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let read = || {
        let c = f.store.connection().unwrap();
        crate::operations::receipts::receipt(&c, &owner, "second-room").unwrap()
    };
    assert!(read().is_none());
    let identity = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let Outcome::Conversation(room) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::Create {
                request_id: "second-room".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    identity,
                ]),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let saved = read().expect("the new receipt was not found");
    assert_eq!(saved.conversation_id.as_deref(), Some(room.id.as_str()));
}

#[test]
fn a_native_media_read_sees_a_revocation_at_once() {
    let f = Fixture::new();
    let origin = consultation_reads::ready(&f, 0);
    assert!(f.store.try_native_media_read(&origin, None).is_ok());
    write(
        &f,
        "UPDATE credentials SET revoked=1 WHERE id=?1",
        [&f.keys[0]],
    );
    assert!(
        f.store.try_native_media_read(&origin, None).is_err(),
        "a revoked credential still read media"
    );
}

#[test]
fn a_conversation_snapshot_sees_a_participant_leave_at_once() {
    let f = Fixture::new();
    let snapshot = || {
        f.store
            .conversation_snapshot(&f.keys[0], &f.cid, SnapshotQuery::default())
            .unwrap()
    };
    let before = serde_json::to_value(snapshot()).unwrap().to_string();
    write(
        &f,
        "UPDATE participants SET active=0 WHERE participant_id=?1",
        [&f.pids[1]],
    );
    let after = serde_json::to_value(snapshot()).unwrap().to_string();
    assert_ne!(after, before, "the snapshot kept a departed participant");
}
