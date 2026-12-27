//! Controlled writer callbacks, not positive physical IO evidence.
use super::*;
use connect_protocol::events::{EventQuery, JournalData, SnapshotQuery};
use connect_protocol::native_data::WriteDisposition as D;

/// The signed result of each recorded write fact. A reservation has none.
fn write_results(store: &Store) -> Vec<Value> {
    store
        .connection()
        .unwrap()
        .prepare("SELECT body FROM durable_journal_facts WHERE subject_kind=?1 ORDER BY seq")
        .unwrap()
        .query_map(
            [connect_durable::session_journal::SUBJECT_NATIVE_DATA_WRITE],
            |r| r.get::<_, Vec<u8>>(0),
        )
        .unwrap()
        .map(|body| {
            serde_json::from_slice::<Value>(&body.unwrap()).unwrap()["write"]["result"].clone()
        })
        .collect()
}
fn fixture_for(
    actor: usize,
) -> (
    Fixture,
    crate::NativeDataWriter,
    crate::NativeStreamLease,
    String,
) {
    let (f, request, _) = data_request(true);
    let mut target = f.native_request_for(actor, 600, "writer-target");
    let PeerCommand::NativeConnectionOffer(offer) = &mut target.command else {
        panic!()
    };
    offer.offer = json!({"substrate":"quic","capabilities":{"data_protocols":["json"],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_offered":[{"id":"application-in","kind":"data","direction":"recvonly","codec_preferences":["json"]}]});
    let grant = f.offer_writer(&target);
    let (target_lease, origin) = f.begin_offer(actor, &grant);
    let writer = f.store.native_data_writer(&origin).unwrap();
    f.ready_offer(actor, &grant, &target_lease, &origin);
    drop(grant);
    f.offers.lock().unwrap().push(target_lease);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    drop(proof);
    (f, writer, lease, origin.runtime_connection_id().into())
}
fn fixture() -> (
    Fixture,
    crate::NativeDataWriter,
    crate::NativeStreamLease,
    String,
) {
    fixture_for(1)
}
fn reserve(f: &Fixture, writer: &crate::NativeDataWriter, lease: &crate::NativeStreamLease) {
    f.store
        .try_reserve_native_data_write(
            writer,
            "publish-application",
            "application-message",
            lease.runtime_connection_id(),
        )
        .unwrap();
}
fn record(
    f: &Fixture,
    writer: &crate::NativeDataWriter,
    lease: &crate::NativeStreamLease,
    target: &str,
    d: D,
) -> crate::Result<()> {
    f.store.try_record_native_data_write(
        writer,
        "publish-application",
        "application-message",
        lease.runtime_connection_id(),
        target,
        d,
    )
}
#[test]
fn native_data_writer_reserves_before_io_and_records_one_typed_local_fact_without_completing_queue_work(
) {
    let (f, w, lease, target) = fixture();
    let cursor = f
        .store
        .conversation_snapshot(&f.keys[0], &f.cid, SnapshotQuery::default())
        .unwrap()
        .cursor;
    assert_eq!(
        record(&f, &w, &lease, &target, D::LocalWritten)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let before = f.count("journal");
    let receipts = f.count("message_receipts");
    reserve(&f, &w, &lease);
    reserve(&f, &w, &lease);
    assert_eq!(f.count("native_data_writes"), 1);
    assert_eq!(f.count("journal"), before);
    record(&f, &w, &lease, &target, D::LocalWritten).unwrap();
    record(&f, &w, &lease, &target, D::LocalWritten).unwrap();
    assert_eq!(f.count("journal"), before + 1);
    assert_eq!(
        record(&f, &w, &lease, &target, D::SubmissionUnknown)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert!(f
        .store
        .try_reserve_native_data_write(
            &w,
            "publish-application",
            "application-message",
            lease.runtime_connection_id()
        )
        .is_err());
    let page = f
        .store
        .conversation_events(
            &f.keys[0],
            &f.cid,
            EventQuery {
                after: Some(cursor),
                ..Default::default()
            },
        )
        .unwrap();
    let facts: Vec<_> = page
        .events
        .iter()
        .filter(|e| e.kind == "native_data_write")
        .collect();
    assert_eq!(facts.len(), 1);
    let JournalData::NativeDataWrite(fact) = &facts[0].data else {
        panic!()
    };
    assert_eq!(fact.disposition, D::LocalWritten);
    assert_eq!(fact.message_id, "application-message");
    assert_eq!(fact.participant_id, f.pids[1]);
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT state FROM current_native_operations WHERE record_id=?1",
            [lease.record_id()],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "preparing"
    );
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM message_receipts", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        receipts
    );
}
#[test]
fn native_data_writer_historical_fact_survives_cancel_revocation_and_retired_target_without_revival(
) {
    let (f, w, lease, target) = fixture();
    reserve(&f, &w, &lease);
    f.store
        .execute_operation_action(
            &f.admin,
            connect_protocol::transitions::OperationAction::Cancel {
                operation_id: "cancel-writer-source".into(),
                target_operation_id: "publish-application".into(),
                reason: None,
            },
        )
        .unwrap();
    f.revoke_key(&f.keys[1]);
    f.retire_connection("connection-writer-target");
    f.remove_member(1);
    let member = f.remove_member(0);
    f.readmit_member(member);
    record(&f, &w, &lease, &target, D::SubmissionUnknown).unwrap();
    let c = f.store.connection().unwrap();
    // The publisher's original appearance, not its readmission, hears it.
    let heard: Vec<(i64, i64)> = c
        .prepare(
            "SELECT d.recipient_k,d.membership_epoch FROM durable_journal_deliveries d
             JOIN durable_journal_facts f ON f.seq=d.seq WHERE f.subject_kind=?1",
        )
        .unwrap()
        .query_map(
            [connect_durable::session_journal::SUBJECT_NATIVE_DATA_WRITE],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let publisher = c
        .query_row(
            "SELECT DISTINCT actor_k FROM durable_journal_facts WHERE subject_kind=?1",
            [connect_durable::session_journal::SUBJECT_NATIVE_DATA_WRITE],
            |r| r.get::<_, i64>(0),
        )
        .unwrap();
    assert_eq!(heard, [(publisher, 1)]);
    assert_eq!(
        c.query_row(
            "SELECT state FROM current_native_operations WHERE record_id=?1",
            [lease.record_id()],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "unknown"
    );
    assert_eq!(c.query_row("SELECT state FROM current_native_connections WHERE id=(SELECT connection_id FROM current_native_offers WHERE runtime_connection_id=?1)",[&target],|r|r.get::<_,String>(0)).unwrap(),"retired");
}
#[test]
fn native_data_writer_storage_failure_retains_original_reservation_and_same_callback_recovers() {
    let (f, w, lease, target) = fixture();
    reserve(&f, &w, &lease);
    f.fail_native_facts();
    assert_eq!(
        record(&f, &w, &lease, &target, D::LocalWritten)
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    assert_eq!(write_results(&f.store), [Value::Null]);
    f.restore_native_facts();
    record(&f, &w, &lease, &target, D::LocalWritten).unwrap();
    assert_eq!(f.count("native_data_writes"), 1);
}
#[test]
fn native_data_writer_capacity_is_reserved_before_write_and_exchanged_for_exactly_one_fact() {
    let (mut f, w, lease, target) = fixture();
    f.store.limits.journal_events = f.count("journal");
    assert_eq!(
        f.store
            .try_reserve_native_data_write(
                &w,
                "publish-application",
                "application-message",
                lease.runtime_connection_id()
            )
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    assert_eq!(f.count("native_data_writes"), 0);
    // Find the exact shared-budget boundary rather than assume other native
    // lifetime/operation reservations do not exist in this realistic fixture.
    while f
        .store
        .try_reserve_native_data_write(
            &w,
            "publish-application",
            "application-message",
            lease.runtime_connection_id(),
        )
        .is_err()
    {
        f.store.limits.journal_events += 1;
    }
    assert!(!crate::conversations::writer_capacity(&f.store, 1));
    record(&f, &w, &lease, &target, D::LocalWritten).unwrap();
    assert!(!crate::conversations::writer_capacity(&f.store, 1));
}
#[test]
fn native_data_writer_refusal_before_admission_is_recorded_but_cannot_become_written() {
    let (f, w, lease, target) = fixture();
    record(&f, &w, &lease, &target, D::NotStarted).unwrap();
    record(&f, &w, &lease, &target, D::NotStarted).unwrap();
    assert_eq!(
        record(&f, &w, &lease, &target, D::LocalWritten)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(f.count("native_data_writes"), 1);
}
#[test]
fn native_data_writer_refuses_wrong_source_message_operation_target_and_store_without_facts() {
    let (f, w, lease, target) = fixture();
    let before = f.count("journal");
    for (op, msg, source, to) in [
        (
            "different",
            "application-message",
            lease.runtime_connection_id(),
            target.as_str(),
        ),
        (
            "publish-application",
            "different",
            lease.runtime_connection_id(),
            target.as_str(),
        ),
        (
            "publish-application",
            "application-message",
            "different",
            target.as_str(),
        ),
        (
            "publish-application",
            "application-message",
            lease.runtime_connection_id(),
            "different",
        ),
    ] {
        assert_eq!(
            f.store
                .try_record_native_data_write(&w, op, msg, source, to, D::NotStarted)
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
    let other = Fixture::new();
    assert_eq!(
        other
            .store
            .try_record_native_data_write(
                &w,
                "publish-application",
                "application-message",
                lease.runtime_connection_id(),
                &target,
                D::NotStarted
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(f.count("journal"), before);
    assert_eq!(f.count("native_data_writes"), 0);
}
#[test]
fn native_data_writer_callback_refuses_store_contention_immediately_and_retries_same_identity() {
    let (f, w, lease, target) = fixture();
    reserve(&f, &w, &lease);
    let held = f.store.connection().unwrap();
    let start = std::time::Instant::now();
    assert_eq!(
        record(&f, &w, &lease, &target, D::LocalWritten)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert!(start.elapsed() < Duration::from_millis(100));
    drop(held);
    record(&f, &w, &lease, &target, D::LocalWritten).unwrap();
}
#[test]
fn native_data_writer_successor_marks_only_pending_original_writes_unknown_and_rejects_old_tokens()
{
    let (f, w, lease, target) = fixture();
    reserve(&f, &w, &lease);
    let path = f.store.path.clone();
    let before = f.count("journal");
    assert_eq!(f.store.recover_native_data_writes(256).unwrap(), 0);
    // A lease keeps its acceptance witness, and so its installation.
    drop(f.offers);
    drop(f.store);
    // The test Session host's reader also holds this installation.
    drop(f._session_host.unwrap().stop_for_restart());
    let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    assert_eq!(
        successor
            .try_record_native_data_write(
                &w,
                "publish-application",
                "application-message",
                lease.runtime_connection_id(),
                &target,
                D::LocalWritten
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(successor.recover_native_data_writes(1).unwrap(), 1);
    assert_eq!(successor.recover_native_data_writes(1).unwrap(), 0);
    assert_eq!(
        write_results(&successor),
        [
            Value::Null,
            json!(["submission_unknown", "runtime_recovery"])
        ]
    );
    assert_eq!(stored(&successor, "journal"), before + 1);
}

#[test]
fn native_data_writer_genuine_unaddressed_target_cannot_reserve_or_record_a_write_and_refusal_releases_without_facts(
) {
    let (f, w, lease, target) = fixture_for(2);
    assert_eq!(
        f.store
            .try_reserve_native_data_write(
                &w,
                "publish-application",
                "application-message",
                lease.runtime_connection_id()
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        record(&f, &w, &lease, &target, D::LocalWritten)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let before = f.count("journal");
    record(&f, &w, &lease, &target, D::NotStarted).unwrap();
    assert_eq!(f.count("journal"), before);
    assert_eq!(f.count("native_data_writes"), 0);
}
#[test]
fn native_data_writer_sqlite_writer_contention_never_waits_and_preserves_pending_identity() {
    let (f, w, lease, target) = fixture();
    reserve(&f, &w, &lease);
    let other = rusqlite::Connection::open(&f.store.path).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let start = std::time::Instant::now();
    assert_eq!(
        record(&f, &w, &lease, &target, D::LocalWritten)
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    assert!(start.elapsed() < Duration::from_millis(100));
    other.execute_batch("ROLLBACK").unwrap();
    assert_eq!(write_results(&f.store), [Value::Null]);
    record(&f, &w, &lease, &target, D::LocalWritten).unwrap();
}
