//! A completed movement is one signed decision. A successor reads it back
//! while it opens, before any identity, room or Session owner is installed.
//! Every identity here was issued through the journal and has no SQL row.
use super::*;
use connect_protocol::transitions::{
    EffectState, OperationAction, OperationRecord, OperationState, OutgoingDisposition,
};

fn get(store: &Store, key: &str, operation: &str) -> OperationRecord {
    let action = OperationAction::Get {
        operation_id: operation.into(),
    };
    store.execute_operation_action(key, action).unwrap()
}
/// Restart, then read the same completed record with its retired endpoints.
fn survives(f: Fixture, key: &str, operation: &str) -> Restarted {
    let rows: u64 = f
        .store
        .connection()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM main.identities", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 0);
    let before = get(&f.store, key, operation);
    assert_eq!(before.state, OperationState::Completed);
    assert_eq!(before.effects.len(), 1);
    assert_eq!(before.effects[0].state, EffectState::Confirmed);
    let next = f.restart();
    assert_eq!(get(&next.store, key, operation), before);
    next
}
#[test]
fn a_completed_consultation_survives_a_restart() {
    let (f, _, _, origin, _, receipt) = consultation_audiences::established_fixture();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    let key = f.keys[0].clone();
    survives(f, &key, &origin.request().operation_id);
}
#[test]
fn a_completed_handoff_survives_a_restart() {
    for disposition in [OutgoingDisposition::Observe, OutgoingDisposition::Leave] {
        let (f, sources, origin) = handoff_custody::fixture(disposition);
        let receipt = handoff_roles::capture(&f, &sources, &origin, disposition);
        f.store.complete_native_handoff(&receipt).unwrap().unwrap();
        let key = f.keys[0].clone();
        let next = survives(f, &key, &origin.request().operation_id);
        for source in &sources {
            assert!(next.store.try_native_media_read(source, None).is_err());
        }
    }
}
#[test]
fn a_completed_return_survives_a_restart_with_the_consultation_it_ends() {
    let (f, command, key, parent, sources) = consultation_returns::fixture_full();
    let (lease, _) = consultation_returns::prepared(&f, command.clone(), &key, &sources);
    let plan = lease.plan().unwrap();
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    drop(read);
    let observed = consultation_returns::observation(&plan);
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    f.store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    // The return ends only after the private leg is physically gone.
    f.retire_offer(&sources[3]);
    f.store
        .complete_native_consultation_return(&receipt)
        .unwrap()
        .unwrap();
    let next = survives(f, &key, &command.operation_id);
    let floors: u64 = next
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM native_private_content_floors
             WHERE operation_record_id=?1 AND is_candidate=0",
            [&parent],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(floors, 0, "the confirmed return lifted the primary's floor");
}
/// The decision names its issuer, and its address names a principal. Both
/// must be the one person that was signed into this installation.
#[test]
fn a_completed_movement_at_another_principal_refuses_to_open() {
    for forged in [false, true] {
        let (f, _, _, origin, _, receipt) = consultation_audiences::established_fixture();
        f.store
            .record_native_consultation_decoded(&receipt)
            .unwrap();
        f.store
            .complete_native_consultation(&receipt)
            .unwrap()
            .unwrap();
        let record = origin.record_id().to_owned();
        let opened = f.restart_after(|path| {
            let c = rusqlite::Connection::open(path).unwrap();
            let (seq, root, issuer): (i64, i64, i64) = c
                .query_row(
                    "SELECT seq,seq-CASE json_extract(CAST(body AS TEXT),'$.preparing')
                                WHEN 1 THEN 2 ELSE 1 END,actor_k
                     FROM durable_journal_facts
                     WHERE subject_kind=?1 AND json_extract(CAST(body AS TEXT),'$.record')=?2
                       AND json_extract(CAST(body AS TEXT),'$.state')='completed'",
                    rusqlite::params![
                        connect_durable::session_journal::SUBJECT_TOPOLOGY_PROGRESS,
                        record
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            // Another member that the same movement was delivered to.
            let other: i64 = c
                .query_row(
                    "SELECT recipient_k FROM durable_journal_deliveries
                     WHERE seq=?1 AND recipient_k<>?2 LIMIT 1",
                    [root, issuer],
                    |r| r.get(0),
                )
                .unwrap();
            let actor = if forged { other } else { issuer };
            // Every other address agrees, so only the issuer can be refused.
            for (sql, seq) in [
                (
                    "UPDATE durable_journal_facts SET actor_k=?2 WHERE seq=?1",
                    seq,
                ),
                (
                    "UPDATE durable_journal_facts SET actor_k=?2 WHERE seq=?1",
                    root,
                ),
                (
                    "UPDATE durable_journal_deliveries SET recipient_k=?2 WHERE seq=?1",
                    seq,
                ),
            ] {
                assert_eq!(c.execute(sql, [seq, actor]).unwrap(), 1);
            }
        });
        assert_eq!(opened.is_err(), forged);
    }
}
