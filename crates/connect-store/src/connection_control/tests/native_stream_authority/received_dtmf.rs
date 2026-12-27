//! Controlled journal/authorization facts only; no physical SIP/native IO claim.
use super::*;
use crate::{NativeDtmfRecipient, ReceivedDtmfBatch, ReceivedDtmfPreparation};
use connect_durable::session_journal::SUBJECT_SIGNAL;
use connect_protocol::{
    native_dtmf::SubmissionDisposition as D,
    received_dtmf::{SourceKind, SourceObservation},
    transitions::{OperationAction, OperationState},
};
use std::sync::Arc;

#[derive(Debug, PartialEq)]
struct Fact {
    seq: i64,
    original: i64,
    attempt: Option<i64>,
    terminal: bool,
    body: serde_json::Value,
}

// The fixture has exactly one telephone observation. Validate the complete
// private chain, including zero recipient delivery rows and exact revisions.
fn facts(store: &Store, kinds: &[i64]) -> Vec<Fact> {
    let c = store.connection().unwrap();
    let mut q = c
        .prepare(
            "SELECT seq,original_seq,attempt_seq,terminal,body,kind,revision,
            (SELECT count(*) FROM durable_journal_deliveries d WHERE d.seq=f.seq)
         FROM durable_journal_facts f WHERE subject_kind=?1 ORDER BY seq",
        )
        .unwrap();
    let mut rows = q.query([SUBJECT_SIGNAL]).unwrap();
    let mut facts = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        assert_eq!(row.get::<_, i64>(5).unwrap(), kinds[facts.len()]);
        assert_eq!(row.get::<_, usize>(6).unwrap(), facts.len() + 1);
        assert_eq!(row.get::<_, i64>(7).unwrap(), 0);
        let raw: Vec<u8> = row.get(4).unwrap();
        let json = std::str::from_utf8(&raw[..raw.len() - 32]).unwrap();
        for private in [
            "digits",
            "actual-sip-observation",
            "original-registration",
            "actual-sip-call@fixture",
            "actual-sip-core",
        ] {
            assert!(!json.contains(private), "private signal metadata persisted");
        }
        facts.push(Fact {
            seq: row.get(0).unwrap(),
            original: row.get(1).unwrap(),
            attempt: row.get(2).unwrap(),
            terminal: row.get(3).unwrap(),
            body: serde_json::from_str(json).unwrap(),
        });
    }
    assert_eq!(facts.len(), kinds.len());
    for (fact, kind) in facts.iter().zip(kinds) {
        assert_eq!(
            fact.original,
            if *kind == 1 { fact.seq } else { facts[0].seq }
        );
        if *kind == 4 {
            assert_eq!(fact.attempt, Some(fact.seq));
        }
    }
    facts
}

fn check_open(fact: &Fact, b: &ReceivedDtmfBatch, n: &crate::NativeMediaOrigin) {
    let open = &fact.body["Open"];
    assert_eq!(open["record"], b.record_id());
    assert_eq!(open["operation"], b.operation_id());
    assert_eq!(open["expires"], b.expires_at());
    let observation = &open["observation"]["Telephone"];
    assert!(observation["observation_id"]
        .as_str()
        .unwrap()
        .starts_with("obs_"));
    assert_eq!(
        observation["received_at"],
        json!(b.observation().received_at)
    );
    assert_eq!(observation["duration_ms"], b.observation().duration_ms);
    let targets = open["targets"].as_object().unwrap();
    assert_eq!(targets.len(), 1);
    let recipient = &targets[n.offer_record_id()];
    assert_eq!(recipient["connection_id"], n.connection_id());
    assert_eq!(recipient["participant_id"], n.participant_id());
    assert_eq!(recipient["membership_epoch"], n.membership_epoch());
    assert_eq!(recipient["registration_tag"].as_str().unwrap().len(), 64);
    assert_eq!(fact.attempt, None);
    assert!(!fact.terminal);
}

pub(in crate::connection_control::tests) fn assert_unattempted(
    store: &Store,
    batch: &ReceivedDtmfBatch,
    target: &crate::NativeMediaOrigin,
) {
    let chain = facts(store, &[2]);
    check_open(&chain[0], batch, target);
}

fn observed() -> SourceObservation {
    SourceObservation {
        kind: SourceKind::SipInfo,
        observation_id: "actual-sip-observation".into(),
        received_at: chrono::Utc::now(),
        digits: "5".into(),
        duration_ms: 237,
        rtp: None,
    }
}
fn freeze(
    f: &Fixture,
    native: &Arc<crate::NativeMediaOrigin>,
    phone: &Arc<crate::InitialTelephoneMediaOrigin>,
    o: SourceObservation,
) -> ReceivedDtmfBatch {
    match f
        .store
        .prepare_received_dtmf(
            crate::SipSignalOrigin::Initial(phone.clone()),
            o,
            vec![NativeDtmfRecipient {
                origin: native.clone(),
                registration_id: "original-registration".into(),
            }],
        )
        .unwrap()
    {
        ReceivedDtmfPreparation::New(b) => b,
        _ => panic!("expected original source"),
    }
}
fn get(
    f: &Fixture,
    b: &ReceivedDtmfBatch,
) -> connect_protocol::Result<connect_protocol::transitions::OperationRecord> {
    f.store.execute_operation_action(
        &f.keys[1],
        OperationAction::Get {
            operation_id: b.operation_id().into(),
        },
    )
}
fn export(record: &connect_protocol::transitions::OperationRecord) {
    if let Some(path) = std::env::var_os("CONNECT_RECEIVED_DTMF_STORE_RESULTS") {
        use std::io::Write;
        let path = std::path::PathBuf::from(path);
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join(".local/gate-6");
        assert!(path.is_absolute() && path.starts_with(root));
        let mut bytes = serde_json::to_vec(record).unwrap();
        bytes.push(b'\n');
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
    }
}
#[test]
fn received_dtmf_freezes_real_sip_facts_and_original_expiry_without_a_native_source() {
    let (f, n, p) = sip_signal::fixture();
    let o = observed();
    let b = freeze(&f, &n, &p, o.clone());
    assert_eq!(b.targets().len(), 1);
    assert_eq!(b.observation(), &o);
    let before = get(&f, &b).unwrap();
    assert_eq!(before.state, OperationState::Preparing);
    assert!(before.result.is_none());
    assert!(before.expires_at.unwrap() <= o.received_at.timestamp() + 40);
    let mut later = o.clone();
    later.received_at += chrono::Duration::seconds(1);
    // Use an earlier timestamp rather than waiting: replay ignores only the
    // delivery time, never extends the first receive window.
    later.received_at -= chrono::Duration::seconds(2);
    let ReceivedDtmfPreparation::Replay(replay) = f
        .store
        .prepare_received_dtmf(crate::SipSignalOrigin::Initial(p), later, vec![])
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(before, replay);
    let chain = facts(&f.store, &[2]);
    check_open(&chain[0], &b, &n);
}
#[test]
fn received_dtmf_reserves_one_actual_frame_before_local_submission_and_cannot_rewrite_it() {
    let (f, n, p) = sip_signal::fixture();
    let b = freeze(&f, &n, &p, observed());
    let t = &b.targets()[0];
    assert!(f
        .store
        .try_record_received_dtmf_outcome(t, D::LocalSubmitted)
        .is_err());
    let read = f.store.try_received_dtmf_read(t).unwrap();
    f.store
        .try_start_received_dtmf_write(&read, "actual-signed-frame")
        .unwrap();
    f.store
        .try_start_received_dtmf_write(&read, "actual-signed-frame")
        .unwrap();
    assert!(f
        .store
        .try_start_received_dtmf_write(&read, "different-frame")
        .is_err());
    drop(read);
    f.store
        .try_record_received_dtmf_outcome(t, D::LocalSubmitted)
        .unwrap();
    f.store
        .try_record_received_dtmf_outcome(t, D::LocalSubmitted)
        .unwrap();
    assert!(f
        .store
        .try_record_received_dtmf_outcome(t, D::OutcomeUnknown)
        .is_err());
    let done = f.store.finish_received_dtmf(&b).unwrap();
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(f.store.finish_received_dtmf(&b).unwrap(), done);
    assert!(f.store.try_received_dtmf_read(t).is_err());
    let public = get(&f, &b).unwrap();
    export(&public);
    let result = public.result.unwrap();
    assert_eq!(result["signal_source"], "sip-info");
    let mut expected = serde_json::to_value(b.observation()).unwrap();
    assert_eq!(
        expected.as_object_mut().unwrap().remove("digits"),
        Some(json!("5"))
    );
    assert_ne!(expected["observation_id"], result["source_observation_id"]);
    assert!(result["source_observation_id"]
        .as_str()
        .unwrap()
        .starts_with("obs_"));
    expected["observation_id"] = result["source_observation_id"].clone();
    assert_eq!(result["source_observation"], expected);
    assert_eq!(result["recipients"][0]["frame_id"], "actual-signed-frame");
    for key in [
        "stream_revision",
        "signing_key_id",
        "signing_algorithm",
        "envelope_id",
    ] {
        assert!(result.get(key).is_none());
    }
}
#[test]
fn received_dtmf_current_source_and_recipient_named_permissions_are_independent_of_media() {
    for fault in ["source", "recipient"] {
        let (f, n, p) = sip_signal::fixture();
        let b = freeze(&f, &n, &p, observed());
        let actor = if fault == "source" { 1 } else { 0 };
        sip_signal::operations(&f, actor, &["stream.subscribe", "connection.offer"]);
        assert!(
            f.store.try_received_dtmf_read(&b.targets()[0]).is_err(),
            "{fault}"
        );
        // Captured no-start facts remain recordable after rights withdrawal.
        f.store
            .try_record_received_dtmf_outcome(&b.targets()[0], D::NotStarted)
            .unwrap();
        assert_eq!(
            f.store.finish_received_dtmf(&b).unwrap().state,
            OperationState::Failed
        );
    }
    let (f, n, p) = sip_signal::fixture();
    sip_signal::operations(&f, 0, &["dtmf.receive"]);
    sip_signal::operations(&f, 1, &["dtmf.send"]);
    let b = freeze(&f, &n, &p, observed());
    assert!(f.store.try_received_dtmf_read(&b.targets()[0]).is_ok());
    assert!(f.store.try_native_media_read(&n, None).is_err());
    assert!(f.store.try_initial_telephone_media_read(p).is_err());
}
#[test]
fn received_dtmf_conflicting_physical_id_or_expired_input_cannot_reserve_another_effect() {
    let (f, n, p) = sip_signal::fixture();
    let o = observed();
    let b = freeze(&f, &n, &p, o.clone());
    let mut changed = o.clone();
    changed.digits = "6".into();
    assert_eq!(
        f.store
            .prepare_received_dtmf(crate::SipSignalOrigin::Initial(p.clone()), changed, vec![])
            .unwrap_err()
            .code,
        "conflict"
    );
    for delta in [-41, 5] {
        let mut o = o.clone();
        o.observation_id = format!("time-{delta}");
        o.received_at += chrono::Duration::seconds(delta);
        assert!(f
            .store
            .prepare_received_dtmf(crate::SipSignalOrigin::Initial(p.clone()), o, vec![])
            .is_err());
    }
    let chain = facts(&f.store, &[2]);
    check_open(&chain[0], &b, &n);
}
#[test]
fn received_dtmf_empty_or_disqualified_audience_has_no_operation_or_recovery_work() {
    for disqualified in [false, true] {
        let (f, native, phone) = sip_signal::fixture();
        let origin = crate::SipSignalOrigin::Initial(phone);
        let candidates = || {
            if disqualified {
                vec![NativeDtmfRecipient {
                    origin: native.clone(),
                    registration_id: "withdrawn-receive".into(),
                }]
            } else {
                vec![]
            }
        };
        if disqualified {
            // Withdraw only the target's named receive permission. The
            // original SIP source and the target's media rights still exist.
            let mut ops = f.store.revalidate(&f.keys[0]).unwrap().scope.operations;
            assert!(ops.iter().any(|op| op == "dtmf.receive"));
            ops.retain(|op| op != "dtmf.receive");
            let names = ops.iter().map(String::as_str).collect::<Vec<_>>();
            sip_signal::operations(&f, 0, &names);
        }
        let input = observed();
        let before = f.store.connection().unwrap().total_changes();
        for _ in 0..2 {
            assert!(matches!(
                f.store
                    .prepare_received_dtmf(origin.clone(), input.clone(), candidates())
                    .unwrap(),
                ReceivedDtmfPreparation::NoAudience
            ));
        }
        // Includes trigger work and writes rolled back before returning.
        assert_eq!(f.store.connection().unwrap().total_changes(), before);
        facts(&f.store, &[]);
        let path = f.store.path.clone();
        drop(f.signal_writer);
        drop(f.store);
        let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let _writer = signal_writer(&successor);
        assert_eq!(successor.recover_received_dtmf(1).unwrap(), 0);
        // Reopening cannot revive an old physical source or elevate a
        // previously passive observation to a schedule.
        assert!(successor
            .prepare_received_dtmf(origin, input, candidates())
            .is_err());
        facts(&successor, &[]);
    }
}
#[test]
fn received_dtmf_empty_audience_does_not_bypass_source_authority() {
    let (f, _native, phone) = sip_signal::fixture();
    sip_signal::operations(&f, 1, &["dtmf.receive"]);
    let before = f.store.connection().unwrap().total_changes();
    assert_eq!(
        f.store
            .prepare_received_dtmf(crate::SipSignalOrigin::Initial(phone), observed(), vec![])
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(f.store.connection().unwrap().total_changes(), before);
    facts(&f.store, &[]);
}
#[test]
fn received_dtmf_cancel_waits_for_owned_read_and_prevents_new_physical_attempts() {
    let (f, n, p) = sip_signal::fixture();
    let b = freeze(&f, &n, &p, observed());
    let read = f.store.try_received_dtmf_read(&b.targets()[0]).unwrap();
    let writes = [crate::AuthorityScope::identity(
        &f.store.revalidate(&f.keys[1]).unwrap().identity_id,
        crate::AuthorityMode::Write,
    )
    .unwrap()];
    assert!(f.store.try_acquire_authority(&writes).is_err());
    drop(read);
    f.store
        .execute_operation_action(
            &f.keys[1],
            OperationAction::Cancel {
                operation_id: "cancel-received".into(),
                target_operation_id: b.operation_id().into(),
                reason: None,
            },
        )
        .unwrap();
    assert!(f.store.try_received_dtmf_read(&b.targets()[0]).is_err());
    f.store
        .try_record_received_dtmf_outcome(&b.targets()[0], D::NotStarted)
        .unwrap();
    let cancelled = f.store.finish_received_dtmf(&b).unwrap();
    export(&cancelled);
    assert_eq!(cancelled.state, OperationState::Cancelled);
}
#[test]
fn received_dtmf_successor_records_reserved_uncertainty_without_replaying_input() {
    for attempted in [false, true] {
        let (f, n, p) = sip_signal::fixture();
        let b = freeze(&f, &n, &p, observed());
        if attempted {
            let r = f.store.try_received_dtmf_read(&b.targets()[0]).unwrap();
            f.store
                .try_start_received_dtmf_write(&r, "original-frame")
                .unwrap();
        }
        let path = f.store.path.clone();
        let key = f.keys[1].clone();
        drop(f.signal_writer);
        drop(f.store);
        let successor = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let _writer = signal_writer(&successor);
        let _owner = signal_fixture::restore(&successor, &f.signal_history);
        assert_eq!(successor.recover_received_dtmf(1).unwrap(), 1);
        assert_eq!(successor.recover_received_dtmf(1).unwrap(), 0);
        assert!(successor.try_received_dtmf_read(&b.targets()[0]).is_err());
        let r = successor
            .execute_operation_action(
                &key,
                OperationAction::Get {
                    operation_id: b.operation_id().into(),
                },
            )
            .unwrap();
        assert_eq!(r.record_id, b.record_id());
        let chain = facts(&successor, if attempted { &[2, 4] } else { &[2] });
        check_open(&chain[0], &b, &n);
        assert_eq!(
            r.problem.as_ref().unwrap()["signal"]["recipients"][0]["frame_id"],
            json!(attempted.then_some("original-frame"))
        );
        export(&r);
        assert_eq!(
            r.state,
            if attempted {
                OperationState::Unknown
            } else {
                OperationState::Interrupted
            }
        );
        assert_eq!(
            r.problem.unwrap()["signal"]["recipients"][0]["disposition"],
            if attempted {
                "outcome_unknown"
            } else {
                "not_started"
            }
        );
    }
}
#[test]
fn received_dtmf_recovery_waits_for_physical_read_release_before_settling_expiry() {
    let (f, n, p) = sip_signal::fixture();
    let mut observation = observed();
    observation.received_at -= chrono::Duration::seconds(38);
    let b = freeze(&f, &n, &p, observation);
    let r = f.store.try_received_dtmf_read(&b.targets()[0]).unwrap();
    f.store
        .try_start_received_dtmf_write(&r, "original-frame")
        .unwrap();
    let other = f.store.try_received_dtmf_read(&b.targets()[0]).unwrap();
    let before = facts(&f.store, &[2, 4]);
    check_open(&before[0], &b, &n);
    // Drive both sides of the exclusive deadline. A relative OS sleep
    // need not land on the same wall-clock second as this reservation.
    let clock = crate::test_clock::Clock::at(b.expires_at() - 1);
    assert!(r.current() && other.current());
    clock.set(b.expires_at());
    assert!(!r.current());
    assert!(!other.current());
    assert!(f.store.try_received_dtmf_read(&b.targets()[0]).is_err());
    assert!(f
        .store
        .try_start_received_dtmf_write(&r, "original-frame")
        .is_err());

    // Restart recovery cannot steal an in-flight frame. Only the actual
    // worker can report its uncertain submission after the final release.
    assert_eq!(f.store.recover_received_dtmf(1).unwrap(), 0);
    let mut wake = crate::NativeRecoveryWait::default();
    assert_eq!(
        f.store
            .try_record_received_dtmf_outcome_waiting(&b.targets()[0], D::OutcomeUnknown, &mut wake)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert!(wake.blocked());
    assert_eq!(facts(&f.store, &[2, 4]), before);
    assert_eq!(get(&f, &b).unwrap().state, OperationState::Preparing);
    {
        use std::{
            future::Future,
            task::{Context, Waker},
        };
        let mut wait = std::pin::pin!(wake.released());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        drop(other);
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        drop(r);
        assert!(wait.as_mut().poll(&mut cx).is_ready());
    }
    f.store
        .try_record_received_dtmf_outcome_waiting(&b.targets()[0], D::OutcomeUnknown, &mut wake)
        .unwrap();
    assert_eq!(get(&f, &b).unwrap().state, OperationState::Unknown);
    let after = facts(&f.store, &[2, 4, 6]);
    assert_eq!(after[..2], before);
    assert_eq!(after[2].attempt, Some(after[1].seq));
    assert!(!after[2].terminal);
    assert_eq!(after[2].body["Outcome"]["disposition"], "outcome_unknown");
}
#[test]
fn received_dtmf_metadata_owner_and_sql_seals_refuse_forged_provenance() {
    let (f, n, p) = sip_signal::fixture();
    let b = freeze(&f, &n, &p, observed());
    assert!(f
        .store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: b.operation_id().into()
            }
        )
        .is_err());
    let read = f.store.try_received_dtmf_read(&b.targets()[0]).unwrap();
    f.store
        .try_start_received_dtmf_write(&read, "sealed-frame")
        .unwrap();
    drop(read);
    f.store
        .try_record_received_dtmf_outcome(&b.targets()[0], D::LocalSubmitted)
        .unwrap();

    // Corrupt an offline copy only. The seal authenticates the source and
    // registration, and the linked attempts cannot lose a predecessor.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("forgery.sqlite3");
    f.store.backup(&path).unwrap();
    let c = rusqlite::Connection::open(&path).unwrap();
    let ids = f.signal_writer.as_ref().unwrap().ids();
    let recover = || crate::session_signal::Index::recover(&c, ids, 1);
    assert!(recover().is_ok());
    for fault in ["source", "registration", "erase-source", "erase-attempt"] {
        c.execute_batch("SAVEPOINT adversary").unwrap();
        match fault {
            "source" => alter_open(&c, |open| {
                open["observation"]["Telephone"]["duration_ms"] = json!(238);
            }),
            "registration" => alter_open(&c, |open| {
                open["targets"][n.offer_record_id()]["registration_tag"] = json!("a".repeat(64));
            }),
            _ => {
                let kind = if fault == "erase-source" { 2 } else { 4 };
                assert_eq!(
                    c.execute(
                        "DELETE FROM durable_journal_facts WHERE subject_kind=?1 AND kind=?2",
                        params![SUBJECT_SIGNAL, kind],
                    )
                    .unwrap(),
                    1
                );
            }
        }
        assert!(recover().is_err(), "accepted {fault}");
        c.execute_batch("ROLLBACK TO adversary; RELEASE adversary")
            .unwrap();
        assert!(recover().is_ok());
    }
}

pub(super) fn alter_open(c: &rusqlite::Connection, change: impl FnOnce(&mut serde_json::Value)) {
    let body: Vec<u8> = c
        .query_row(
            "SELECT body FROM durable_journal_facts WHERE subject_kind=?1 AND kind=2",
            [SUBJECT_SIGNAL],
            |row| row.get(0),
        )
        .unwrap();
    let (payload, seal) = body.split_at(body.len() - 32);
    let mut value: serde_json::Value = serde_json::from_slice(payload).unwrap();
    change(&mut value["Open"]);
    let mut changed = serde_json::to_vec(&value).unwrap();
    changed.extend_from_slice(seal);
    assert_ne!(body, changed);
    assert_eq!(
        c.execute(
            "UPDATE durable_journal_facts SET body=?2 WHERE subject_kind=?1 AND kind=2",
            params![SUBJECT_SIGNAL, changed],
        )
        .unwrap(),
        1
    );
}

#[test]
fn received_dtmf_snapshot_digest_covers_original_source_observation() {
    let (f, n, p) = sip_signal::fixture();
    let _batch = freeze(&f, &n, &p, observed());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("received-source.sqlite3");
    let original = f.store.backup(&path).unwrap();
    assert_eq!(crate::Store::inspect_snapshot(&path).unwrap(), original);
    let c = rusqlite::Connection::open(&path).unwrap();
    // Adversarial offline copy only: live source custody remains immutable.
    // Logical row digests must detect changed contents even in such a copy.
    alter_open(&c, |open| {
        open["observation"]["Telephone"]["duration_ms"] = json!(238);
    });
    assert!(
        crate::session_signal::Index::recover(&c, f.signal_writer.as_ref().unwrap().ids(), 1,)
            .is_err()
    );
    drop(c);
    let changed = crate::Store::inspect_snapshot(&path).unwrap();
    assert_eq!(changed.schema, original.schema);
    assert_eq!(changed.installation_id, original.installation_id);
    assert_ne!(changed.digest, original.digest);
}

#[test]
fn received_dtmf_snapshot_digest_covers_recipient_write_reservation() {
    let (f, n, p) = sip_signal::fixture();
    let batch = freeze(&f, &n, &p, observed());
    let dir = tempfile::tempdir().unwrap();
    let before = f.store.backup(&dir.path().join("before.sqlite3")).unwrap();
    let operation = get(&f, &batch).unwrap();
    let read = f.store.try_received_dtmf_read(&batch.targets()[0]).unwrap();
    f.store
        .try_start_received_dtmf_write(&read, "reserved-original-frame")
        .unwrap();
    drop(read);
    let after = f.store.backup(&dir.path().join("after.sqlite3")).unwrap();
    let mut reserved = get(&f, &batch).unwrap();
    assert_eq!(reserved.revision, operation.revision + 1);
    assert!(reserved.updated_at >= operation.updated_at);
    // Only the durable attempt's revision and timestamp are public.
    reserved.revision = operation.revision;
    reserved.updated_at = operation.updated_at;
    assert_eq!(reserved, operation);
    let chain = facts(&f.store, &[2, 4]);
    assert_eq!(chain[1].body["Start"]["frame"], "reserved-original-frame");
    assert_eq!(before.schema, after.schema);
    assert_eq!(before.installation_id, after.installation_id);
    assert_ne!(before.digest, after.digest);
}

#[test]
fn received_dtmf_original_writer_drains_before_once_only_reservation() {
    let (f, n, p) = sip_signal::fixture();
    let observation = observed();
    let source = crate::SipSignalOrigin::Initial(p.clone());
    let held = f
        .store
        .try_sip_signal_read(&source, crate::TelephoneSignalDirection::FromTelephone)
        .unwrap();
    let recipients = || {
        vec![NativeDtmfRecipient {
            origin: n.clone(),
            registration_id: "original-registration".into(),
        }]
    };
    // A real original reader prevents the mutation, not just the SQL DML.
    let error = f
        .store
        .prepare_received_dtmf(source.clone(), observation.clone(), recipients())
        .unwrap_err();
    assert_eq!(error.code, "authority-busy");
    facts(&f.store, &[]);
    assert!(held.current());
    drop(held);
    let batch = freeze(&f, &n, &p, observation.clone());
    assert!(batch.expires_at() <= observation.received_at.timestamp() + 40);
    // A queued metadata batch retains no reservation Writer or IO Read.
    drop(
        f.store
            .try_sip_signal_read(&source, crate::TelephoneSignalDirection::FromTelephone)
            .unwrap(),
    );
    drop(f.store.try_received_dtmf_read(&batch.targets()[0]).unwrap());
    let ReceivedDtmfPreparation::Replay(replay) = f
        .store
        .prepare_received_dtmf(source, observation, recipients())
        .unwrap()
    else {
        panic!("same original input must replay its one reservation")
    };
    assert_eq!(replay.record_id, batch.record_id());
    assert_eq!(replay.expires_at, Some(batch.expires_at()));
    assert_eq!(replay.state, OperationState::Preparing);
    let chain = facts(&f.store, &[2]);
    check_open(&chain[0], &batch, &n);
    assert_eq!(replay.effects.len(), 1);
    assert_eq!(replay.effects[0].provider, "received-dtmf");
    assert_eq!(replay.effects[0].attempt, 1);
    assert_eq!(replay.effects[0].submission_generation, 1);
}

#[test]
fn received_dtmf_historical_outcome_drains_actual_frame_read_and_survives_cancel_without_replay() {
    let (f, n, p) = sip_signal::fixture();
    let batch = freeze(&f, &n, &p, observed());
    let target = &batch.targets()[0];
    let read = f.store.try_received_dtmf_read(target).unwrap();
    // Controlled Store fixture records the original physical write marker;
    // no claim is made that this unit test performs SIP or native network IO.
    f.store
        .try_start_received_dtmf_write(&read, "actual-original-frame")
        .unwrap();
    f.store
        .try_start_received_dtmf_write(&read, "actual-original-frame")
        .unwrap();
    assert_eq!(
        f.store
            .try_start_received_dtmf_write(&read, "replacement-frame")
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        f.store
            .try_record_received_dtmf_outcome(target, D::LocalSubmitted)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert!(read.current());
    let before = facts(&f.store, &[2, 4]);
    check_open(&before[0], &batch, &n);
    assert_eq!(before[1].body["Start"]["frame"], "actual-original-frame");
    assert_eq!(before[1].body["Start"]["target"], n.offer_record_id());
    assert!(!before[1].terminal);
    drop(read);
    f.store
        .execute_operation_action(
            &f.keys[1],
            OperationAction::Cancel {
                operation_id: "cancel-original-received-after-write".into(),
                target_operation_id: batch.operation_id().into(),
                reason: None,
            },
        )
        .unwrap();
    assert!(f.store.try_received_dtmf_read(target).is_err());
    // The captured original local outcome remains recordable after cancel,
    // while no subsequent original or replacement physical write can admit.
    f.store
        .try_record_received_dtmf_outcome(target, D::LocalSubmitted)
        .unwrap();
    f.store
        .try_record_received_dtmf_outcome(target, D::LocalSubmitted)
        .unwrap();
    let result = f.store.finish_received_dtmf(&batch).unwrap();
    assert_eq!(result.state, OperationState::Completed);
    assert_eq!(f.store.finish_received_dtmf(&batch).unwrap(), result);
    assert!(f.store.try_received_dtmf_read(target).is_err());
    assert_eq!(
        result.result.as_ref().unwrap()["recipients"][0]["frame_id"],
        "actual-original-frame"
    );
    let after = facts(&f.store, &[2, 4, 1, 5]);
    assert_eq!(after[..2], before);
    assert_eq!(after[2].body["Cancel"]["original"], after[0].seq);
    assert!(after[2].terminal);
    assert_eq!(after[3].attempt, Some(after[1].seq));
    assert!(after[3].terminal);
    assert_eq!(after[3].body["Outcome"]["target"], n.offer_record_id());
    assert_eq!(after[3].body["Outcome"]["disposition"], "local_submitted");
    assert_eq!(result.effects.len(), 1);
    assert_eq!(result.effects[0].provider, "received-dtmf");
    assert_eq!(result.effects[0].attempt, 1);
    assert_eq!(result.effects[0].submission_generation, 1);
}

#[test]
fn received_dtmf_rollback_preserves_each_captured_disposition_without_more_io() {
    for disposition in [D::NotStarted, D::LocalSubmitted, D::OutcomeUnknown] {
        let (f, n, p) = sip_signal::fixture();
        let b = freeze(&f, &n, &p, observed());
        let target = &b.targets()[0];
        let issued = disposition != D::NotStarted;
        if issued {
            let read = f.store.try_received_dtmf_read(target).unwrap();
            f.store
                .try_start_received_dtmf_write(&read, "original-frame")
                .unwrap();
        }
        let kinds: &[i64] = if issued { &[2, 4] } else { &[2] };
        let before = facts(&f.store, kinds);
        let db = rusqlite::Connection::open(f.store.path()).unwrap();
        db.execute_batch(&format!(
            "CREATE TRIGGER fail_received BEFORE INSERT ON durable_journal_facts
                WHEN NEW.subject_kind={SUBJECT_SIGNAL}
                BEGIN SELECT RAISE(ABORT,'controlled rollback'); END;"
        ))
        .unwrap();
        assert!(f
            .store
            .try_record_received_dtmf_outcome(target, disposition)
            .is_err());
        assert_eq!(facts(&f.store, kinds), before);
        assert_eq!(get(&f, &b).unwrap().state, OperationState::Preparing);
        assert!(f.store.try_received_dtmf_read(target).is_err());
        db.execute_batch("DROP TRIGGER fail_received").unwrap();
        let different = if issued {
            D::NotStarted
        } else {
            D::LocalSubmitted
        };
        assert!(f
            .store
            .try_record_received_dtmf_outcome(target, different)
            .is_err());
        assert_eq!(f.store.signal_writer_restored().unwrap(), 1);
        assert_eq!(f.store.signal_writer_restored().unwrap(), 0);
        let (kind, state) = match disposition {
            D::LocalSubmitted => (5, OperationState::Completed),
            D::OutcomeUnknown => (6, OperationState::Unknown),
            D::NotStarted => (3, OperationState::Failed),
        };
        let mut expected = kinds.to_vec();
        expected.push(kind);
        let after = facts(&f.store, &expected);
        assert_eq!(after[..before.len()], before);
        let result = after.last().unwrap();
        assert_eq!(result.body["Outcome"]["disposition"], json!(disposition));
        assert_eq!(result.terminal, disposition != D::OutcomeUnknown);
        assert_eq!(result.attempt, issued.then(|| before[1].seq));
        assert_eq!(get(&f, &b).unwrap().state, state);
        assert!(f.store.try_received_dtmf_read(target).is_err());
    }
}

#[test]
fn received_dtmf_reader_blocks_only_its_own_receipt() {
    let (f, n, p) = sip_signal::fixture();
    let first = freeze(&f, &n, &p, observed());
    let mut later = observed();
    later.observation_id = "another-sip-observation".into();
    let second = freeze(&f, &n, &p, later);
    let read = f.store.try_received_dtmf_read(&first.targets()[0]).unwrap();
    let mut wake = crate::NativeRecoveryWait::default();
    assert_eq!(
        f.store
            .try_record_received_dtmf_outcome_waiting(&first.targets()[0], D::NotStarted, &mut wake)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    f.store
        .try_record_received_dtmf_outcome(&second.targets()[0], D::NotStarted)
        .unwrap();
    assert_eq!(get(&f, &second).unwrap().state, OperationState::Failed);
    assert_eq!(get(&f, &first).unwrap().state, OperationState::Preparing);
    assert!(read.current());
    drop(read);
    // Release occurred before the first wait. The armed listener retained it.
    use std::{
        future::Future,
        task::{Context, Waker},
    };
    let mut cx = Context::from_waker(Waker::noop());
    assert!(std::pin::pin!(wake.released())
        .as_mut()
        .poll(&mut cx)
        .is_ready());
    f.store
        .try_record_received_dtmf_outcome(&first.targets()[0], D::NotStarted)
        .unwrap();
    assert_eq!(get(&f, &first).unwrap().state, OperationState::Failed);
}

#[test]
fn one_refused_receipt_cannot_block_a_sibling_after_writer_recovery() {
    let (f, n, p) = sip_signal::fixture();
    let first = freeze(&f, &n, &p, observed());
    let mut later = observed();
    later.observation_id = "other-physical-observation".into();
    let second = freeze(&f, &n, &p, later);
    let sql = rusqlite::Connection::open(f.store.path()).unwrap();
    // Both operations have the same owner. Refuse the smaller ID first
    // so returning on that error would always starve its sibling.
    let (lo, hi): (i64, i64) = sql
        .query_row(
            "SELECT min(seq), max(seq) FROM durable_journal_facts WHERE subject_kind=?1",
            [SUBJECT_SIGNAL],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let (first, second, first_seq) = if first.operation_id() < second.operation_id() {
        (first, second, lo)
    } else {
        (second, first, hi)
    };
    sql.execute_batch(&format!(
        "CREATE TRIGGER reject_both BEFORE INSERT ON durable_journal_facts
         WHEN NEW.subject_kind={SUBJECT_SIGNAL} BEGIN SELECT RAISE(ABORT,'test rollback'); END;"
    ))
    .unwrap();
    for batch in [&first, &second] {
        assert!(f
            .store
            .try_record_received_dtmf_outcome(&batch.targets()[0], D::NotStarted)
            .is_err());
    }
    sql.execute_batch(&format!(
        "DROP TRIGGER reject_both;
         CREATE TRIGGER reject_first BEFORE INSERT ON durable_journal_facts
         WHEN NEW.subject_kind={SUBJECT_SIGNAL} AND NEW.original_seq={first_seq}
         BEGIN SELECT RAISE(ABORT,'first receipt still blocked'); END;"
    ))
    .unwrap();
    assert!(f.store.signal_writer_restored().is_err());
    assert_eq!(get(&f, &first).unwrap().state, OperationState::Preparing);
    assert_eq!(get(&f, &second).unwrap().state, OperationState::Failed);
    sql.execute_batch("DROP TRIGGER reject_first").unwrap();
    assert_eq!(f.store.signal_writer_restored().unwrap(), 1);
    assert_eq!(f.store.signal_writer_restored().unwrap(), 0);
    assert_eq!(get(&f, &first).unwrap().state, OperationState::Failed);
    let count: i64 = sql
        .query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?1",
            [SUBJECT_SIGNAL],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        count, 4,
        "one original and one refusal per target, no physical attempts"
    );
}

#[test]
fn selected_native_media_survives_only_named_signal_changes_and_never_grants_a_signal() {
    let (f, _, leases) = signal_fixture::native_pair();
    for (index, name) in [(0, "dtmf.send"), (1, "dtmf.receive")] {
        let origin = leases[index].origin();
        let original = f.store.revalidate(&f.keys[index]).unwrap().scope.operations;
        let names: Vec<_> = original.iter().map(String::as_str).collect();
        assert!(names.contains(&name));
        let reduced: Vec<_> = names.iter().copied().filter(|op| *op != name).collect();
        let signal = || {
            let c = f.store.connection().unwrap();
            f.store
                .native_signal_actor(&c, origin)
                .unwrap()
                .permits(name)
        };
        assert!(signal());
        sip_signal::operations(&f, index, &reduced);
        assert!(!signal());
        assert_eq!(origin.session_offer_live(), Some(true));
        {
            let c = f.store.connection().unwrap();
            let actor = f.store.native_media_route_actor(&c, origin).unwrap();
            assert!(!actor.permits(name));
            assert!(actor.permits("connection.offer"));
        }
        sip_signal::operations(&f, index, &names);
        assert!(signal());
        assert_eq!(origin.session_offer_live(), Some(true));
        let denied: Vec<_> = reduced
            .into_iter()
            .filter(|op| *op != "connection.offer")
            .collect();
        sip_signal::operations(&f, index, &denied);
        assert_eq!(origin.session_offer_custody(), Some(true));
        assert_eq!(origin.session_offer_live(), Some(false));
        assert!(f.store.try_native_media_read(origin, None).is_err());
        sip_signal::operations(&f, index, &names);
        assert_eq!(origin.session_offer_live(), Some(false));
    }
}

#[test]
fn ready_signal_listener_rechecks_direction_without_reviving_media_or_surviving_revocation() {
    use std::future::Future;
    use std::task::{Context, Waker};
    let (f, _, leases) = signal_fixture::native_pair();
    let native = leases[1].origin();
    let (_, changed) = native.session_offer_lifetime().unwrap();
    let mut changed = std::pin::pin!(changed);
    let mut cx = Context::from_waker(Waker::noop());
    let operations = |ops: &[&str]| sip_signal::operations(&f, 1, ops);
    let read = |receive: bool| {
        assert_eq!(native.session_offer_custody(), Some(true));
        assert_eq!(native.session_offer_live(), Some(false));
        assert!(f.store.try_native_media_read(native, None).is_err());
        let c = f.store.connection().unwrap();
        let (_, scopes, until) = f.store.native_signal_facts_at(&c, native).unwrap();
        let interval = f.store.try_acquire_authority(&scopes).unwrap();
        let held = f
            .store
            .native_signal_read_in(&c, native, interval, until)
            .unwrap();
        let actor = f.store.native_signal_actor(&c, native).unwrap();
        assert_eq!(actor.permits("dtmf.receive"), receive);
        assert!(!actor.permits("dtmf.send"));
        assert!(held.current());
        assert!(f.store.native_dtmf_origin_snapshot(&c, native).is_ok());
        assert!(f.store.native_media_route_actor(&c, native).is_err());
    };
    operations(&["conversation.get", "conversation.subscribe", "dtmf.receive"]);
    read(true);
    operations(&["conversation.get", "conversation.subscribe"]);
    read(false);
    // The original listener had receive only. A wider current grant can
    // restore that direction but cannot add send to this same attachment.
    operations(&[
        "conversation.get",
        "conversation.subscribe",
        "dtmf.receive",
        "dtmf.send",
    ]);
    read(true);
    assert!(changed.as_mut().poll(&mut cx).is_pending());
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.keys[1])
        .unwrap();
    assert!(f.store.revalidate(&f.keys[1]).is_err());
    assert!(changed.as_mut().poll(&mut cx).is_ready());
    assert_eq!(native.session_offer_custody(), Some(false));
    let c = f.store.connection().unwrap();
    assert!(f.store.native_signal_facts_at(&c, native).is_err());
    assert!(f.store.native_signal_actor(&c, native).is_err());
}
