//! Actual opaque Data Gate construction and persistent SQL refusal controls.
use super::*;
use crate::authority_writer_boundary::phase_ledger::FUNCTION;
use crate::AuthorityScope;
use rusqlite::{Connection, TransactionBehavior};
fn active(c: &Connection) -> i64 {
    c.query_row(
        &format!("SELECT {FUNCTION}('data-control-active','',NULL,'data-control',NULL,NULL,NULL)"),
        [],
        |r| r.get(0),
    )
    .unwrap()
}
/// The original command's record, as its signed admission named it.
fn record_of(store: &Store) -> String {
    let c = store.connection().unwrap();
    c.query_row(
        "SELECT record_id FROM current_native_operations WHERE operation_id='captured-media-boundary'",
        [],
        |r| r.get(0),
    )
    .unwrap()
}
/// Tables whose exact rows differ, with the rows only the later one holds.
pub(in super::super) fn changed(
    before: &Database,
    after: &Database,
) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
    assert_eq!(before.len(), after.len());
    before
        .iter()
        .zip(after)
        .filter(|(old, new)| old != new)
        .map(|((name, old), (same, new))| {
            assert_eq!(name, same);
            assert!(old.iter().all(|row| new.contains(row)), "{name} lost a row");
            let added = new.iter().filter(|row| !old.contains(row));
            (name.clone(), added.cloned().collect())
        })
        .collect()
}

/// The Session owner records this command in its journal, so its commit holds
/// the authority that the SQL row permit once held. The permit itself can no
/// longer be opened for such a command.
#[test]
fn data_gate_permit_requires_same_store_unit_complete_proof_and_drops_on_rollback() {
    let (f, _, receipt, original) = prepared(Kind::DataGate);
    drop(original);
    let boundary = &f.store.authority_writer_boundary;
    let before = database(&f.store);
    let record = record_of(&f.store);
    let write = [AuthorityScope::record(&record, crate::AuthorityMode::Write).unwrap()];
    let read = [AuthorityScope::record(&record, crate::AuthorityMode::Read).unwrap()];
    {
        let proof = f.store.try_acquire_authority(&write).unwrap();
        let mut c = f.store.connection().unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        assert!(boundary
            .native_data_control_ledger(&f.store, &tx, &proof, &receipt)
            .is_err());
        assert_eq!(active(&tx), 0, "a journaled command opened a row permit");
        tx.rollback().unwrap();
    }
    let refused = |why: &str| {
        let error = f.store.complete_native_stream(&receipt).unwrap_err();
        assert_eq!(database(&f.store), before, "{why}");
        error.code
    };
    // Another installation cannot record this receipt, and keeps no trace.
    let (other, _, _, foreign_original) = prepared(Kind::DataGate);
    drop(foreign_original);
    let foreign = database(&other.store);
    assert!(other.store.complete_native_stream(&receipt).is_err());
    assert_eq!(database(&other.store), foreign);
    // The commit needs the record's Writer. One Reader is enough to stop it.
    let reader = f.store.try_acquire_authority(&read).unwrap();
    assert_eq!(refused("a Reader of the record"), "authority-busy");
    drop(reader);
    // A foreign SQL unit holds the only write transaction.
    {
        let mut raw = Connection::open(f.store.path()).unwrap();
        let tx = raw
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        refused("a foreign SQL unit");
        tx.rollback().unwrap();
    }
    // The fact itself fails to append. Everything rolls back, the command is
    // still open under its original attempt, and its Writer is free again.
    f.fail_native_facts();
    refused("a failed append");
    f.restore_native_facts();
    drop(f.store.try_acquire_authority(&write).unwrap());
    let state: (String, String) = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT o.state,e.state FROM current_native_operations o
             JOIN current_native_effects e ON e.operation_record_id=o.record_id
             WHERE o.record_id=?1",
            [&record],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, ("preparing".into(), "submitting".into()));
    let complete = f.store.complete_native_stream(&receipt).unwrap();
    assert_eq!(complete.state, OperationState::Completed);
    let after = database(&f.store);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), complete);
    assert_eq!(database(&f.store), after, "a replay wrote again");
}

#[test]
fn data_gate_exact_rows_deny_authority_edits_wrong_types_deletes_and_replace_victims() {
    // The old rows are gone, so no statement on them can change this command
    // or what its connection may do.
    let (f, _, receipt, original) = prepared(Kind::DataGate);
    drop(original);
    let record = record_of(&f.store);
    let before = database(&f.store);
    for attack in [
        "UPDATE connections SET identity_id=identity_id||'-foreign' WHERE id='connection-native'",
        "UPDATE connections SET readiness_json=json_set(readiness_json,'$.codec_bindings',json('[]')) WHERE id='connection-native'",
        "UPDATE operations SET cancel_requested=1 WHERE record_id=?1",
        "UPDATE operation_effects SET state='failed' WHERE operation_record_id=?1 AND provider='native-stream'",
        "UPDATE native_stream_operations SET closed=CAST('1' AS BLOB) WHERE operation_record_id=?1",
        "DELETE FROM native_stream_snapshots WHERE connection_id='connection-native'",
        "INSERT OR REPLACE INTO native_stream_snapshots SELECT connection_id,generation,stream_revision,available,projection_json FROM native_stream_snapshots WHERE connection_id='connection-native'",
    ] {
        let c = f.change_fixture();
        let result = if attack.contains("?1") {
            c.execute(attack, [&record])
        } else {
            c.execute(attack, [])
        };
        assert!(!matches!(result, Ok(1..)), "{attack}");
    }
    assert_eq!(database(&f.store), before);
    let audio = audio_metadata(&f.store);
    let complete = f.store.complete_native_stream(&receipt).unwrap();
    assert_eq!(complete.state, OperationState::Completed);
    assert_eq!(
        audio_metadata(&f.store),
        audio,
        "a Data gate changed its connection or its audio"
    );
    // One sealed fact about this command, addressed to its people. Nothing
    // else in the whole file changed.
    let rows = changed(&before, &database(&f.store));
    let facts: Vec<_> = rows
        .iter()
        .filter(|(name, _)| name == "durable_journal_facts")
        .collect();
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].1.len(), 1, "exactly one fact");
    assert!(
        rows.iter()
            .all(|(name, _)| name.starts_with("durable_journal_")),
        "{:?}",
        rows.iter().map(|(name, _)| name).collect::<Vec<_>>()
    );
    let (kind, body): (i64, Vec<u8>) = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT subject_kind,CAST(body AS BLOB) FROM durable_journal_facts ORDER BY seq DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        kind,
        connect_durable::session_journal::SUBJECT_NATIVE_COMMAND
    );
    assert!(String::from_utf8(body).unwrap().contains(&record));

    // An observation of anything but the gated Data stream cannot be
    // recorded, whether it is refused when captured or at the commit.
    for forged in ["unlisted", "generation", "connection", "medium", "skipped"] {
        let (f, _, lease, original) = super::public_controls::pending();
        drop(original);
        let before = database(&f.store);
        let mut streams = super::public_controls::gate(true);
        let binding = &mut streams[0].binding;
        match forged {
            "unlisted" => binding.stream_id = "unlisted".into(),
            "generation" => binding.stream_generation = 2,
            "connection" => binding.connection_generation = 2,
            "medium" => binding.medium = "audio".into(),
            _ => {}
        }
        let revision = if forged == "skipped" { 3 } else { 2 };
        let captured = lease.gates_committed(revision, streams);
        // Capture knows the command and connection, not the stored stream.
        assert_eq!(
            captured.is_ok(),
            matches!(forged, "generation" | "medium"),
            "{forged}"
        );
        if let Ok(receipt) = captured {
            assert!(
                f.store.complete_native_stream(&receipt).is_err(),
                "{forged}"
            );
        }
        assert_eq!(database(&f.store), before, "{forged}");
    }
}

#[test]
fn data_gate_same_receipt_completion_between_preview_and_admission_stays_read_only() {
    use std::{
        cell::RefCell,
        rc::Rc,
        sync::atomic::{AtomicUsize, Ordering},
    };
    let (f, origin, receipt, original) = prepared(Kind::DataGate);
    let store = Arc::new(f.store);
    let receipt = Arc::new(receipt);
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = calls.clone();
    let other_store = store.clone();
    let same = receipt.clone();
    let external = Rc::new(RefCell::new(None::<Connection>));
    let external_for_hook = external.clone();
    let until = Instant::now() + Duration::from_secs(2);
    let hook = Store::data_control_before_admission_for_test(move || {
        entered.fetch_add(1, Ordering::SeqCst);
        assert_eq!(
            other_store.complete_native_stream(&same).unwrap().state,
            OperationState::Completed
        );
        let raw = Connection::open(other_store.path()).unwrap();
        raw.execute_batch("BEGIN IMMEDIATE").unwrap();
        *external_for_hook.borrow_mut() = Some(raw);
    });
    // Direct genuine IO avoids a companion watcher racing the targeted preview
    // boundary. Snapshot/queued-epoch survival is covered by OLD63 and the
    // separate public replay control; this control proves READ-ONLY SQL mode.
    let work = catch_unwind(AssertUnwindSafe(|| {
        let io = store.try_native_media_read(&origin, None).unwrap();
        let av_before = audio_metadata(&store);
        let first = store.complete_native_stream(&receipt);
        let io_current = io.current();
        let av_unchanged = audio_metadata(&store) == av_before;
        let within = Instant::now() < until;
        drop(io);
        (first, io_current, av_unchanged, within)
    }));
    drop(hook);
    let cleanup = external
        .borrow_mut()
        .take()
        .map(|c| c.execute_batch("ROLLBACK"))
        .unwrap_or(Ok(()));
    drop(original);
    let (first, io_current, av_unchanged, within) = match work {
        Ok(v) => v,
        Err(panic) => {
            let _ = cleanup;
            resume_unwind(panic)
        }
    };
    cleanup.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        io_current && av_unchanged && within,
        "race control changed original AV facts or cutoff"
    );
    let first = first.unwrap();
    assert_eq!(first.state, OperationState::Completed);
    assert_eq!(store.complete_native_stream(&receipt).unwrap(), first);
}

// Controlled trusted-host witness for Store tuple machinery only. These tests
// do not claim Core routed Data; the separate Core suite owns real token origin.
struct ControlledObservation {
    cid: String,
    sid: String,
    operation: String,
    record: String,
    parent: String,
    logical: String,
    runtime: String,
    generation: u64,
    expected: u64,
    revision: u64,
}
impl crate::NativeDataSubscriptionObservation for ControlledObservation {
    fn matches(&self, s: &crate::NativeDataSubscriptionScope<'_>) -> bool {
        self.cid == s.conversation_id
            && self.sid == s.session_id
            && self.operation == s.operation_id
            && self.record == s.record_id
            && self.parent == s.parent_record_id
            && self.logical == s.connection_id
            && self.runtime == s.runtime_connection_id
            && self.generation == s.generation
            && self.expected == s.expected_revision
            && self.revision == s.stream_revision
            && s.selected_stream_ids.len() == 1
            && s.selected_stream_ids[0] == "application"
    }
}
/// The next Data selection on the same connection, already begun.
fn selection(
    f: &Fixture,
    request: &PeerAuthorityRequest,
    operation: &str,
    expected: u64,
    audio_generation: u64,
) -> (crate::NativeStreamCommitted, crate::PeerAuthorityGuard) {
    let mut request = request.clone();
    let PeerCommand::NativeStream(wire) = &mut request.command else {
        panic!()
    };
    wire.operation_id = operation.into();
    wire.command = Command::Subscribe;
    wire.expected_revision = Some(expected);
    wire.payload = json!({"subscriptions":[{"strm_id":"application"}]});
    let (cid, sid) = (wire.conversation_id.clone(), wire.session_id.clone());
    let original = admit(f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &original)
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &original)
        .unwrap()
        .unwrap();
    let witness = Arc::new(ControlledObservation {
        cid,
        sid,
        operation: operation.into(),
        record: lease.record_id().into(),
        parent: lease.parent_record_id().into(),
        logical: lease.connection_id().into(),
        runtime: lease.runtime_connection_id().into(),
        generation: lease.generation(),
        expected: lease.expected_revision(),
        revision: expected + 1,
    });
    let mut bindings = vec![binding(false), binding(true)];
    bindings[0].stream_generation = audio_generation;
    let receipt = lease
        .committed_with_unchanged_av(expected + 1, false, Some(bindings), witness)
        .unwrap();
    (receipt, original)
}

/// The connection's current description, as every reader derives it.
fn described(store: &Store) -> (u64, Vec<Value>) {
    let c = store.connection().unwrap();
    let (_, revision, available, raw) =
        crate::native_stream_projection::projected(&c, "connection-native")
            .unwrap()
            .unwrap();
    assert!(available);
    let raw: Value = serde_json::from_str(&raw).unwrap();
    (revision, raw["stream_metadata"].as_array().unwrap().clone())
}

/// A Data selection changes the description of its own stream only, so it is
/// recorded beside live audio. One that moves the audio takes the full media
/// writer. The old description rows are gone: the journal holds one.
#[test]
fn data_selection_describes_its_exact_revision_and_only_an_unchanged_audio_keeps_its_reader() {
    for mode in ["first", "after-another", "audio-changed"] {
        let (f, request, _, origin) =
            parent_permissions_origin_filtered_media(true, true, false, true, true, &[], &[], true);
        let mut expected = 1;
        if mode == "after-another" {
            let (earlier, original) = selection(&f, &request, "earlier", 1, 1);
            drop(original);
            f.store.complete_native_stream(&earlier).unwrap();
            expected = 2;
        }
        assert_eq!(described(&f.store).0, expected);
        let audio = audio_metadata(&f.store);
        let (receipt, original) = selection(
            &f,
            &request,
            "data-descriptor",
            expected,
            1 + u64::from(mode == "audio-changed"),
        );
        let io = f.store.try_native_media_read(&origin, None).unwrap();
        let before = database(&f.store);
        let first = f.store.complete_native_stream(&receipt);
        if mode == "audio-changed" {
            assert_eq!(first.unwrap_err().code, "authority-busy");
            assert_eq!(database(&f.store), before);
            assert_eq!(audio_metadata(&f.store), audio);
            drop(io);
            drop(original);
            continue;
        }
        let first = first.unwrap();
        assert_eq!(first.state, OperationState::Completed);
        assert!(io.current(), "{mode}: a Data selection ended the audio");
        assert_eq!(audio_metadata(&f.store), audio, "{mode}");
        let (revision, streams) = described(&f.store);
        assert_eq!(revision, expected + 1, "{mode}");
        assert_eq!(streams.len(), 2, "{mode}");
        let data = streams.iter().find(|s| s["medium"] == "data").unwrap();
        assert_eq!(data["id"], "application");
        assert_eq!(data["generation"], 1);
        assert_eq!(
            data["state"], "negotiated",
            "{mode}: a selection is no observation of live data"
        );
        // One fact about this command; nothing else in the file changed.
        let rows = changed(&before, &database(&f.store));
        assert!(rows
            .iter()
            .all(|(name, _)| name.starts_with("durable_journal_")));
        let facts = rows
            .iter()
            .find(|(name, _)| name == "durable_journal_facts")
            .unwrap();
        assert_eq!(facts.1.len(), 1, "{mode}");
        drop(io);
        drop(original);
        let after = database(&f.store);
        assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), first);
        assert_eq!(database(&f.store), after, "{mode}: a replay wrote again");
    }
}
