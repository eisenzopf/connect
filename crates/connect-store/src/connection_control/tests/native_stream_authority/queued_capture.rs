//! Real native PCM snapshot custody around controlled exact Data queue receipts.
//! No decoder, native queue invocation or remote delivery is inferred here.
use super::*;
use crate::authority_fences::reader_probe::Phase;
use crate::{AuthorityMode, AuthorityScope, NativeMediaRead, NativeMediaSnapshot};
use std::{sync::Arc, time::Instant};

fn prepared() -> (
    Fixture,
    Arc<crate::NativeMediaOrigin>,
    crate::NativeStreamLease,
) {
    let (f, origin, lease, _) = prepared_with_request();
    (f, origin, lease)
}
fn prepared_with_request() -> (
    Fixture,
    Arc<crate::NativeMediaOrigin>,
    crate::NativeStreamLease,
    PeerAuthorityRequest,
) {
    let (f, mut request, _, origin) =
        parent_permissions_origin_filtered_media(false, true, false, true, true, &[], &[], true);
    let PeerCommand::NativeStream(wire) = &mut request.command else {
        panic!()
    };
    wire.operation_id = "publish-application".into();
    wire.expected_revision = None;
    wire.by_participant = Some(f.pids[0].clone());
    wire.command = Command::Data;
    wire.payload = json!({"from":f.pids[0],"msg_id":"application-message","label":"application","to":[f.pids[1]],"content_type":"application/json","body":"{\"hello\":true}"});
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
    (f, origin, lease, request)
}

#[test]
fn original_data_queue_receipt_waits_for_authority_and_records_once() {
    let (f, _, lease) = prepared();
    let receipt = lease.queued().unwrap();
    let scope = AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap();
    let held = f.store.try_acquire_authority(&[scope]).unwrap();
    assert_eq!(
        f.store.complete_native_stream(&receipt).unwrap_err().code,
        "authority-busy"
    );
    let wait = crate::AuthorityWait::new(Duration::from_secs(2));
    let completed = std::thread::scope(|thread| {
        let (queued, observed) = std::sync::mpsc::channel();
        let store = &f.store;
        let receipt = &receipt;
        let worker = thread.spawn(move || {
            crate::authority_fences::with_waited_lock_probe(
                move || queued.send(()).unwrap(),
                || store.complete_native_queued_with_wait(receipt, &wait),
            )
        });
        let did_wait = observed.recv_timeout(Duration::from_secs(1));
        drop(held);
        did_wait.expect("original Data receipt did not wait on held authority");
        worker.join().unwrap().unwrap()
    });
    assert_eq!(
        completed.state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(
        completed.result.as_ref().unwrap()["core_queue_admission"],
        true
    );
    assert_eq!(completed.effects.len(), 1);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), completed);
}

#[test]
fn owned_original_data_receipt_waits_for_short_primary_sql_custody() {
    let (f, _, lease) = prepared();
    let receipt = lease.queued().unwrap();
    let primary = f.store.connection().unwrap();
    assert_eq!(
        f.store.complete_native_stream(&receipt).unwrap_err().code,
        "authority-busy"
    );
    let record = std::thread::scope(|threads| {
        let (started, worker_started) = std::sync::mpsc::sync_channel(1);
        let (finished, worker_finished) = std::sync::mpsc::sync_channel(1);
        let store = &f.store;
        let original = &receipt;
        threads.spawn(move || {
            let wait = crate::AuthorityWait::new(Duration::from_secs(2));
            started.send(()).unwrap();
            finished
                .send(store.complete_native_queued_with_wait(original, &wait))
                .unwrap();
        });
        worker_started.recv_timeout(Duration::from_secs(1)).unwrap();
        let before_release = worker_finished.recv_timeout(Duration::from_millis(40));
        drop(primary);
        assert!(matches!(
            before_release,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        worker_finished
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap()
    });
    assert_eq!(
        record.state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(
        record.result.as_ref().unwrap()["core_queue_admission"],
        true
    );
    assert_eq!(record.effects.len(), 1);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), record);
}

pub(super) fn publication(
    store: &Arc<Store>,
    origin: &Arc<crate::NativeMediaOrigin>,
) -> (
    NativeMediaSnapshot,
    crate::media_authorization::OwnedWatcher,
) {
    let snapshot = watch(store, origin);
    let watcher = store.start_media_authorization_watcher().unwrap();
    (snapshot, watcher)
}
/// One more route that the watcher must read for.
fn watch(store: &Arc<Store>, origin: &Arc<crate::NativeMediaOrigin>) -> NativeMediaSnapshot {
    let weak = Arc::downgrade(store);
    let source = origin.clone();
    store
        .register_native_media_snapshot_for(origin, None, move || {
            weak.upgrade()
                .ok_or_else(crate::Error::forbidden)?
                .try_native_media_read(&source, None)
        })
        .unwrap()
}
pub(super) fn current(snapshot: &NativeMediaSnapshot) -> NativeMediaRead {
    let until = Instant::now() + Duration::from_secs(2);
    loop {
        match snapshot.admit() {
            Ok(io) => return io,
            Err(error) if error.code == "authority-busy" && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(1))
            }
            Err(error) => panic!("original PCM setup refused: {}", error.code),
        }
    }
}

#[test]
fn queued_data_completion_and_exact_replay_preserve_actual_pcm_io_and_queued_epoch() {
    let (f, origin, lease) = prepared();
    let receipt = lease.queued().unwrap();
    let store = Arc::new(f.store);
    let (snapshot, mut watcher) = publication(&store, &origin);
    let io = current(&snapshot);
    assert!(io.target().offer["streams_offered"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["kind"] == "audio"));
    let stamp = io.snapshot_stamp().unwrap();
    let epoch = io.packet_epoch().unwrap();
    let first = store.complete_native_stream(&receipt);
    let survived = epoch.current();
    let original_admission = snapshot.admit_original(stamp);
    drop(io);
    // A known replay must not even reserve SQLite's write transaction.
    let external = rusqlite::Connection::open(store.path()).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    let replay = store.complete_native_stream(&receipt);
    let original_still_current =
        original_admission.as_ref().is_ok_and(|io| io.current()) && epoch.current();
    external.execute_batch("ROLLBACK").unwrap();
    drop(original_admission);
    watcher.shutdown().unwrap();
    assert!(survived, "Data completion revoked the original queued PCM epoch despite changing only its own successful ledger");
    assert!(
        original_still_current,
        "exact recorded replay changed the original queued PCM grant"
    );
    let first = first.unwrap();
    assert_eq!(
        first.state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(replay.unwrap(), first);
    assert_eq!(first.effects.len(), 1);
}

#[test]
fn real_credential_writer_drains_pcm_io_and_cannot_revive_original_queued_epoch() {
    let (f, origin, lease) = prepared();
    let credential = f.keys[0].clone();
    let actor = f.store.revalidate(&credential).unwrap().identity_id;
    let store = Arc::new(f.store);
    store
        .complete_native_stream(&lease.queued().unwrap())
        .unwrap();
    let (snapshot, mut watcher) = publication(&store, &origin);
    let io = current(&snapshot);
    let stamp = io.snapshot_stamp().unwrap();
    let epoch = io.packet_epoch().unwrap();
    let scope = AuthorityScope::identity(&actor, AuthorityMode::Write).unwrap();
    let refused = store.try_acquire_authority(&[scope]);
    let code = refused.err().unwrap().code;
    let invalidated = !epoch.current();
    drop(io);
    // The real revocation takes the identity writer once the IO drained.
    store
        .revoke(&store.revalidate(&f.admin).unwrap(), &credential)
        .unwrap();
    let old_refused = snapshot.admit_original(stamp).is_err();
    watcher.shutdown().unwrap();
    assert_eq!(code, "authority-busy");
    assert!(invalidated, "the waiting writer left the queued epoch open");
    assert!(
        old_refused,
        "a revoked credential's original read was admitted"
    );
    assert!(!epoch.current());
}

#[test]
fn uncertain_data_outcome_keeps_the_real_writer_boundary() {
    let (f, origin, lease) = prepared();
    let actor = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let scope = AuthorityScope::identity(&actor, AuthorityMode::Read).unwrap();
    let store = Arc::new(f.store);
    let (snapshot, mut watcher) = publication(&store, &origin);
    let io = current(&snapshot);
    let epoch = io.packet_epoch().unwrap();
    let mut prompt = None;
    // Writer admission has to succeed before the resource conflict can
    // revoke the epoch. Keep both the caller's IO and the watcher live.
    let (refused, invalidated) = store.authority.during_watcher_read(
        &scope,
        Phase::Resource,
        || prompt = Some(watch(&store, &origin)),
        || {
            let refused = store.native_stream_attempt_uncertain(&lease);
            (refused, !epoch.current())
        },
    );
    // The first refused Writer wakes snapshot refresh. Join the real watcher
    // and its in-flight factory before assuming all OTHER Read aliases drained;
    // dropping this caller's IO alone does not give a try-Writer fairness.
    watcher.shutdown().unwrap();
    drop(io);
    let recorded = store.native_stream_attempt_uncertain(&lease);
    assert_eq!(refused.unwrap_err().code, "authority-busy");
    assert!(invalidated);
    assert_eq!(
        recorded.unwrap().state,
        connect_protocol::transitions::OperationState::Unknown
    );
}

#[test]
fn uncertain_data_refused_before_admission_keeps_the_original_epoch() {
    let (f, origin, lease) = prepared();
    let actor = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let scope = AuthorityScope::identity(&actor, AuthorityMode::Read).unwrap();
    let store = Arc::new(f.store);
    let (snapshot, mut watcher) = publication(&store, &origin);
    let io = current(&snapshot);
    let epoch = io.packet_epoch().unwrap();
    let mut prompt = None;
    store.authority.during_watcher_read(
        &scope,
        Phase::Admission,
        || prompt = Some(watch(&store, &origin)),
        || {
            assert!(epoch.current());
            let before = store.authority.test_admission_attempts();
            let refused = store.native_stream_attempt_uncertain(&lease).unwrap_err();
            assert_eq!(store.authority.test_admission_attempts() - before, 1);
            assert_eq!(refused.code, "authority-busy");
            assert!(epoch.current());
        },
    );
    watcher.shutdown().unwrap();
    drop(io);
}

#[test]
fn queued_data_lifecycle_witness_refusal_uses_the_existing_historical_writer() {
    let (f, origin, lease) = prepared();
    let receipt = lease.queued().unwrap();
    f.engage_session();
    f.retire_offer(&origin);
    // Without a Session owner that confirms an unchanged lifecycle, only the
    // broad writer may settle the receipt, and it waits for every reader.
    let settle = || {
        crate::session_participant_lifecycle::without_session_owner_for_test(|| {
            f.store.complete_native_stream(&receipt)
        })
    };
    let read = readers(&f);
    let refused = settle();
    drop(read);
    assert_eq!(refused.unwrap_err().code, "authority-busy");
    let completed = settle().unwrap();
    assert_eq!(
        completed.state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), completed);
    // The late receipt revived nothing.
    let retired: Vec<bool> = {
        let c = f.store.connection().unwrap();
        let mut rows = c
            .prepare("SELECT retired FROM current_native_lifetimes")
            .unwrap();
        let rows = rows.query_map([], |r| r.get(0)).unwrap();
        rows.collect::<rusqlite::Result<_>>().unwrap()
    };
    assert_eq!(retired, [true]);
}

fn receipt_record(f: &Fixture) -> String {
    f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT record_id FROM current_native_operations WHERE operation_id='publish-application'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

fn readers(f: &Fixture) -> Arc<crate::AuthorityGuardSet> {
    let scopes = {
        let c = f.store.connection().unwrap();
        crate::authority_admission::conversation_scopes(&c, &f.cid, AuthorityMode::Read).unwrap()
    };
    f.store
        .acquire_authority(&scopes, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap()
}

/// The command is recorded in the Session owner's journal. No statement on the
/// old rows changes it, and its receipt adds one fact about this command only.
#[test]
fn queued_receipt_ignores_unrelated_sql_and_records_only_its_exact_outcome() {
    use super::data_gate_capture::{database, permit::changed};
    let (f, _origin, lease) = prepared();
    let receipt = lease.queued().unwrap();
    let record = receipt_record(&f);
    let before = database(&f.store);
    for sql in [
        "UPDATE main.credentials SET revoked=1",
        "UPDATE connections SET generation=generation+1",
        "UPDATE operations SET cancel_requested=1 WHERE record_id=?1",
        "UPDATE operations SET expires_at=expires_at+1 WHERE record_id=?1",
        "UPDATE operations SET lease_owner='foreign-attempt' WHERE record_id=?1",
        "UPDATE operations SET owner_id='foreign-owner' WHERE record_id=?1",
        "UPDATE operations SET state='unknown' WHERE record_id=?1",
        "UPDATE operations SET state='completed',revision=revision+2,result_json='{}' WHERE record_id=?1",
        "UPDATE operation_effects SET state='unknown' WHERE operation_record_id=?1",
        "INSERT OR REPLACE INTO operation_effects SELECT * FROM operation_effects WHERE operation_record_id=?1",
        "INSERT OR REPLACE INTO operations SELECT * FROM operations WHERE record_id=?1",
    ] {
        let c = f.change_fixture();
        let result = if sql.contains("?1") {
            c.execute(sql, [&record])
        } else {
            c.execute(sql, [])
        };
        assert!(!matches!(result, Ok(1..)), "{sql}");
    }
    assert_eq!(database(&f.store), before);
    let completed = f.store.complete_native_stream(&receipt).unwrap();
    assert_eq!(
        completed.state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(completed.record_id, record);
    assert!(!completed.cancel_requested);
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
}

/// Only the installation that began this attempt records its receipt, in one
/// piece. A failed append leaves the original attempt open.
#[test]
fn queued_receipt_is_bound_to_its_installation_and_a_failed_append_changes_nothing() {
    use super::data_gate_capture::database;
    let (f, _origin, lease) = prepared();
    let (foreign, _, _) = prepared();
    let receipt = lease.queued().unwrap();
    let record = receipt_record(&f);
    let before = (database(&f.store), database(&foreign.store));
    assert!(foreign.store.complete_native_stream(&receipt).is_err());
    assert_eq!(database(&foreign.store), before.1);
    f.fail_native_facts();
    assert!(f.store.complete_native_stream(&receipt).is_err());
    f.restore_native_facts();
    assert_eq!(database(&f.store), before.0);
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
    let completed = f.store.complete_native_stream(&receipt).unwrap();
    assert_eq!(completed.effects.len(), 1);
    let after = database(&f.store);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), completed);
    assert_eq!(database(&f.store), after, "a replay wrote again");
}

#[test]
fn queued_completion_releases_only_its_slot_and_never_restarts_the_original_effect() {
    let (f, _, lease, original) = prepared_with_request();
    let receipt = lease.queued().unwrap();
    let completed = f.store.complete_native_stream(&receipt).unwrap();
    let mut next = original.clone();
    let PeerCommand::NativeStream(wire) = &mut next.command else {
        panic!()
    };
    wire.operation_id = "publish-next-message".into();
    wire.payload["msg_id"] = json!("next-message");
    let proof = admit(&f, &next).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (next_attempt, _) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    drop(proof);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), completed);
    let c = f.store.connection().unwrap();
    let slot: (bool, bool) = c.query_row(
        "SELECT old.closed,new.closed FROM current_native_stream_ops old JOIN current_native_operations o ON o.record_id=old.operation_record_id JOIN current_native_stream_ops new ON new.operation_record_id=?1 WHERE o.operation_id='publish-application'", [next_attempt.record_id()], |r|Ok((r.get(0)?,r.get(1)?)),
    ).unwrap();
    assert_eq!(
        slot,
        (true, false),
        "known replay must not release a newer operation's slot"
    );
    drop(c);
    let proof = admit(&f, &original).unwrap();
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    drop(proof);
    f.store
        .complete_native_stream(&next_attempt.queued().unwrap())
        .unwrap();
    assert_eq!(f.count("native_data_messages"), 2);
}

#[test]
fn queued_completion_unblocks_credential_rotation_only_under_its_real_current_writer() {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use std::collections::BTreeMap;
    let (f, origin, lease, mut binding) = prepared_with_request();
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let next = f
        .store
        .issue(
            &identity,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 600,
        )
        .unwrap()
        .id;
    let key = f
        .store
        .resolve_peer_signing_key(&f.keys[0], "tnt_default", &binding.key_id, "EdDSA")
        .unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: "bind-next-data-capture-credential".into(),
                identity_id: identity,
                credential_id: next.clone(),
                device_id: binding.device.id.clone(),
                key_id: binding.key_id.clone(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(&key.public_key),
                not_before: key.not_before,
                expires_at: key.expires_at,
                expected_revision: Some(0),
            },
        )
        .unwrap();
    binding.credentials.push(next);
    binding.command = PeerCommand::Binding;
    let store = Arc::new(f.store);
    let (snapshot, mut watcher) = publication(&store, &origin);
    let io = current(&snapshot);
    let stamp = io.snapshot_stamp().unwrap();
    let epoch = io.packet_epoch().unwrap();
    let expires = io.expires_at();
    let pending = store.admit_native_credential_refresh(
        &binding,
        &[origin.clone()],
        &AuthorityWait::new(Duration::from_millis(20)),
    );
    let pending_code = pending.err().unwrap().code;
    let pending_unchanged = epoch.current();
    let completed = store.complete_native_stream(&lease.queued().unwrap());
    let capture_unchanged = epoch.current() && io.current() && io.expires_at() == expires;
    let busy = store.admit_native_credential_refresh(
        &binding,
        &[origin.clone()],
        &AuthorityWait::new(Duration::from_millis(20)),
    );
    let busy_code = busy.err().unwrap().code;
    let writer_invalidated = !epoch.current();
    drop(io);
    let (writer, plan) = store
        .admit_native_credential_refresh(
            &binding,
            &[origin.clone()],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let attempt = store
        .prepare_native_credential_refresh(&plan, &writer, "original-data-rotation")
        .unwrap();
    store
        .begin_native_credential_refresh(&attempt, &plan, &writer)
        .unwrap();
    let next_origin = plan.targets()[0].next().clone();
    let receipt = attempt
        .applied(BTreeMap::from([(
            origin.offer_record_id().to_owned(),
            plan.targets()[0].expected_credential_revision() + 1,
        )]))
        .unwrap();
    store
        .record_native_credential_refresh_applied(&receipt)
        .unwrap();
    drop(receipt);
    drop(plan);
    drop(writer);
    let original_refused = snapshot.admit_original(stamp).is_err()
        && store.try_native_media_read(&origin, None).is_err();
    let next_admitted = store.try_native_media_read(&next_origin, None).is_ok();
    watcher.shutdown().unwrap();
    assert_eq!(pending_code, "authority-busy");
    assert!(
        pending_unchanged && capture_unchanged,
        "settling the pending Data slot must not revoke unchanged PCM authority"
    );
    assert_eq!(
        completed.unwrap().state,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(busy_code, "authority-busy");
    assert!(writer_invalidated && original_refused && next_admitted);
}

#[test]
fn exact_command_custody_probe_detects_shared_aliases_without_counting_independent_admissions() {
    let (f, mut request, _) = parent(true, true);
    request.command = PeerCommand::Binding;
    let original = admit(&f, &request).unwrap();
    let retained = original.retained_custody_probe_for_test();
    let alias = Store::peer_scopes(&original).clone();
    let independent = admit(&f, &request).unwrap();
    assert!(!Arc::ptr_eq(
        Store::peer_scopes(&original),
        Store::peer_scopes(&independent)
    ));
    assert!(retained());
    drop(original);
    assert!(
        retained(),
        "a borrowed original Read alias must be detected"
    );
    drop(alias);
    assert!(
        !retained(),
        "independently admitted healthy Readers must not retain the original scope set"
    );
    assert!(independent.current());
    assert!(
        !retained(),
        "observing a retired original set must not borrow a fresh admission"
    );
}
