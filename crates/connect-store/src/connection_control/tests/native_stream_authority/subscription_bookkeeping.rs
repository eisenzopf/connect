//! Exact ledger birth is not a media grant. Captured outcomes retain real Write.
use super::*;
use connect_protocol::transitions::OperationState;

#[test]
fn native_subscription_birth_preserves_media_read_then_records_original_once_with_writer() {
    for command in [Command::Subscribe, Command::Unsubscribe] {
        let (f, mut request, parent, origin) =
            parent_permissions_origin(true, true, false, false, true);
        let PeerCommand::NativeStream(wire) = &mut request.command else {
            panic!()
        };
        wire.command = command;
        if command == Command::Unsubscribe {
            wire.payload = json!({"strm_ids":["audio"]});
        }
        let proof = admit(&f, &request).unwrap();
        let media = f.store.try_native_media_read(&origin, None).unwrap();
        let before = f.store.authority.test_admission_attempts();
        let accepted = f
            .store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        let (lease, started) = f
            .store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .unwrap();
        assert_eq!(accepted.state, OperationState::Accepted);
        assert_eq!(started.state, OperationState::Preparing);
        assert_eq!(
            f.store.authority.test_admission_attempts(),
            before,
            "namespace birth must not acquire or queue a writer under the original Read"
        );
        assert!(media.current());
        assert!(f
            .store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .is_none());
        let receipt = lease.committed(2, true, None).unwrap();
        assert_eq!(
            f.store.complete_native_stream(&receipt).unwrap_err().code,
            "authority-busy"
        );
        assert_eq!(operation(&f).state, OperationState::Preparing);
        assert_eq!(f.count("operation_effects"), 2);
        drop(media);
        drop(proof);
        // Exactly the same immutable engine receipt, no second Core attempt.
        let complete = f.store.complete_native_stream(&receipt).unwrap();
        assert_eq!(complete.state, OperationState::Completed);
        assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), complete);
        assert_eq!(f.count("operation_effects"), 2);
        assert!(f
            .store
            .try_native_media_read(&origin, None)
            .unwrap()
            .current());
        let c = f.store.connection().unwrap();
        let observed = crate::transitions::native_command::capture(&c, "connection-native")
            .unwrap()
            .unwrap();
        assert_eq!(observed.parent, parent);
        assert_eq!((observed.generation, observed.state.as_str()), (1, "ready"));
        assert_eq!(observed.readiness.unwrap()["stream_revision"], 2);
    }
}

#[test]
fn native_subscription_birth_refuses_foreign_member_effect_and_authority_edits() {
    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    let accepted = f
        .store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert!(accepted.effects.is_empty());
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&f.keys[1], &proof)
            .unwrap_err()
            .code,
        "forbidden"
    );
    for change_revision in [false, true] {
        let mut changed = request.clone();
        let PeerCommand::NativeStream(wire) = &mut changed.command else {
            panic!()
        };
        if change_revision {
            wire.expected_revision = Some(2);
        } else {
            wire.payload["foreign"] = json!(true);
        }
        let altered = admit(&f, &changed).unwrap();
        assert_eq!(
            f.store
                .accept_native_stream_with_peer(&f.keys[0], &altered)
                .unwrap_err()
                .code,
            "conflict"
        );
    }
    {
        let c = f.store.connection().unwrap();
        // Target the actual mounted records. An UPDATE of an empty legacy
        // table would exercise neither the operation nor its authority.
        let member: String = c.query_row(
            "SELECT m.participant_id FROM current_native_members m JOIN current_native_operations o ON o.record_id=m.operation_record_id WHERE o.record_id=?1",
            [&accepted.record_id], |r| r.get(0)).unwrap();
        assert_eq!(member, f.pids[0]);
        let observed = crate::transitions::native_command::capture(&c, "connection-native")
            .unwrap()
            .unwrap();
        assert_eq!(observed.generation, 1);
        assert_eq!(observed.readiness.unwrap()["stream_revision"], 1);
        assert!(c.execute("INSERT INTO current_native_members(operation_record_id,participant_id,identity_id,membership_epoch) VALUES(?1,?2,'foreign',1)",params![accepted.record_id,f.pids[1]]).is_err());
        assert!(c.execute("INSERT INTO current_native_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation) VALUES('effect-foreign',?1,'foreign',?1,'none','submitting',1,1)",[&accepted.record_id]).is_err());
        for sql in [
            "UPDATE current_native_operations SET cancel_requested=1 WHERE record_id=?1",
            "UPDATE current_native_operations SET tombstoned=1 WHERE record_id=?1",
            "UPDATE current_native_operations SET expected_revision=2 WHERE record_id=?1",
            "UPDATE current_native_operations SET intent_json='{}' WHERE record_id=?1",
        ] {
            assert!(c.execute(sql, [&accepted.record_id]).is_err(), "{sql}");
        }
        for sql in [
            "UPDATE current_native_connections SET generation=generation+1 WHERE id='connection-native'",
            "UPDATE current_native_connections SET observed_runtime_id='foreign' WHERE id='connection-native'",
            "UPDATE current_native_connections SET readiness_json=json_set(readiness_json,'$.stream_revision',2) WHERE id='connection-native'",
            "UPDATE current_native_connections SET readiness_json=json_set(readiness_json,'$.codec_bindings',json('[]')) WHERE id='connection-native'",
            "UPDATE current_native_connections SET readiness_json=json_set(readiness_json,'$.last_gate',json('{}')) WHERE id='connection-native'",
        ] { assert!(c.execute(sql,[]).is_err(), "{sql}"); }
    }
    assert_eq!(operation(&f), accepted);
    assert_eq!(f.count("operation_effects"), 1);
    let (lease, started) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    assert_eq!(started.record_id, accepted.record_id);
    assert_eq!(started.effects.len(), 1);
    assert_eq!(started.effects[0].id, lease.effect_id());
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    let c = f.store.connection().unwrap();
    assert!(c.execute("INSERT INTO current_native_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state,attempt,submission_generation) VALUES('effect-second',?1,'native-stream',?1,'none','submitting',1,1)",[&accepted.record_id]).is_err());
    assert!(c
        .execute(
            "UPDATE current_native_effects SET state='confirmed' WHERE id=?1",
            [lease.effect_id()]
        )
        .is_err());
    drop(c);
    assert_eq!(operation(&f), started);
    assert_eq!(f.count("operation_effects"), 2);
    let raw = rusqlite::Connection::open(f.store.path()).unwrap();
    let error = raw.execute("INSERT INTO operation_members(operation_record_id,participant_id,identity_id,membership_epoch) SELECT ?1,participant_id,identity_id,membership_epoch FROM participants WHERE participant_id=?2",params![accepted.record_id,f.pids[0]]).unwrap_err();
    assert!(error
        .to_string()
        .contains(crate::authority_writer_boundary::FUNCTION));
}

#[test]
fn native_subscription_definitive_preflight_refusal_has_no_effect_and_no_writer() {
    let (f, request, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let proof = admit(&f, &request).unwrap();
    let media = f.store.try_native_media_read(&origin, None).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let before = f.store.authority.test_admission_attempts();
    let problem =
        connect_protocol::Error::new("not-found", "Original source unavailable before effect");
    let failed = f
        .store
        .refuse_native_stream_before_effect_with_peer(&f.keys[0], &proof, problem.clone())
        .unwrap();
    assert_eq!(failed.state, OperationState::Failed);
    assert_eq!(f.store.authority.test_admission_attempts(), before);
    assert!(media.current());
    assert_eq!(f.count("operation_effects"), 1);
    assert_eq!(
        f.store
            .refuse_native_stream_before_effect_with_peer(&f.keys[0], &proof, problem)
            .unwrap(),
        failed
    );
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
}

#[test]
fn native_subscription_historical_no_effect_and_uncertain_require_original_read_release() {
    for uncertain in [false, true] {
        let (f, request, _) = parent(true, true);
        let proof = admit(&f, &request).unwrap();
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        let (lease, _) = f
            .store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .unwrap();
        if uncertain {
            assert_eq!(
                f.store
                    .native_stream_attempt_uncertain(&lease)
                    .unwrap_err()
                    .code,
                "authority-busy"
            );
            drop(proof);
            let recorded = f.store.native_stream_attempt_uncertain(&lease).unwrap();
            assert_eq!(recorded.state, OperationState::Unknown);
            assert_eq!(
                f.store.native_stream_attempt_uncertain(&lease).unwrap(),
                recorded
            );
        } else {
            let receipt = lease.without_effect(connect_protocol::Error::new(
                "not-found",
                "No engine call was made",
            ));
            assert_eq!(
                f.store
                    .record_native_stream_without_effect(&receipt)
                    .unwrap_err()
                    .code,
                "authority-busy"
            );
            drop(proof);
            let recorded = f
                .store
                .record_native_stream_without_effect(&receipt)
                .unwrap();
            assert_eq!(recorded.state, OperationState::Failed);
            assert_eq!(
                f.store
                    .record_native_stream_without_effect(&receipt)
                    .unwrap(),
                recorded
            );
        }
        assert_eq!(f.count("operation_effects"), 2);
    }
}

#[test]
fn native_subscription_captured_outcome_after_revocation_never_revives_retired_generation() {
    let (f, request, parent) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let receipt = lease.committed(2, true, None).unwrap();
    drop(proof);
    f.retire_connection("connection-native");
    f.revoke_key(&f.keys[0]);
    assert!(f.store.revalidate(&f.keys[0]).is_err());
    let complete = f.store.complete_native_stream(&receipt).unwrap();
    assert_eq!(complete.state, OperationState::Completed);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), complete);
    let c = f.store.connection().unwrap();
    let observed = crate::transitions::native_command::capture(&c, "connection-native")
        .unwrap()
        .unwrap();
    assert_eq!(observed.parent, parent);
    assert_eq!(
        (observed.state.as_str(), observed.generation),
        ("retired", 2)
    );
    assert!(
        observed.readiness.is_none() && observed.snapshot.is_none() && observed.runtime.is_none()
    );
    for sql in [
        "UPDATE current_native_operations SET state='preparing' WHERE record_id=?1",
        "UPDATE current_native_operations SET result_json='{}' WHERE record_id=?1",
        "UPDATE current_native_operations SET cancel_requested=1 WHERE record_id=?1",
    ] {
        assert!(c.execute(sql, [&complete.record_id]).is_err(), "{sql}");
    }
    drop(c);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), complete);
    assert_eq!(f.count("operation_effects"), 2);
}

#[test]
fn native_control_family_birth_never_reacquires_a_writer_under_original_read() {
    for (name, command, payload) in [
        (
            "end",
            Command::End,
            json!({"reason_code":1000,"reason":"finished"}),
        ),
        (
            "gate",
            Command::Update,
            json!({"action":"mute","streams":["audio"]}),
        ),
        (
            "codec",
            Command::Update,
            json!({"action":"codec-renegotiate","streams":["audio"],"codec_preferences":["opus"]}),
        ),
        (
            "quality",
            Command::Update,
            json!({"action":"quality","quality_interval_ms":400}),
        ),
        (
            "advertisement",
            Command::Advertise,
            json!({"capabilities":{"audio_codecs":[{"name":"pcmu","params":{}}]},"trigger":"endpoint-change"}),
        ),
    ] {
        let (f, mut request, _, _) = parent_permissions_origin_extra(
            true,
            true,
            true,
            false,
            true,
            &["connection.update", "capability.advertise"],
        );
        let PeerCommand::NativeStream(wire) = &mut request.command else {
            panic!()
        };
        wire.operation_id = format!("birth-{name}");
        wire.command = command;
        wire.payload = payload;
        if command == Command::End {
            wire.expected_revision = None;
        }
        if command == Command::Advertise {
            wire.by_participant = Some(f.pids[0].clone());
            wire.payload["by_participant"] = json!(f.pids[0]);
        }
        let proof = admit(&f, &request).unwrap_or_else(|e| panic!("{name}: {e:?}"));
        let before = f.store.authority.test_admission_attempts();
        let accepted = f
            .store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        let (lease, started) = f
            .store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .unwrap();
        assert_eq!(accepted.state, OperationState::Accepted, "{name}");
        assert_eq!(started.state, OperationState::Preparing, "{name}");
        assert_eq!(
            f.store.authority.test_admission_attempts(),
            before,
            "{name}"
        );
        assert!(
            f.store
                .begin_native_stream_with_peer(&f.keys[0], &proof)
                .unwrap()
                .is_none(),
            "{name}"
        );
        assert_eq!(f.count("operation_effects"), 2, "{name}");
        assert_eq!(started.effects[0].id, lease.effect_id(), "{name}");
    }

    // Only the signed signal owner can freeze recipients and start DTMF.
    // The generic path may replay that result but cannot create an attempt.
    let (f, mut request, registrations) = signal_fixture::native_pair();
    let source = registrations[0].origin();
    request.command = PeerCommand::NativeStream(Intent {
        operation_id: "birth-dtmf".into(),
        conversation_id: source.conversation_id().into(),
        session_id: source.session_id().into(),
        connection_id: source.connection_id().into(),
        expected_revision: None,
        by_participant: None,
        command: Command::Dtmf,
        payload: json!({"digits":"12","duration_ms":100,"method":"info"}),
    });
    let proof = f.admit(&request);
    let before = f.store.authority.test_admission_attempts();
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let (lease, batch) = dtmf::capture_signal_with_peer(&f, &request, &registrations, &proof);
    let started = batch.record().unwrap();
    assert_eq!(started.state, OperationState::Preparing);
    assert_eq!(started.effects.len(), 1);
    assert_eq!(started.effects[0].id, lease.effect_id());
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap(),
        started
    );
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    assert_eq!(f.store.authority.test_admission_attempts(), before, "dtmf");
}

#[test]
fn native_data_birth_preserves_original_message_and_one_attempt_under_same_read() {
    let (f, request, _) = data_request(true);
    let proof = admit(&f, &request).unwrap();
    let before = f.store.authority.test_admission_attempts();
    let accepted = f
        .store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    assert_eq!(accepted.state, OperationState::Accepted);
    assert_eq!(
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap(),
        accepted
    );
    let (lease, started) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    assert_eq!(started.state, OperationState::Preparing);
    assert_eq!(f.store.authority.test_admission_attempts(), before);
    assert_eq!(f.count("messages"), 1);
    assert_eq!(f.count("native_data_messages"), 1);
    assert_eq!(f.count("native_data_recipients"), 1);
    assert_eq!(f.count("operation_effects"), 2);
    assert!(f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .is_none());
    let receipt = lease.queued().unwrap();
    // Successful queue attribution changes only this message's own ledger.
    // The exact positive Data path deliberately retains the initiating Read;
    // uncertainty/cancellation still have their separate Writer controls.
    assert!(proof.current());
    let complete = f.store.complete_native_stream(&receipt).unwrap();
    assert_eq!(complete.state, OperationState::Completed);
    assert_eq!(complete.record_id, started.record_id);
    assert_eq!(complete.operation_id, started.operation_id);
    assert_eq!(complete.effects.len(), 1);
    assert_eq!(complete.effects[0].id, started.effects[0].id);
    assert_eq!(complete.effects[0].attempt, 1);
    assert_eq!(complete.effects[0].submission_generation, 1);
    assert_eq!(
        complete.result.as_ref().unwrap()["message_id"],
        "application-message"
    );
    assert_eq!(
        complete.result.as_ref().unwrap()["core_queue_admission"],
        true
    );
    assert!(proof.current());
    // Known attribution must also be read-only under the SAME original proof.
    // A real external writer prevents silently reacquiring a write transaction.
    let mut external = rusqlite::Connection::open(f.store.path()).unwrap();
    let writer = external
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), complete);
    writer.rollback().unwrap();
    assert!(proof.current());
    assert_eq!(f.count("messages"), 1);
    assert_eq!(f.count("native_data_messages"), 1);
    assert_eq!(f.count("native_data_recipients"), 1);
    assert_eq!(f.count("operation_effects"), 2);
    drop(proof);
    assert_eq!(f.store.complete_native_stream(&receipt).unwrap(), complete);
}

#[test]
fn native_reconciliation_birth_keeps_original_selector_and_exact_original_read() {
    let (f, request, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let proof = admit(&f, &request).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let receipt = lease.committed(2, true, None).unwrap();
    drop(proof);
    let selection = f.store.complete_native_stream(&receipt).unwrap();
    let source = f.store.try_native_reconciliation_read(&origin).unwrap();
    let before = f.store.authority.test_admission_attempts();
    let lease = f
        .store
        .begin_native_reconciliation(
            &source,
            "reconcile-birth",
            json!({"fixture":"exact original plan"}),
        )
        .unwrap();
    assert_eq!(f.store.authority.test_admission_attempts(), before);
    assert_eq!(source.subscription_record_id(), selection.record_id);
    assert_eq!(source.stream_revision(), 2);
    assert!(source.current());
    f.store
        .validate_native_reconciliation(&source, &lease)
        .unwrap();
    assert!(f
        .store
        .begin_native_reconciliation(
            &source,
            "reconcile-birth",
            json!({"fixture":"exact original plan"})
        )
        .is_err());
    assert_eq!(f.count("operation_effects"), 3);
}

#[test]
fn captured_stream_outcomes_recover_journal_capacity_without_replaying_original_attempt() {
    enum Pending {
        Committed(crate::NativeStreamCommitted),
        NoEffect(crate::NativeStreamNoEffect),
        Uncertain(crate::NativeStreamLease),
    }
    for mode in ["committed", "no-effect", "uncertain"] {
        let (mut f, request, _) = parent(true, true);
        let proof = admit(&f, &request).unwrap();
        f.store
            .accept_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap();
        let (lease, _) = f
            .store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .unwrap();
        let pending = match mode {
            "committed" => Pending::Committed(lease.committed(2, true, None).unwrap()),
            "no-effect" => Pending::NoEffect(
                lease.without_effect(Error::new("not-recipient", "No media effect submitted")),
            ),
            _ => Pending::Uncertain(lease),
        };
        drop(proof);
        let record = |store: &Store| match &pending {
            Pending::Committed(receipt) => store.complete_native_stream(receipt),
            Pending::NoEffect(receipt) => store.record_native_stream_without_effect(receipt),
            Pending::Uncertain(lease) => store.native_stream_attempt_uncertain(lease),
        };
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let budget = f.store.limits.journal_events;
        // Test-only deterministic budget pressure reaches the actual journal
        // guard AFTER recording DML. Restoring space must reuse this capture.
        f.store.limits.journal_events = 0;
        let refused = record(&f.store);
        f.store.limits.journal_events = budget;
        assert_eq!(refused.unwrap_err().code, "capacity-exceeded", "{mode}");
        assert_eq!(
            Store::inspect_snapshot(f.store.path()).unwrap(),
            before,
            "{mode}: partial outcome leaked"
        );
        assert_eq!(operation(&f).state, OperationState::Preparing);
        let recorded = record(&f.store).unwrap();
        assert_eq!(
            recorded.state,
            match mode {
                "committed" => OperationState::Completed,
                "no-effect" => OperationState::Failed,
                _ => OperationState::Unknown,
            }
        );
        let after = Store::inspect_snapshot(f.store.path()).unwrap();
        assert_eq!(record(&f.store).unwrap(), recorded);
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), after);
        assert_eq!(f.count("operation_effects"), 2);
        assert_eq!(recorded.effects[0].attempt, 1);
    }
}

#[test]
fn captured_av_selection_reserves_writer_without_sql_then_confirms_original_once() {
    let (f, request, _) = parent(true, true);
    let proof = admit(&f, &request).unwrap();
    let store = &f.store;
    store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (lease, started) = store
        .begin_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let binding = connect_protocol::native_streams::CodecBinding {
        stream_id: "audio".into(),
        medium: "audio".into(),
        direction: "sendrecv".into(),
        codec: json!({"name":"opus","params":{"sample_rate":48000,"channels":1,"payload_type":111}}),
        stream_local_id: 9,
        stream_generation: 1,
        connection_generation: 1,
    };
    let receipt = lease.committed(2, false, Some(vec![binding])).unwrap();
    drop(proof);
    // A continuously active receiver can acquire another Read before a
    // try-only writer runs. Park the first reader until admission is reserved.
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap();
    let reader = store.try_acquire_authority(&[scope.clone()]).unwrap();
    assert_eq!(
        store.complete_native_stream(&receipt).unwrap_err().code,
        "authority-busy"
    );
    let (entered, waiting) = std::sync::mpsc::channel();
    let completed = std::thread::scope(|threads| {
        let original = &receipt;
        let writer = threads.spawn(move || {
            let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(2));
            crate::authority_fences::with_waited_lock_probe(
                move || entered.send(()).unwrap(),
                || store.complete_native_av_selection_with_wait(original, &wait),
            )
        });
        waiting
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("selection reserved writer admission");
        drop(
            store
                .try_connection()
                .expect("SQL must remain free during reader drain"),
        );
        assert!(
            matches!(store.try_acquire_authority(&[scope]), Err(e) if e.code=="authority-busy")
        );
        drop(reader);
        writer.join().unwrap().unwrap()
    });
    assert_eq!(completed.record_id, started.record_id);
    assert_eq!(completed.state, OperationState::Completed);
    assert_eq!(completed.effects.len(), 1);
    assert_eq!(completed.effects[0].attempt, 1);
    assert_eq!(
        completed.effects[0].state,
        connect_protocol::transitions::EffectState::Confirmed
    );
    let snapshot = crate::Store::inspect_snapshot(store.path()).unwrap();
    assert_eq!(store.complete_native_stream(&receipt).unwrap(), completed);
    assert_eq!(
        crate::Store::inspect_snapshot(store.path()).unwrap(),
        snapshot
    );
}
