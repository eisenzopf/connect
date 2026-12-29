use super::*;
use crate::session_runtime::durable_sink::ReplacementAuthority;

#[tokio::test]
async fn operation_scope_survives_eviction_but_target_admission_ends_on_cancel() {
    let r = rig();
    let mut request = scoped("bound");
    request.named.connection_id = Some("conn-laptop".into());
    request.authority = Some(ReplacementAuthority {
        private_consultation: None,
        transport: Some(connect_durable::ReplacementTransport::Native),
        actor_participant_id: "alice".into(),
        actor_epoch: 1,
        initiator_identity: "idn-alice".into(),
        retained_identity: "idn-bob".into(),
        source_connection_id: "conn-laptop".into(),
        retained_connection_id: "conn-bob".into(),
        candidate_connection_id: None,
        video: None,
    });
    let key = request.key.clone();
    let original = o("bound");
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    prepared(&r, "bound").await;
    let view = r.replacer.accepted(r.slot, &original).await.unwrap();
    let check = || {
        let scope = r.replacer.operation_resources(&key).unwrap().unwrap();
        assert_eq!(scope.record, view.record_id);
        assert_eq!(scope.durable_keys, (KEYS.tenant, KEYS.principal));
        assert_eq!(scope.owner, "idn-alice");
        assert_eq!(scope.initiator, "idn-alice");
        assert_eq!(scope.retained_owner, "idn-bob");
        assert_eq!(scope.source, "conn-laptop");
        assert_eq!(scope.retained, "conn-bob");
        assert_eq!((scope.participant.as_str(), scope.epoch), ("alice", 1));
        assert!(scope.target.is_none());
        let mut other = key.clone();
        other.keys.principal += 1;
        assert!(r.replacer.operation_resources(&other).unwrap().is_none());
    };
    check();
    assert!(r.replacer.target_resources(&view.record_id).is_err());
    assert!(r.carriers.bind_target(&original, endpoint("phone")));
    assert!(r.replacer.target_resources("bound").is_err());
    let target = r
        .replacer
        .target_resources(&view.record_id)
        .unwrap()
        .target
        .unwrap();
    assert_eq!(target.device, "phone");
    assert_eq!(target.controller, "cred");
    assert_eq!(target.endpoint_revision, 4);
    r.replacer.cancel(r.slot, &original);
    assert!(r.replacer.target_resources(&view.record_id).is_err());
    eventually("cancel settled", || finished(&r, "bound").is_some()).await;
    check();
    r.replacer.forget(&original);
    assert!(r.replacer.find(&key).is_none());
    check();
    assert!(r.replacer.target_resources(&view.record_id).is_err());
    r.stop.cancel();
}

#[tokio::test]
async fn missing_authority_on_known_replacement_is_not_a_legacy_fallback() {
    let r = accepted_rig("missing").await;
    let key = submit("missing", 60_000).key;
    assert!(matches!(r.replacer.operation_resources(&key),Err(e) if e.code=="forbidden"));
    r.replacer.cancel(r.slot, &o("missing"));
    eventually("cancel settled", || finished(&r, "missing").is_some()).await;
    r.replacer.forget(&o("missing"));
    assert!(matches!(r.replacer.operation_resources(&key),Err(e) if e.code=="forbidden"));
    r.stop.cancel();
}

pub(super) fn with_command(
    operation: &str,
) -> (
    ReplaceSubmit,
    connect_protocol::transitions::TransitionCommand,
) {
    use crate::session_runtime::replace_submit::{digest, Named};
    let mut command = connect_protocol::transitions::TransitionCommand {
        operation_id: operation.into(),
        conversation_id: "cnv".into(),
        session_id: "ses".into(),
        connection_id: Some("conn-laptop".into()),
        expected_revision: 1,
        intent: connect_protocol::transitions::TransitionIntent::Replace {
            retained_connid: "conn-bob".into(),
            endpoint_id: Some("end-phone".into()),
            candidate_connid: None,
            video: None,
        },
        payload_extensions: Default::default(),
    };
    command.normalize().unwrap();
    let mut request = scoped(operation);
    request.digest = digest(&command).unwrap();
    request.named = Named::of(&command);
    request.authority = Some(ReplacementAuthority {
        private_consultation: None,
        transport: Some(connect_durable::ReplacementTransport::Native),
        actor_participant_id: "alice".into(),
        actor_epoch: 1,
        initiator_identity: "idn-alice".into(),
        retained_identity: "idn-bob".into(),
        source_connection_id: "conn-laptop".into(),
        retained_connection_id: "conn-bob".into(),
        candidate_connection_id: None,
        video: None,
    });
    (request, command)
}

#[tokio::test]
async fn command_replay_after_publication_and_eviction_returns_the_same_record_without_a_second_cut(
) {
    use connect_protocol::transitions::OperationState;
    let r = rig();
    let (request, command) = with_command("replay");
    let key = request.key.clone();
    let replay = || r.replacer.command_replay(&key, &command).unwrap();
    assert!(replay().is_none());
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    prepared(&r, "replay").await;
    let live = replay().unwrap();
    let id = live.scope.record.clone();
    let read = |replay| {
        r.replacer
            .replay_record(replay, &key, &command, &id)
            .unwrap()
    };
    assert_eq!(read(&live).state, OperationState::Preparing);
    let plan = ready_and_cut(&r, "replay").await;
    assert_eq!(read(&live).state, OperationState::Committing);
    publish_observation(&r, &plan.attempt);
    eventually("published", || finished(&r, "replay").is_some()).await;
    let complete = read(&live);
    assert_eq!(complete.state, OperationState::Completed);
    assert_eq!(complete.result, Some(serde_json::json!({"generation":2})));
    let writes = r.sink.writes();
    assert_eq!(writes.accepts, 1);
    assert_eq!(writes.externals, 1);
    assert_eq!(writes.finishes, 1);
    assert!(r.replacer.owner().attached("conn-laptop").is_none());
    r.replacer.forget(&o("replay"));
    assert!(r.replacer.find(&key).is_none());
    let cold = replay().unwrap();
    assert_eq!(read(&cold), complete);
    assert!(r
        .replacer
        .replay_record(&cold, &key, &command, "forged")
        .is_err());
    let mut changed = command.clone();
    changed.expected_revision += 1;
    assert_eq!(
        r.replacer
            .replay_record(&cold, &key, &changed, &id)
            .unwrap_err()
            .code,
        "conflict"
    );
    let mut other = key.clone();
    other.keys.tenant += 1;
    assert!(r
        .replacer
        .command_replay(&other, &command)
        .unwrap()
        .is_none());
    assert!(r
        .replacer
        .replay_record(&cold, &other, &command, &id)
        .is_err());
    assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
    assert_eq!(r.sink.writes(), writes);
    r.stop.cancel();
}

#[tokio::test]
async fn cold_unknown_is_never_dispatched_and_interrupted_needs_the_active_original_epoch() {
    use connect_protocol::transitions::OperationState;
    for outcome in [Finish::Unknown, Finish::Interrupted] {
        let r = rig();
        let (request, command) = with_command("recovered");
        let key = &request.key;
        let record = AcceptRecord {
            key: key.clone(),
            command_type: "connection.replace",
            digest: request.digest,
            conversation: request.conversation,
            conversation_k: request.conversation_k,
            session: request.session,
            connection: command.connection_id.clone(),
            expected_revision: Some(command.expected_revision),
            authority: request.authority,
            terminal_reserve: 2,
            expires_at: Some(i64::MAX),
        };
        let Accept::New(handle) = r.sink.accept(&record).unwrap() else {
            panic!("new operation")
        };
        r.sink.finish(&handle, &outcome, &[]).unwrap();
        let writes = r.sink.writes();
        let replay = || r.replacer.command_replay(key, &command).unwrap();
        let cold = replay().unwrap();
        let result = r
            .replacer
            .replay_record(&cold, key, &command, &handle.record_id)
            .unwrap();
        assert_eq!(
            result.state,
            if outcome == Finish::Unknown {
                OperationState::Unknown
            } else {
                OperationState::Failed
            }
        );
        let owner = r.replacer.owner();
        owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
        assert!(owner.project_origin(&c("laptop"), r.slot, "cnv", 7, "idn-alice", 1));
        assert_eq!(replay().is_none(), outcome == Finish::Interrupted);
        let mut changed = command.clone();
        changed.expected_revision += 1;
        let changed_scope = r.replacer.command_replay(key, &changed).unwrap().unwrap();
        assert_eq!(
            r.replacer
                .replay_record(&changed_scope, key, &changed, &handle.record_id)
                .unwrap_err()
                .code,
            "conflict"
        );
        assert!(r.media.cuts.lock().unwrap().is_empty());
        assert_eq!(r.sink.writes(), writes);
        r.stop.cancel();
    }
}

#[path = "replace_command_wire_tests.rs"]
mod wire;

#[tokio::test]
async fn operation_grant_keeps_one_exact_read_and_never_turns_eviction_into_acceptance() {
    use connect_protocol::transitions::OperationState;
    let r = rig();
    let (request, _) = with_command("observe");
    let key = request.key.clone();
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    prepared(&r, "observe").await;
    let observe = || r.replacer.observe_operation(&key).unwrap().unwrap();
    let live = observe();
    let record = &live.scope.record;
    let other = r
        .replacer
        .owner()
        .open(SessionKey {
            tenant: TenantId::new("other").unwrap(),
            session: SessionId::new("ses").unwrap(),
        })
        .unwrap();
    let revision = r.carriers.lock()[&o("observe")]
        .acceptance()
        .unwrap()
        .accepted_revision;
    assert!(!r
        .replacer
        .cancel_record(other, &o("observe"), record, revision));
    assert!(!r
        .replacer
        .cancel_record(r.slot, &o("observe"), "foreign", revision));
    assert!(r
        .replacer
        .observed_record(&live, &key, "foreign", true)
        .is_err());
    assert_eq!(
        r.replacer
            .observed_record(&live, &key, record, false)
            .unwrap()
            .state,
        OperationState::Preparing
    );
    assert_eq!(r.sink.reads.load(Ordering::Relaxed), 0);
    r.replacer
        .observed_record(&live, &key, record, true)
        .unwrap();
    eventually("settled", || finished(&r, "observe").is_some()).await;
    let terminal = r
        .replacer
        .observed_record(&live, &key, record, false)
        .unwrap();
    assert_eq!(terminal.state, OperationState::Cancelled);
    r.replacer.forget(&o("observe"));
    assert!(r
        .replacer
        .observed_record(&live, &key, record, false)
        .is_err());
    assert_eq!(r.sink.reads.load(Ordering::Relaxed), 0);
    let cold = observe();
    assert_eq!(
        r.replacer
            .observed_record(&cold, &key, record, false)
            .unwrap(),
        terminal
    );
    let mut wrong = key.clone();
    wrong.keys.principal += 1;
    assert!(r
        .replacer
        .observed_record(&cold, &wrong, record, true)
        .is_err());
    assert_eq!(r.sink.reads.load(Ordering::Relaxed), 1);
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

/// A browser that asks while its finished move is being saved must still
/// see what the move had reached. An answer without it ends a good call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_status_answer_describes_the_move_until_its_finished_record_does() {
    use connect_protocol::transitions::OperationState;
    let r = rig();
    let (request, _) = with_command("saving");
    let key = request.key.clone();
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    prepared(&r, "saving").await;
    let live = r.replacer.observe_operation(&key).unwrap().unwrap();
    let record = live.scope.record.clone();
    let reported = || r.carriers.lock().reported(&record).map(|_| ());
    let acting = || r.carriers.lock().target(&record).map(|_| ());
    let status = |facts: &dyn Fn() -> Option<()>| {
        let (seen, facts) = r
            .replacer
            .observed_with(&live, &key, &record, facts)
            .unwrap();
        (seen.state, facts)
    };
    assert_eq!(status(&reported), (OperationState::Preparing, Some(())));
    let plan = ready_and_cut(&r, "saving").await;
    r.sink.hold();
    let saving = r.sink.finishing.notified();
    publish_observation(&r, &plan.attempt);
    saving.await;
    // Nothing may act on the move any more, but it can still be described.
    assert_eq!(acting(), None);
    assert_eq!(status(&reported), (OperationState::Committing, Some(())));

    // The record is read while the save is held. The move then finishes
    // before its facts are read, so the answer must be the finished one.
    let finished_between = || {
        r.sink.release();
        let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while reported().is_some() {
            assert!(std::time::Instant::now() < until, "the save never ended");
            std::thread::yield_now();
        }
        reported()
    };
    let answer = tokio::task::block_in_place(|| status(&finished_between));
    assert_eq!(answer, (OperationState::Completed, None));
    r.stop.cancel();
}

#[tokio::test]
async fn cancellation_guard_never_waits_or_signals_a_readmitted_replacement() {
    let r = rig();
    let (request, _) = with_command("cancel-guard");
    let key = request.key.clone();
    let original = o("cancel-guard");
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    prepared(&r, "cancel-guard").await;
    let replacer = Arc::new(r.replacer);
    let live = replacer.observe_operation(&key).unwrap().unwrap();
    let (_, signal) = replacer
        .prepare_cancel(&live, &key, &live.scope.record)
        .unwrap();
    assert!((signal.valid)());

    // Simulate a shard turn or a publication in progress.
    replacer
        .owner()
        .read(r.slot, |_| signal.assert_busy_while_held())
        .unwrap();
    {
        let mut index = r.carriers.lock();
        signal.assert_busy_while_held();
        let entry = index.get_mut(&original).unwrap();
        // The same slot and durable ID can survive an interrupted retry.
        entry.accepted.as_mut().unwrap().accepted_revision += 1;
    }
    assert!(!(signal.valid)());
    signal.publish();
    assert_eq!(replacer.status(r.slot, &original), ReplaceStatus::Preparing);
    assert!(!r.carriers.lock()[&original].cancel_requested);
    assert_eq!(r.sink.reads.load(Ordering::Relaxed), 0);
    r.stop.cancel();
}

#[tokio::test]
async fn command_replay_racing_the_finish_latches_a_single_recovery_hint() {
    use connect_protocol::transitions::OperationState;
    let r = rig();
    let (request, command) = with_command("early-finish");
    let key = request.key.clone();
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    prepared(&r, "early-finish").await;
    let plan = ready_and_cut(&r, "early-finish").await;
    let observation = r.replacer.command_replay(&key, &command).unwrap().unwrap();
    let accepted = r.sink.memory.record(&key).unwrap().accepted;
    let (send, mut notices) = tokio::sync::mpsc::channel(2);
    *r.sink.notices.lock().unwrap() = Some(send);
    r.sink.failing_finishes.store(1, Ordering::Release);
    r.sink.hold();
    publish_observation(&r, &plan.attempt);
    let started = tokio::time::timeout(Duration::from_secs(3), r.sink.finishing.notified()).await;
    let replay = || {
        r.replacer
            .replay_record(&observation, &key, &command, &accepted.record_id)
    };
    let observed = [replay(), replay()];
    r.sink.release();
    started.unwrap();
    for result in observed {
        assert_eq!(result.unwrap().state, OperationState::Committing);
    }
    r.sink.refusal(&r.sink.finish_failed).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), notices.recv())
            .await
            .unwrap(),
        Some((accepted, OperationState::Completed))
    );
    assert_eq!(r.sink.finish_calls.load(Ordering::Acquire), 2);
    assert_eq!(r.sink.writes().accepts, 1);
    assert_eq!(r.sink.writes().finishes, 1);
    assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
    r.stop.cancel();
}

#[tokio::test]
async fn committed_cancel_signal_arriving_after_issue_stops_a_new_switch_plan() {
    cancel_near_replan(false).await;
    cancel_near_replan(true).await;
}

async fn cancel_near_replan(between_plans: bool) {
    let r = rig();
    let (request, _) = with_command("late-cancel");
    let key = request.key.clone();
    let original = o("late-cancel");
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    prepared(&r, "late-cancel").await;
    let replacer = Arc::new(r.replacer);
    let live = replacer.observe_operation(&key).unwrap().unwrap();
    let (target, signal) = replacer
        .prepare_cancel(&live, &key, &live.scope.record)
        .unwrap();
    assert!(target.cancel_requested);
    assert!((signal.valid)());
    // The physical attempt leaves its owner between the write fence and
    // postcommit delivery of the already authorized signal.
    for track in [audio(Direction::Receive), audio(Direction::Send)] {
        replacer.ready(r.slot, &original, &c("phone"), &track);
    }
    eventually("takeover sent", || !r.media.cuts.lock().unwrap().is_empty()).await;
    let attempt = r.media.cuts.lock().unwrap()[0].attempt.clone();
    assert_eq!(
        replacer.status(r.slot, &original),
        ReplaceStatus::Committing
    );
    let mut pending = Some(signal);
    if !between_plans {
        pending.take().unwrap().publish();
        assert!(!r.carriers.lock()[&original].cancel_requested);
    }
    replacer
        .owner()
        .turn(r.slot, |s| {
            assert_eq!(s.issued_cut(&original), Some(&attempt));
            let effects = s
                .complete_cut(
                    &attempt,
                    connect_session_runtime::CutOutcome::Unpublished,
                    3,
                )
                .unwrap();
            assert_eq!(
                s.phase(&original),
                Some(&if between_plans {
                    connect_session_runtime::MovePhase::Preparing
                } else {
                    connect_session_runtime::MovePhase::Cancelled
                })
            );
            ((), effects)
        })
        .unwrap();
    if let Some(signal) = pending {
        assert_eq!(
            replacer.status(r.slot, &original),
            ReplaceStatus::Committing
        );
        signal.publish();
    }
    eventually("unpublished settlement", || r.sink.writes().finishes == 1).await;
    let done = replacer.stored(&key).unwrap().unwrap();
    assert_eq!(done.state, DurableState::Failed);
    assert_eq!(
        done.outcome,
        Some(Finish::Failed {
            problem: connect_media::replace::FinishProblem::NotPublished,
        })
    );
    assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
    r.stop.cancel();
}
