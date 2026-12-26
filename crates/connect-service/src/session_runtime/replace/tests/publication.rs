use super::*;

const STOPPED: &str = r#"{"activation_state":"stopped","readiness":null,"physical_readiness":{"stream_revision":2,"streams":["audio"],"participant_revision":2}}"#;

#[tokio::test]
async fn a_lost_private_projection_preserves_the_issued_cut_until_the_exact_target_stops() {
    use connect_session_runtime::AttachmentState;
    let r = rig();
    let operation = "lost-private-projection";
    r.replacer
        .submit(r.slot, &grant(), submit(operation, 60_000))
        .unwrap();
    prepared(&r, operation).await;
    let plan = ready_and_cut(&r, operation).await;
    let (send, mut notices) = tokio::sync::mpsc::channel(2);
    *r.sink.notices.lock().unwrap() = Some(send);
    assert_eq!(
        r.replacer.publish_while_current(
            r.slot,
            &plan.attempt,
            r#"{"activation_state":"ready"}"#.into(),
            || false,
            |_| panic!("lost custody cannot project a Ready successor"),
        ),
        ProjectionResult::CustodyLost
    );
    let stopped = STOPPED;
    let mut stale = plan.clone();
    stale.attempt.sequence += 1;
    for (attempt, target) in [(&stale, "phone"), (&plan, "bob")] {
        assert!(!r.replacer.stopped_publication(
            r.slot,
            attempt,
            &c(target),
            stopped.into(),
            |_| panic!("foreign retirement reached projection")
        ));
    }
    let owner = r.replacer.owner();
    owner
        .read(r.slot, |s| {
            assert!(s.owns_cut(&plan));
            assert_eq!(s.work().publications, 0);
            assert!(matches!(&s.attachment(&c("phone")).unwrap().state,
            AttachmentState::Candidate(id) if id == &plan.attempt.original));
        })
        .unwrap();
    assert_eq!(r.sink.writes().finishes, 0);
    assert!(notices.try_recv().is_err());
    assert!(r
        .replacer
        .stopped_publication(r.slot, &plan, &c("phone"), stopped.into(), |s| {
            assert_eq!(s.work().publications, 1);
            for id in ["laptop", "phone"] {
                assert!(matches!(
                    s.attachment(&c(id)).unwrap().state,
                    AttachmentState::Retired
                ));
            }
            assert!(s.attachment(&c("bob")).unwrap().sends);
            assert!(s
                .edges()
                .all(|e| e.source != c("phone") && e.receiver != c("phone")));
            true
        }));
    let (_, state) = tokio::time::timeout(Duration::from_secs(2), notices.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        state,
        connect_protocol::transitions::OperationState::Completed
    );
    let record = finished(&r, operation).unwrap();
    assert_eq!(
        record.outcome,
        Some(Finish::Completed {
            result_json: stopped.into()
        })
    );
    assert_eq!(record.attempts.len(), 1);
    assert!(!r.replacer.stopped_publication(
        r.slot,
        &plan,
        &c("phone"),
        stopped.into(),
        |_| panic!("the original cannot be retired a second time")
    ));
    assert_eq!(r.sink.writes().finishes, 1);
    assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
    r.stop.cancel();
}

#[tokio::test]
async fn expired_target_at_the_issued_cut_can_only_complete_a_witnessed_stopped_history() {
    use connect_protocol::transitions::OperationState;
    use connect_session_runtime::AttachmentState;
    for stopped in [true, false] {
        let r = rig();
        let operation = "expired-during-cut";
        r.replacer
            .submit(r.slot, &grant(), submit(operation, 60_000))
            .unwrap();
        prepared(&r, operation).await;
        let plan = ready_and_cut(&r, operation).await;
        let owner = r.replacer.owner();
        owner
            .turn(r.slot, |s| {
                assert!(s.owns_cut(&plan));
                s.lease(&c("phone"), 0);
                ((), Vec::new())
            })
            .unwrap();
        let (send, mut notices) = tokio::sync::mpsc::channel(2);
        *r.sink.notices.lock().unwrap() = Some(send);
        let ready = r#"{"activation_state":"ready"}"#;
        assert!(!r.replacer.stopped_publication(
            r.slot,
            &plan,
            &c("phone"),
            ready.into(),
            |_| panic!("a live result is not proof of retirement")
        ));
        if stopped {
            assert!(r.replacer.stopped_publication(
                r.slot,
                &plan,
                &c("phone"),
                STOPPED.into(),
                |s| {
                    assert_eq!(
                        s.receipt(&plan.attempt.original).unwrap().state,
                        ReceiptState::Revoked
                    );
                    assert_eq!(
                        s.attachment(&c("phone")).unwrap().state,
                        AttachmentState::Retired
                    );
                    true
                }
            ));
        } else {
            assert_eq!(
                r.replacer.publish_while_current(
                    r.slot,
                    &plan.attempt,
                    ready.into(),
                    || true,
                    |_| panic!("a revoked cut must not stage a live projection"),
                ),
                ProjectionResult::AppliedWithoutSeal
            );
        }
        let (_, notice) = tokio::time::timeout(Duration::from_secs(2), notices.recv())
            .await
            .unwrap()
            .unwrap();
        let record = finished(&r, operation).unwrap();
        if stopped {
            assert_eq!(notice, OperationState::Completed);
            assert_eq!(
                record.outcome,
                Some(Finish::Completed {
                    result_json: STOPPED.into()
                })
            );
        } else {
            assert_eq!(notice, OperationState::Failed);
            assert_eq!(
                record.outcome,
                Some(Finish::Failed {
                    problem: connect_media::replace::FinishProblem::CredentialRevoked,
                })
            );
        }
        owner
            .read(r.slot, |s| {
                assert!(!s.owns_cut(&plan));
                assert_eq!(s.work().publications, 1);
                assert!(s.attachment(&c("bob")).unwrap().sends);
                assert!(!s.attachment(&c("phone")).unwrap().sends);
                assert!(s
                    .edges()
                    .all(|e| e.source != c("phone") && e.receiver != c("phone")));
            })
            .unwrap();
        assert_eq!(record.attempts.len(), 1);
        assert_eq!(r.sink.writes().finishes, 1);
        assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
        r.stop.cancel();
    }
}

#[tokio::test]
async fn end_joins_only_the_issued_target_after_stopped_or_unobserved_publication() {
    use connect_protocol::transitions::OperationState;
    use connect_session_runtime::AttachmentState;
    for stopped in [true, false] {
        let r = rig();
        let operation = "end-during-publication";
        r.replacer
            .submit(r.slot, &grant(), submit(operation, 60_000))
            .unwrap();
        prepared(&r, operation).await;
        let plan = ready_and_cut(&r, operation).await;
        let owner = r.replacer.owner();
        let (send, mut notices) = tokio::sync::mpsc::channel(2);
        *r.sink.notices.lock().unwrap() = Some(send);
        // fence_and_join calls Session::end and installs the real waiter
        // in that same turn. Every attachment now looks retired.
        let release = owner.fence_and_join(r.slot, "cnv").unwrap();
        let mut stale = plan.clone();
        stale.attempt.sequence += 1;
        for (attempt, target) in [(&stale, "phone"), (&plan, "laptop"), (&plan, "bob")] {
            assert!(!r.replacer.stopped_publication(
                r.slot,
                attempt,
                &c(target),
                STOPPED.into(),
                |_| panic!("foreign retirement reached projection after End")
            ));
            r.replacer
                .unobserved_publication(r.slot, attempt, &c(target));
        }
        owner
            .read(r.slot, |s| {
                assert!(s.fenced_for_end() && !s.can_release());
                assert!(s.owns_cut(&plan));
                assert_eq!(s.work().publications, 0);
                assert_eq!(s.edges().count(), 0);
                for id in ["phone", "laptop", "bob"] {
                    assert_eq!(
                        s.attachment(&c(id)).unwrap().state,
                        AttachmentState::Retired
                    );
                }
            })
            .unwrap();
        assert!(notices.try_recv().is_err());
        if stopped {
            assert!(r.replacer.stopped_publication(
                r.slot,
                &plan,
                &c("phone"),
                STOPPED.into(),
                |s| {
                    assert!(s.can_release());
                    assert_eq!(s.work().publications, 1);
                    assert_eq!(s.edges().count(), 0);
                    assert_eq!(
                        s.receipt(&plan.attempt.original).unwrap().state,
                        ReceiptState::Revoked
                    );
                    true
                }
            ));
        } else {
            r.replacer
                .unobserved_publication(r.slot, &plan, &c("phone"));
        }
        tokio::time::timeout(Duration::from_secs(2), release.joined())
            .await
            .unwrap()
            .unwrap();
        assert!(owner.read(r.slot, |_| ()).is_err());
        r.replacer
            .unobserved_publication(r.slot, &plan, &c("phone"));
        assert!(!r.replacer.stopped_publication(
            r.slot,
            &plan,
            &c("phone"),
            STOPPED.into(),
            |_| panic!("replay reached the released slot")
        ));
        let (_, state) = tokio::time::timeout(Duration::from_secs(2), notices.recv())
            .await
            .unwrap()
            .unwrap();
        let record = finished(&r, operation).unwrap();
        if stopped {
            assert_eq!(state, OperationState::Completed);
            assert_eq!(
                record.outcome,
                Some(Finish::Completed {
                    result_json: STOPPED.into()
                })
            );
        } else {
            assert_eq!(state, OperationState::Failed);
            assert_eq!(
                record.outcome,
                Some(Finish::Failed {
                    problem: connect_media::replace::FinishProblem::CredentialRevoked,
                })
            );
        }
        assert!(notices.try_recv().is_err());
        assert_eq!(r.sink.writes().finishes, 1);
        assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
        r.stop.cancel();
    }
}

#[tokio::test]
async fn a_lost_installation_fences_only_the_published_candidate_and_never_resends() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("lost-install", 60_000))
        .unwrap();
    prepared(&r, "lost-install").await;
    let plan = ready_and_cut(&r, "lost-install").await;
    let mut stale = plan.clone();
    stale.attempt.sequence += 1;
    r.replacer
        .unobserved_publication(r.slot, &stale, &c("phone"));
    r.replacer.unobserved_publication(r.slot, &plan, &c("bob"));
    let owner = r.replacer.owner();
    owner
        .read(r.slot, |session| {
            assert!(session.owns_cut(&plan));
            assert!(session.attachment(&c("laptop")).unwrap().sends);
        })
        .unwrap();
    let (send, mut notices) = tokio::sync::mpsc::channel(2);
    *r.sink.notices.lock().unwrap() = Some(send);
    r.replacer
        .unobserved_publication(r.slot, &plan, &c("phone"));
    r.replacer
        .unobserved_publication(r.slot, &plan, &c("phone"));
    let (_, state) = tokio::time::timeout(Duration::from_secs(2), notices.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        state,
        connect_protocol::transitions::OperationState::Unknown
    );
    owner
        .read(r.slot, |session| {
            assert!(!session.owns_cut(&plan));
            assert_eq!(session.work().publications, 1);
            assert!(session.attachment(&c("bob")).unwrap().sends);
            assert!(session
                .edges()
                .all(|e| e.source != c("phone") && e.receiver != c("phone")));
        })
        .unwrap();
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn published_without_an_observed_result_is_never_completed() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("missing", 60_000))
        .unwrap();
    prepared(&r, "missing").await;
    let plan = ready_and_cut(&r, "missing").await;
    let original = r
        .sink
        .memory
        .record(&submit("missing", 0).key)
        .unwrap()
        .accepted;
    let (send, mut notices) = tokio::sync::mpsc::channel(2);
    *r.sink.notices.lock().unwrap() = Some(send);
    r.sink.hold();
    r.replacer
        .complete_cut(r.slot, &plan.attempt, CutOutcome::Published);
    tokio::time::timeout(Duration::from_secs(2), r.sink.finishing.notified())
        .await
        .unwrap();
    assert!(
        notices.try_recv().is_err(),
        "no notice before durable settlement"
    );
    r.sink.release();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), notices.recv())
            .await
            .unwrap(),
        Some((
            original,
            connect_protocol::transitions::OperationState::Unknown
        ))
    );
    let record = finished(&r, "missing").unwrap();
    assert_eq!(record.state, DurableState::Unknown);
    assert_eq!(record.outcome, Some(Finish::Unknown));
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn success_writes_accept_one_committing_attempt_and_one_finish() {
    use connect_protocol::transitions::OperationState;
    let r = rig();
    let (send, mut notices) = tokio::sync::mpsc::channel(4);
    *r.sink.notices.lock().unwrap() = Some(send);
    let key = submit("op-ok", 0).key;
    let status = r
        .replacer
        .submit(r.slot, &grant(), submit("op-ok", 60_000))
        .unwrap();
    assert!(matches!(
        status,
        ReplaceStatus::Accepted | ReplaceStatus::Preparing
    ));
    let prepared_notice = tokio::time::timeout(Duration::from_secs(2), notices.recv())
        .await
        .unwrap();
    let original = r.sink.memory.record(&key).unwrap().accepted;
    assert_eq!(
        prepared_notice,
        Some((original.clone(), OperationState::Preparing))
    );
    prepared(&r, "op-ok").await;
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            ..Default::default()
        },
        "preparation writes nothing"
    );
    let plan = ready_and_cut(&r, "op-ok").await;
    // The attempt is recorded before the takeover reached the adapter.
    assert_eq!(
        notices.try_recv().unwrap(),
        (original.clone(), OperationState::Committing)
    );
    assert_eq!(
        r.sink.memory.record(&key).unwrap().state,
        DurableState::Committing
    );
    r.sink.hold();
    publish_observation(&r, &plan.attempt);
    // Published in memory, but not reported done before the finish commits.
    tokio::time::timeout(Duration::from_secs(2), r.sink.finishing.notified())
        .await
        .unwrap();
    assert!(notices.try_recv().is_err());
    assert_eq!(
        r.replacer.status(r.slot, &o("op-ok")),
        ReplaceStatus::Committing
    );
    r.sink.release();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), notices.recv())
            .await
            .unwrap(),
        Some((original, OperationState::Completed)),
    );
    let done = finished(&r, "op-ok").unwrap();
    assert_eq!(done.state, DurableState::Completed);
    assert_eq!(
        done.outcome,
        Some(Finish::Completed {
            result_json: r#"{"generation":2}"#.into()
        })
    );
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 1,
            finishes: 1,
            journal_entries: 2
        }
    );
    // The old attachment was retired in memory, never journalled.
    let retired = r
        .replacer
        .owner()
        .read(r.slot, |s| {
            s.attachment(&c("laptop")).map(|a| a.state.clone())
        })
        .unwrap();
    assert_eq!(
        retired,
        Some(connect_session_runtime::AttachmentState::Retired)
    );
    r.stop.cancel();
}

#[tokio::test]
async fn refused_without_permission_writes_nothing() {
    let r = rig();
    let mut g = grant();
    g.may_replace = false;
    assert_eq!(
        r.replacer.submit(r.slot, &g, submit("op-no", 60_000)),
        Err(ReplaceRefusal::Forbidden)
    );
    let mut g = grant();
    g.target_identity = "idn-mallory".into();
    assert_eq!(
        r.replacer.submit(r.slot, &g, submit("op-no", 60_000)),
        Err(ReplaceRefusal::Forbidden)
    );
    assert_eq!(r.sink.writes(), Writes::default());
    r.stop.cancel();
}

#[tokio::test]
async fn target_lost_before_the_switch_finishes_failed_without_an_attempt() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-lost", 60_000))
        .unwrap();
    prepared(&r, "op-lost").await;
    r.replacer.target_lost(r.slot, &c("phone"));
    eventually("finish", || finished(&r, "op-lost").is_some()).await;
    let done = finished(&r, "op-lost").unwrap();
    assert!(
        matches!(done.state, DurableState::Failed | DurableState::Cancelled),
        "{done:?}"
    );
    assert_eq!(r.sink.writes().externals, 0);
    assert_eq!(r.sink.writes().finishes, 1);
    assert!(r.media.cuts.lock().unwrap().is_empty());
    let laptop = r
        .replacer
        .owner()
        .read(r.slot, |s| {
            s.attachment(&c("laptop")).map(|a| a.state.clone())
        })
        .unwrap();
    assert_eq!(
        laptop,
        Some(connect_session_runtime::AttachmentState::Active)
    );
    r.stop.cancel();
}

#[tokio::test]
async fn target_lost_after_the_switch_keeps_the_completed_finish() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-late", 60_000))
        .unwrap();
    prepared(&r, "op-late").await;
    let plan = ready_and_cut(&r, "op-late").await;
    publish_observation(&r, &plan.attempt);
    eventually("finish", || finished(&r, "op-late").is_some()).await;
    r.replacer.target_lost(r.slot, &c("phone"));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        finished(&r, "op-late").unwrap().state,
        DurableState::Completed
    );
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn retry_with_the_same_operation_is_one_replace_and_another_intent_conflicts() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-retry", 60_000))
        .unwrap();
    prepared(&r, "op-retry").await;
    r.replacer
        .submit(r.slot, &grant(), submit("op-retry", 60_000))
        .unwrap();
    let mut other = submit("op-retry", 60_000);
    other.digest = "another".into();
    assert_eq!(
        r.replacer.submit(r.slot, &grant(), other),
        Err(ReplaceRefusal::Conflict)
    );
    let plan = ready_and_cut(&r, "op-retry").await;
    publish_observation(&r, &plan.attempt);
    eventually("finish", || finished(&r, "op-retry").is_some()).await;
    // A lost result: the same submission returns the same finish, no new cut.
    let again = r
        .replacer
        .submit(r.slot, &grant(), submit("op-retry", 60_000))
        .unwrap();
    assert_eq!(
        again,
        ReplaceStatus::Finished(finished(&r, "op-retry").unwrap())
    );
    assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 1,
            finishes: 1,
            journal_entries: 2
        }
    );
    r.stop.cancel();
}

#[tokio::test]
async fn a_deadline_finishes_failed_expired() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-slow", 30))
        .unwrap();
    eventually("finish", || finished(&r, "op-slow").is_some()).await;
    let done = finished(&r, "op-slow").unwrap();
    assert_eq!(done.state, DurableState::Failed);
    assert_eq!(
        done.outcome,
        Some(Finish::Failed {
            problem: connect_media::replace::FinishProblem::Expired
        })
    );
    r.stop.cancel();
}

#[tokio::test]
async fn revocation_seen_by_the_fresh_check_stops_the_switch() {
    let r = rig();
    let mut g = grant();
    g.revocable_elsewhere = true;
    r.replacer
        .submit(r.slot, &g, submit("op-revoked", 60_000))
        .unwrap();
    prepared(&r, "op-revoked").await;
    r.fresh.0.store(false, Ordering::Release);
    for track in [audio(Direction::Receive), audio(Direction::Send)] {
        r.replacer
            .ready(r.slot, &o("op-revoked"), &c("phone"), &track);
    }
    eventually("finish", || finished(&r, "op-revoked").is_some()).await;
    let done = finished(&r, "op-revoked").unwrap();
    assert_ne!(done.state, DurableState::Completed, "{done:?}");
    assert!(r.media.cuts.lock().unwrap().is_empty(), "takeover sent");
    assert_eq!(r.sink.writes().externals, 0);
    r.stop.cancel();
}

#[tokio::test]
async fn a_command_already_finished_durably_answers_from_its_record() {
    let r = rig();
    // As after a restart: the durable store holds the finished command.
    let record = AcceptRecord {
        key: submit("op-old", 0).key,
        command_type: "connection.replace",
        digest: "digest-op-old".into(),
        conversation: "cnv".into(),
        conversation_k: 7,
        authority: None,
        session: "ses".into(),
        connection: Some("conn-1".to_owned()),
        expected_revision: Some(7),
        terminal_reserve: 1,
        expires_at: None,
    };
    let Accept::New(accepted) = r.sink.accept(&record).unwrap() else {
        panic!()
    };
    r.sink.finish(&accepted, &Finish::Unknown, &[]).unwrap();
    r.replacer
        .submit(r.slot, &grant(), submit("op-old", 60_000))
        .unwrap();
    eventually("replayed", || finished(&r, "op-old").is_some()).await;
    assert_eq!(finished(&r, "op-old").unwrap().state, DurableState::Unknown);
    assert!(r.media.cuts.lock().unwrap().is_empty());
    assert!(!r
        .media
        .effects
        .lock()
        .unwrap()
        .iter()
        .any(|e| matches!(e, Effect::Prepare { .. })));
    r.stop.cancel();
}

#[tokio::test]
async fn a_stale_adapter_callback_cannot_end_a_second_takeover() {
    let r = rig();
    let submit = submit("op-retry", 60_000);
    let key = submit.key.clone();
    r.replacer.submit(r.slot, &grant(), submit).unwrap();
    prepared(&r, "op-retry").await;
    let first = ready_and_cut(&r, "op-retry").await;
    r.replacer
        .complete_cut(r.slot, &first.attempt, CutOutcome::Unpublished);

    // A dependency has changed. Request a fresh attempt for the same original.
    let owner = r.replacer.owner();
    let next = owner
        .turn(r.slot, |s| {
            (
                s.begin_cut(&first.attempt.original, owner.now()).unwrap(),
                Vec::new(),
            )
        })
        .unwrap();
    assert_ne!(first.attempt, next.attempt);
    r.carriers.cut(r.slot, next.clone());
    eventually("second takeover sent", || {
        r.media.cuts.lock().unwrap().len() == 2
    })
    .await;
    let attempts = r.sink.memory.record(&key).unwrap().attempts;
    assert_eq!(attempts.len(), 2);
    assert_ne!(attempts[0].id, attempts[1].id);
    assert_ne!(attempts[0].idempotency_key, attempts[1].idempotency_key);
    for outcome in [
        CutOutcome::Unpublished,
        CutOutcome::Uncertain,
        CutOutcome::Published,
    ] {
        r.replacer.complete_cut(r.slot, &first.attempt, outcome);
        assert_eq!(
            owner
                .read(r.slot, |s| s.issued_cut(&first.attempt.original).cloned())
                .unwrap(),
            Some(next.attempt.clone())
        );
    }
    assert!(!r.replacer.published(
        r.slot,
        &first.attempt,
        r#"{"generation":99}"#.into(),
        |_| panic!("stale cut attempted to seal the current route"),
    ));
    publish_observation(&r, &next.attempt);
    eventually("finish retry", || finished(&r, "op-retry").is_some()).await;
    assert_eq!(
        r.sink.memory.record(&key).unwrap().state,
        DurableState::Completed
    );
    r.stop.cancel();
}
