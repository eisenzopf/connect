//! Two legal owner turns can be routed in reverse order. Hold only the
//! first turn's returned effects. All writer calls use the production lane.
use super::*;

pub(super) async fn next_session_barrier(r: &Rig) {
    let mut other = grant();
    other.session.session = SessionId::new("marker").unwrap();
    let slot = r
        .replacer
        .owner()
        .project_attach(
            other.session.clone(),
            c("marker-source"),
            p("alice"),
            1,
            "cnv",
            1,
        )
        .unwrap();
    let mut marker = submit("barrier", 60_000);
    marker.old = c("marker-source");
    marker.new = c("marker-target");
    marker.session = "marker".into();
    r.replacer.submit(slot, &other, marker).unwrap();
    // Observing the following admission proves the ordered lane consumed
    // the earlier cancellation. This uses no timeout or sleep for ordering.
    r.replacer.accepted(slot, &o("barrier")).await.unwrap();
}

#[tokio::test]
async fn settlement_routed_before_the_original_intent_stays_with_the_record() {
    for failure in [
        None,
        Some(DurableError::Unknown),
        Some(DurableError::Refused),
    ] {
        let r = rig();
        let owner = r.replacer.owner();
        let request = submit("inverted", 60_000);
        let key = request.key.clone();
        let (original, request) = r
            .replacer
            .reserve_command(r.slot, &grant(), request)
            .unwrap();
        let effects = owner
            .runtime
            .turn(r.slot, owner.now(), |s| {
                s.admit_replacement(request.unwrap())
            })
            .unwrap()
            .unwrap();
        let connect_session_runtime::AdmitOutcome::Accepted(effects) = effects else {
            panic!("fresh original")
        };
        assert_eq!(
            effects
                .iter()
                .filter(|e| matches!(e, Effect::RecordIntent { .. }))
                .count(),
            1
        );
        owner.cancel(r.slot, &original).unwrap().unwrap();
        next_session_barrier(&r).await;
        assert_eq!(
            r.replacer.receipt_state_for_test(r.slot, &original),
            Some(ReceiptState::Cancelled)
        );
        assert_eq!(r.replacer.stored(&key).unwrap(), None);
        let retained = owner.settlement_pending(r.slot, &original);
        if failure == Some(DurableError::Unknown) {
            // Also force the Session to release its slot before the older
            // effect arrives. The journal still owes this exact settlement.
            owner.close(r.slot).unwrap();
            let replacement = owner
                .project_attach(grant().session, c("laptop"), p("alice"), 1, "cnv", 1)
                .unwrap();
            assert_ne!(replacement, r.slot);
            assert!(!owner.settlement_pending(replacement, &original));
        }
        if let Some(error) = failure {
            r.sink.memory.fail_next(error);
        }
        connect_session_runtime::route(&owner.lanes, r.slot, effects);
        if failure == Some(DurableError::Unknown) {
            // The retained cancellation is itself the only recovery event.
            r.sink.refusal(&r.sink.reservation_failed).await;
        }
        eventually("delayed accept received", || {
            r.carriers.lock()[&original].accept_settled
        })
        .await;
        assert!(
            retained,
            "the writer dropped the earlier terminal ticket before its RecordIntent"
        );
        eventually("terminal ticket released", || {
            !owner.settlement_pending(r.slot, &original)
        })
        .await;
        assert!(!r
            .media
            .effects
            .lock()
            .unwrap()
            .iter()
            .any(|effect| matches!(effect,Effect::Prepare{original:id,..} if *id==original)));
        assert!(r.media.cuts.lock().unwrap().is_empty());
        if failure == Some(DurableError::Refused) {
            assert!(r.replacer.stored(&key).unwrap().is_none());
            assert_eq!(
                r.sink.writes(),
                Writes {
                    accepts: 1,
                    ..Writes::default()
                }
            );
        } else {
            let done = r.replacer.stored(&key).unwrap().unwrap();
            assert_eq!(done.state, DurableState::Cancelled);
            assert_eq!(done.outcome, Some(Finish::Cancelled));
            assert_eq!(
                r.sink.writes(),
                Writes {
                    accepts: 2,
                    externals: 0,
                    finishes: 1,
                    journal_entries: 2
                }
            );
        }
        r.stop.cancel();
    }
}

#[tokio::test]
async fn an_exact_replay_wakes_the_parked_finish_without_repeating_the_cut() {
    let r = rig();
    let request = submit("parked", 60_000);
    r.replacer
        .submit(r.slot, &grant(), request.clone())
        .unwrap();
    prepared(&r, "parked").await;
    let plan = ready_and_cut(&r, "parked").await;
    let accepted = r.sink.memory.record(&request.key).unwrap().accepted;
    r.sink.failing_finishes.store(1, Ordering::Release);
    publish_observation(&r, &plan.attempt);
    r.sink.refusal(&r.sink.finish_failed).await;
    // Prove the ordered lane has parked the finish without receiving
    // a writer recovery signal. A read or unrelated callback cannot retry.
    next_session_barrier(&r).await;
    let id = o("parked");
    assert!(r.replacer.owner().settlement_pending(r.slot, &id));
    assert_eq!(r.replacer.status(r.slot, &id), ReplaceStatus::Committing);
    let mut changed = request.clone();
    changed.digest.push('x');
    assert_eq!(
        r.replacer.submit(r.slot, &grant(), changed),
        Err(ReplaceRefusal::Conflict)
    );
    assert_eq!(
        r.carriers.finish(&id, Finish::Cancelled),
        DurableOutcome::Deferred
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::time::resume();
    assert_eq!(r.sink.finish_calls.load(Ordering::Acquire), 1);
    assert_eq!(r.sink.writes().finishes, 0);
    let (send, mut notices) = tokio::sync::mpsc::channel(4);
    *r.sink.notices.lock().unwrap() = Some(send);
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    let received = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (receipt, state) = notices.recv().await.unwrap();
            if receipt == accepted {
                return state;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        received,
        connect_protocol::transitions::OperationState::Completed
    );
    assert_eq!(r.sink.finish_calls.load(Ordering::Acquire), 2);
    assert_eq!(r.sink.writes().finishes, 1);
    assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
    assert!(!r.replacer.owner().settlement_pending(r.slot, &id));
    r.stop.cancel();
}
