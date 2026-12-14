//! Two legal owner turns can be routed in reverse order. Hold only the
//! first turn's returned effects. All writer calls use the production lane.
use super::*;

async fn next_session_barrier(r: &Rig) {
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
