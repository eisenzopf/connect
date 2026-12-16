//! Exercise only local call state, the ordered writer and the Session owner.
use super::*;
use connect_media::replace::{telephone::Durable, Begun};

async fn allocated() -> (Rig, Registration, CancellationToken) {
    let (r, stamp, stop) = registered().await;
    r.carriers.report(
        stamp.slot,
        vec![MediaEffect::Prepared {
            original: stamp.original.as_str().to_owned(),
        }],
    );
    prepared(&r, "phone-1").await;
    (r, stamp, stop)
}

fn dial(r: &Rig, stamp: &Registration) -> Durable {
    Durable::BeginDial {
        revision: r.carriers.snapshot(Some(&stamp.original)).revision,
        call_id: "local-dormant-dialog".into(),
    }
}

#[tokio::test]
async fn exactly_one_registered_dial_and_the_issued_cut_reach_the_journal() {
    let (r, stamp, _) = allocated().await;
    let request = dial(&r, &stamp);
    // The generic media queue cannot impersonate the registered call.
    assert!(r
        .carriers
        .record_durable(&request.effect(stamp.original.as_str()))
        .is_err());
    let wrong = Registration {
        generation: stamp.generation + 1,
        ..stamp.clone()
    };
    assert!(r.replacer.telephone_begin(&wrong, &request).await.is_none());
    assert_eq!(r.sink.writes().externals, 0);
    let (begun, confirmed) = r.replacer.telephone_begin(&stamp, &request).await.unwrap();
    assert!(
        confirmed && matches!(begun,Begun::Dial{call_id,..} if call_id=="local-dormant-dialog")
    );
    assert!(r.replacer.telephone_begin(&stamp, &request).await.is_none());
    assert_eq!(r.sink.writes().externals, 1);

    let plan = ready_and_cut(&r, "phone-1").await;
    assert_eq!(r.sink.writes().externals, 1, "no generic takeover");
    let revision = r.carriers.snapshot(Some(&stamp.original)).revision;
    let wrong = CutAttempt {
        sequence: plan.attempt.sequence + 1,
        ..plan.attempt.clone()
    };
    let begin_cut = |attempt| Durable::BeginCut { attempt, revision };
    assert!(r
        .replacer
        .telephone_begin(&stamp, &begin_cut(wrong))
        .await
        .is_none());
    let cut = begin_cut(plan.attempt.clone());
    let (begun, confirmed) = r.replacer.telephone_begin(&stamp, &cut).await.unwrap();
    assert!(confirmed && matches!(begun,Begun::Cut{attempt,..} if attempt==plan.attempt));
    assert!(r.replacer.telephone_begin(&stamp, &cut).await.is_none());
    let held = r.sink.memory.record(&stamp.accepted.key).unwrap();
    assert_eq!(held.accepted, stamp.accepted);
    assert_eq!(held.attempts.len(), 2);
    assert_eq!(held.attempts[0].provider, "sip-invite");
    assert_eq!(held.attempts[1].provider, "telephone-cut");
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 2,
            ..Default::default()
        }
    );
    r.replacer
        .complete_cut(stamp.slot, &plan.attempt, CutOutcome::Uncertain);
    assert!(r.carriers.telephone_done(&stamp, Physical::Uncertain));
    eventually("ambiguous cut stored", || finished(&r, "phone-1").is_some()).await;
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Unknown
    );
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn a_failed_begin_never_authorizes_or_retries_a_dial() {
    let (r, stamp, _) = allocated().await;
    r.sink.memory.fail_next(DurableError::Unknown);
    let request = dial(&r, &stamp);
    assert!(
        !r.replacer
            .telephone_begin(&stamp, &request)
            .await
            .unwrap()
            .1
    );
    assert!(r.replacer.telephone_begin(&stamp, &request).await.is_none());
    assert_eq!(r.sink.begin_calls.load(Ordering::Acquire), 1);
    assert_eq!(r.sink.writes().externals, 0);
    assert!(r.carriers.telephone_done(&stamp, Physical::Gone));
    r.replacer.cancel(stamp.slot, &stamp.original);
    eventually("dormant cleanup", || finished(&r, "phone-1").is_some()).await;
    r.stop.cancel();
}

#[tokio::test]
async fn cancellation_during_a_held_begin_joins_the_original_and_never_grants_dispatch() {
    let (r, stamp, stop) = allocated().await;
    let request = dial(&r, &stamp);
    r.sink.hold();
    r.sink.hold_begins.store(true, Ordering::Release);
    struct Release<'a>(&'a Sink);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let release = Release(&r.sink);
    let (answer, ()) = tokio::join!(r.replacer.telephone_begin(&stamp, &request), async {
        eventually("begin held", || {
            r.sink.begin_calls.load(Ordering::Acquire) == 1
        })
        .await;
        assert_eq!(r.sink.writes().externals, 0);
        r.replacer.cancel(stamp.slot, &stamp.original);
        eventually("decision parked", || stop.is_cancelled()).await;
        assert!(!r.carriers.telephone_done(&stamp, Physical::Gone));
        assert!(r
            .replacer
            .owner()
            .settlement_pending(stamp.slot, &stamp.original));
        assert_eq!(r.sink.writes().finishes, 0);
        drop(release);
    });
    assert!(!answer.unwrap().1);
    assert!(r.carriers.telephone_done(&stamp, Physical::Gone));
    eventually("settlement", || finished(&r, "phone-1").is_some()).await;
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Cancelled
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
    r.stop.cancel();
}

#[tokio::test]
async fn a_deadline_after_dial_needs_confirmed_cleanup_for_expiry() {
    for (proof, expected) in [
        (Physical::Gone, Finish::ExpiredAfterTeardown),
        (Physical::Uncertain, Finish::Unknown),
    ] {
        let (r, stamp, stop) = allocated().await;
        let request = dial(&r, &stamp);
        assert!(
            r.replacer
                .telephone_begin(&stamp, &request)
                .await
                .unwrap()
                .1
        );
        r.replacer
            .owner()
            .turn(r.slot, |s| {
                (
                    (),
                    s.expire(
                        &stamp.original,
                        connect_session_runtime::TimerKind::Preparation,
                        u64::MAX,
                    ),
                )
            })
            .unwrap();
        eventually("deadline parked", || stop.is_cancelled()).await;
        assert_eq!(r.sink.writes().finishes, 0);
        assert!(r.carriers.telephone_done(&stamp, proof));
        eventually("expiry persisted", || finished(&r, "phone-1").is_some()).await;
        assert_eq!(finished(&r, "phone-1").unwrap().outcome, Some(expected));
        r.stop.cancel();
    }
}

#[tokio::test]
async fn a_dropped_call_cannot_strand_the_pending_begin_or_claim_cleanup() {
    let (r, stamp, stop) = allocated().await;
    let request = dial(&r, &stamp);
    r.sink.hold();
    r.sink.hold_begins.store(true, Ordering::Release);
    struct Release<'a>(&'a Sink);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let release = Release(&r.sink);
    let mut started = Box::pin(r.replacer.telephone_begin(&stamp, &request));
    tokio::select! {
        _=&mut started=>panic!("held begin returned early"),
        _=eventually("begin held",||r.sink.begin_calls.load(Ordering::Acquire)==1)=>{}
    }
    drop(started);
    r.replacer.cancel(stamp.slot, &stamp.original);
    eventually("decision parked", || stop.is_cancelled()).await;
    assert!(r.carriers.telephone_done(&stamp, Physical::Uncertain));
    assert!(!r.carriers.telephone_done(&stamp, Physical::Gone));
    assert_eq!(r.sink.writes().finishes, 0);
    assert!(r
        .replacer
        .owner()
        .settlement_pending(stamp.slot, &stamp.original));
    drop(release);
    eventually("dropped control settled", || {
        finished(&r, "phone-1").is_some()
    })
    .await;
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Unknown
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
    r.stop.cancel();
}

#[tokio::test]
async fn loss_of_both_the_unstarted_queue_item_and_its_waiter_cannot_strand_cleanup() {
    let (r, stamp, stop) = allocated().await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    assert!(r.carriers.lane.set(tx).is_ok());
    let request = dial(&r, &stamp);
    let mut started = Box::pin(r.replacer.telephone_begin(&stamp, &request));
    let job = tokio::select! {
        _ = &mut started=>panic!("journal has not run"),
        job=rx.recv()=>job.unwrap(),
    };
    drop(started);
    r.replacer.cancel(stamp.slot, &stamp.original);
    eventually("decision parked", || stop.is_cancelled()).await;
    assert!(r.carriers.telephone_done(&stamp, Physical::Uncertain));
    assert!(r
        .replacer
        .owner()
        .settlement_pending(stamp.slot, &stamp.original));
    assert_eq!(r.sink.writes().finishes, 0);
    drop(job);
    eventually("queue loss recovered", || finished(&r, "phone-1").is_some()).await;
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Unknown
    );
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 0,
            finishes: 1,
            journal_entries: 2
        }
    );
    r.stop.cancel();
}

#[path = "telephone_handoff.rs"]
mod handoff;

#[tokio::test]
async fn earlier_dial_acknowledgement_cannot_release_a_later_media_revision() {
    let (r, stamp, _) = allocated().await;
    let request = dial(&r, &stamp);
    r.sink.hold();
    r.sink.hold_begins.store(true, Ordering::Release);
    struct Release<'a>(&'a Sink);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.release();
        }
    }
    let release = Release(&r.sink);
    let (answer, ()) = tokio::join!(r.replacer.telephone_begin(&stamp, &request), async {
        eventually("original dial held", || {
            r.sink.begin_calls.load(Ordering::Acquire) == 1
        })
        .await;
        r.carriers.lock().get_mut(&stamp.original).unwrap().revision += 1;
        drop(release);
    });
    assert!(!answer.unwrap().1);
    assert_eq!(r.sink.writes().externals, 1);
    let replacement = dial(&r, &stamp);
    assert!(r
        .replacer
        .telephone_begin(&stamp, &replacement)
        .await
        .is_none());
    assert_eq!(r.sink.begin_calls.load(Ordering::Acquire), 1);
    assert!(r.carriers.telephone_done(&stamp, Physical::Gone));
    r.replacer.cancel(stamp.slot, &stamp.original);
    eventually("stale dial settled", || finished(&r, "phone-1").is_some()).await;
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}
