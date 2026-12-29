//! The media fixture captures an actual owner-issued plan. Race it against
//! worker loss, a stale delivery, and a missing physical result.
use super::*;
use crate::session_runtime::replace::telephone::Issued;

async fn offered() -> (
    Rig,
    Registration,
    CutPlan,
    tokio::sync::oneshot::Receiver<Issued>,
) {
    let (r, stamp, _) = allocated().await;
    assert!(r.replacer.telephone_ready(&stamp).is_none(), "pre-dial");
    let (_, confirmed) = r
        .replacer
        .telephone_begin(&stamp, &dial(&r, &stamp))
        .await
        .unwrap();
    assert!(confirmed);
    let stale = Registration {
        generation: stamp.generation + 1,
        ..stamp.clone()
    };
    assert!(r.replacer.telephone_ready(&stale).is_none());
    let receiver = r.replacer.telephone_ready(&stamp).unwrap();
    assert!(r.replacer.telephone_ready(&stamp).is_none());
    eventually("exact cut issued", || {
        !r.media.cuts.lock().unwrap().is_empty()
    })
    .await;
    let plan = r.media.cuts.lock().unwrap()[0].clone();
    (r, stamp, plan, receiver)
}

#[tokio::test]
async fn losing_either_end_of_the_handoff_rejects_the_issued_cut_before_publication() {
    for lose_before in [true, false] {
        let (r, stamp, plan, receiver) = offered().await;
        if lose_before {
            drop(receiver);
            assert!(r.replacer.deliver_telephone(r.slot, &plan));
        } else {
            assert!(r.replacer.deliver_telephone(r.slot, &plan));
            drop(receiver.await.unwrap());
        }
        eventually("worker loss returned its token", || {
            r.replacer
                .owner()
                .settlement_pending(stamp.slot, &stamp.original)
        })
        .await;
        assert_eq!(r.sink.writes().finishes, 0);
        assert!(r.carriers.telephone_done(&stamp, Physical::Gone));
        eventually("abandoned after teardown", || {
            finished(&r, "phone-1").is_some()
        })
        .await;
        assert_eq!(finished(&r, "phone-1").unwrap().state, DurableState::Failed);
        assert_eq!(r.sink.writes().externals, 1);
        assert_eq!(r.sink.writes().finishes, 1);
        r.stop.cancel();
    }
}

#[tokio::test]
async fn exact_cut_and_join_are_required_even_after_owner_publication() {
    let (r, stamp, plan, mut receiver) = offered().await;
    let mut stale = plan.clone();
    let mut altered = plan.clone();
    assert!(!altered.fence_senders.is_empty());
    altered.fence_senders.clear();
    assert!(r.replacer.deliver_telephone(r.slot, &altered));
    assert!(matches!(
        receiver.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    let mut missing = plan.clone();
    assert!(!missing.add_receivers.is_empty());
    missing.add_receivers.clear();
    assert!(r.replacer.deliver_telephone(r.slot, &missing));
    assert!(matches!(
        receiver.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    stale.attempt.sequence += 1;
    assert!(r.replacer.deliver_telephone(r.slot, &stale));
    assert!(matches!(
        receiver.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    assert!(r.replacer.deliver_telephone(r.slot, &plan));
    let delivery = receiver.await.unwrap();
    assert!(r.replacer.deliver_telephone(r.slot, &plan));
    assert!(!r.carriers.telephone_published(&stamp, &plan.attempt));
    let begin = Durable::BeginCut {
        attempt: plan.attempt.clone(),
        revision: r.carriers.snapshot(Some(&stamp.original)).revision,
    };
    let (_, confirmed) = r.replacer.telephone_begin(&stamp, &begin).await.unwrap();
    assert!(confirmed);
    assert!(
        !r.carriers.telephone_published(&stamp, &plan.attempt),
        "no physical receipt yet"
    );
    publish_observation(&r, &plan.attempt);
    r.replacer
        .owner()
        .read(r.slot, |s| {
            let active = s.attachment(&stamp.candidate).unwrap();
            assert!(matches!(
                active.state,
                connect_session_runtime::AttachmentState::Active
            ));
            assert!(
                active.generation > stamp.generation,
                "activation issues a new Session generation"
            );
            assert!(!s.owns_cut(&plan));
        })
        .unwrap();
    assert!(!r.carriers.telephone_published(&stamp, &stale.attempt));
    assert!(!r.carriers.telephone_published(
        &Registration {
            generation: stamp.generation + 1,
            ..stamp.clone()
        },
        &plan.attempt
    ));
    assert_eq!(r.sink.writes().finishes, 0);
    assert!(r.carriers.telephone_published(&stamp, &plan.attempt));
    assert!(!r.carriers.telephone_published(&stamp, &plan.attempt));
    drop(delivery);
    eventually("settled", || finished(&r, "phone-1").is_some()).await;
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Completed
    );
    assert_eq!(r.sink.writes().externals, 2);
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn negative_cut_ack_never_certifies_a_late_success() {
    let (r, stamp, plan, receiver) = offered().await;
    assert!(r.replacer.deliver_telephone(r.slot, &plan));
    let delivery = receiver.await.unwrap();
    let begin = Durable::BeginCut {
        attempt: plan.attempt.clone(),
        revision: r.carriers.snapshot(Some(&stamp.original)).revision,
    };
    r.sink.memory.fail_next(DurableError::Unknown);
    let (_, confirmed) = r.replacer.telephone_begin(&stamp, &begin).await.unwrap();
    assert!(!confirmed);
    publish_observation(&r, &plan.attempt);
    assert!(!r.carriers.telephone_published(&stamp, &plan.attempt));
    assert!(r.carriers.telephone_done(&stamp, Physical::Uncertain));
    drop(delivery);
    eventually("no false success", || finished(&r, "phone-1").is_some()).await;
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Unknown
    );
    assert_eq!(r.sink.writes().externals, 1);
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

/// The phone's own steps after its transfer ended: neither another dial nor
/// another switch starts, and the saved result stays as it was.
#[tokio::test]
async fn a_late_phone_success_after_unknown_or_cancel_starts_no_second_attempt() {
    for cancelled in [false, true] {
        let (r, stamp, plan, receiver) = if cancelled {
            let (r, stamp, stop) = allocated().await;
            let (_, dialled) = r
                .replacer
                .telephone_begin(&stamp, &dial(&r, &stamp))
                .await
                .unwrap();
            assert!(dialled);
            r.replacer.cancel(stamp.slot, &stamp.original);
            eventually("cancel decided", || stop.is_cancelled()).await;
            assert!(r.carriers.telephone_done(&stamp, Physical::Gone));
            (r, stamp, None, None)
        } else {
            let (r, stamp, plan, receiver) = offered().await;
            assert!(r.replacer.deliver_telephone(r.slot, &plan));
            r.replacer
                .complete_cut(r.slot, &plan.attempt, CutOutcome::Uncertain);
            assert!(r.carriers.telephone_done(&stamp, Physical::Uncertain));
            (r, stamp, Some(plan), Some(receiver))
        };
        eventually("settled", || finished(&r, "phone-1").is_some()).await;
        let settled = || {
            let writes = r.sink.writes();
            (
                finished(&r, "phone-1").unwrap(),
                writes.externals,
                writes.finishes,
            )
        };
        let before = settled();
        assert_eq!(
            before.0.state,
            if cancelled {
                DurableState::Cancelled
            } else {
                DurableState::Unknown
            }
        );
        let cuts = r.media.cuts.lock().unwrap().len();
        assert_eq!(cuts, usize::from(!cancelled));

        let again = Durable::BeginDial {
            revision: 0,
            call_id: "a-second-dialog".into(),
        };
        let dialled = r.replacer.telephone_begin(&stamp, &again).await;
        assert!(dialled.is_none_or(|(_, confirmed)| !confirmed));
        assert!(r.replacer.telephone_ready(&stamp).is_none());
        r.carriers.report(
            stamp.slot,
            vec![MediaEffect::Prepared {
                original: stamp.original.as_str().to_owned(),
            }],
        );
        if let Some(plan) = &plan {
            assert!(!r.replacer.published(
                r.slot,
                &plan.attempt,
                r#"{"generation":2}"#.into(),
                |_| { true }
            ));
            assert!(!r.carriers.telephone_published(&stamp, &plan.attempt));
        }
        ordering::next_session_barrier(&r).await;
        assert!(settled() == before);
        assert_eq!(r.media.cuts.lock().unwrap().len(), cuts);
        drop(receiver);
        r.stop.cancel();
    }
}

#[tokio::test]
async fn a_physical_cut_without_a_receipt_detaches_only_the_issued_successor_and_waits_for_cleanup()
{
    let (r, stamp, plan, rx) = offered().await;
    assert!(r.replacer.deliver_telephone(r.slot, &plan));
    let mut issued = rx.await.unwrap();
    let begin = Durable::BeginCut {
        attempt: plan.attempt.clone(),
        revision: r.carriers.snapshot(Some(&stamp.original)).revision,
    };
    assert!(r.replacer.telephone_begin(&stamp, &begin).await.unwrap().1);
    assert!(!issued.unobserved(&stamp));
    let mut unrelated = stamp.clone();
    unrelated.accepted.record_id.push_str("-other");
    assert!(!issued.mark_attempted(&unrelated));
    assert!(issued.mark_attempted(&stamp));
    assert!(!issued.mark_attempted(&stamp));
    assert!(!issued.unobserved(&unrelated));
    assert!(!issued.unobserved(&Registration {
        generation: stamp.generation + 1,
        ..stamp.clone()
    }));
    assert!(issued.unobserved(&stamp));
    assert!(!issued.unobserved(&stamp));
    r.replacer
        .owner()
        .read(r.slot, |s| {
            let detached = s.attachment(&stamp.candidate).unwrap();
            assert!(matches!(
                detached.state,
                connect_session_runtime::AttachmentState::Retired
            ));
            assert!(!detached.sends && detached.generation > stamp.generation);
            assert!(s
                .edges()
                .all(|e| e.source != stamp.candidate && e.receiver != stamp.candidate));
            assert!(s.attachment(&c("bob")).is_some_and(|a| matches!(
                a.state,
                connect_session_runtime::AttachmentState::Active
            )));
            assert!(!s.owns_cut(&plan));
        })
        .unwrap();
    assert!(!r.carriers.telephone_published(&stamp, &plan.attempt));
    assert_eq!(r.sink.writes().finishes, 0);
    assert!(r.carriers.telephone_done(&stamp, Physical::Uncertain));
    eventually("failed observation", || finished(&r, "phone-1").is_some()).await;
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Unknown
    );
    assert_eq!(r.sink.writes().externals, 2);
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

/// The physical callback races an independent revocation of the retained
/// participant's receive grant. An issued plan cannot restore that edge.
#[tokio::test]
async fn staged_sip_programme_stays_dormant_and_only_switches_current_retained_directions() {
    use connect_session_runtime::{AttachmentState, Withdrawal};
    for retained_receives in [true, false] {
        let (r, stamp, plan, mut receiver) = offered().await;
        let owner = r.replacer.owner();
        let edge = |source: &str, receiver: &str| Edge {
            source: c(source),
            receiver: c(receiver),
            track: TrackId::new("audio").unwrap(),
        };
        let routes = || {
            owner
                .read(r.slot, |s| s.edges().cloned().collect::<Vec<_>>())
                .unwrap()
        };
        let dormant = || {
            owner
                .read(r.slot, |s| {
                    assert_eq!(
                        s.attachment(&c("laptop")).unwrap().state,
                        AttachmentState::Active
                    );
                    assert_eq!(
                        s.attachment(&stamp.candidate).unwrap().state,
                        AttachmentState::Candidate(stamp.original.clone())
                    );
                })
                .unwrap();
            let current = routes();
            assert_eq!(current.len(), 2);
            assert!(current.contains(&edge("laptop", "bob")));
            assert!(current.contains(&edge("bob", "laptop")));
        };
        dormant();
        let mut redirected = plan.clone();
        assert_eq!(redirected.switch_sources, vec![edge("laptop", "bob")]);
        redirected.switch_sources[0].receiver = c("other");
        assert!(r.replacer.deliver_telephone(r.slot, &redirected));
        assert!(matches!(
            receiver.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert!(r.replacer.deliver_telephone(r.slot, &plan));
        let delivery = receiver.await.unwrap();
        let begin = Durable::BeginCut {
            attempt: plan.attempt.clone(),
            revision: r.carriers.snapshot(Some(&stamp.original)).revision,
        };
        assert!(r.replacer.telephone_begin(&stamp, &begin).await.unwrap().1);
        assert!(!r.carriers.telephone_published(&stamp, &plan.attempt));
        dormant();
        if !retained_receives {
            owner
                .turn(r.slot, |s| {
                    let peer = p("bob");
                    let epoch = s.epoch(&peer) + 1;
                    ((), s.withdraw(&peer, Withdrawal::Receive, epoch))
                })
                .unwrap();
            assert_eq!(routes(), vec![edge("bob", "laptop")]);
        }
        publish_observation(&r, &plan.attempt);
        let active = routes();
        assert_eq!(active.len(), 1 + usize::from(retained_receives));
        assert!(active.contains(&edge("bob", "phone")));
        assert_eq!(active.contains(&edge("phone", "bob")), retained_receives);
        assert!(r.carriers.telephone_published(&stamp, &plan.attempt));
        assert!(!r.carriers.telephone_published(&stamp, &plan.attempt));
        drop(delivery);
        eventually("settled", || finished(&r, "phone-1").is_some()).await;
        assert_eq!(
            finished(&r, "phone-1").unwrap().state,
            DurableState::Completed
        );
        assert_eq!(r.sink.writes().finishes, 1);
        assert_eq!(r.sink.writes().externals, 2);
        // A late end of the old channel cannot retire its successor.
        owner
            .turn(r.slot, |s| ((), s.detach(&c("laptop"))))
            .unwrap();
        assert_eq!(routes(), active);
        owner
            .turn(r.slot, |s| {
                let peer = p("alice");
                let epoch = s.epoch(&peer) + 1;
                ((), s.withdraw(&peer, Withdrawal::All, epoch))
            })
            .unwrap();
        assert!(routes().is_empty());
        assert!(!r.carriers.telephone_published(&stamp, &plan.attempt));
        assert!(routes().is_empty());
        r.stop.cancel();
    }
}

#[tokio::test]
async fn issued_sip_result_after_end_or_candidate_fence_releases_only_the_original_cut() {
    for end in [false, true] {
        let (r, stamp, plan, rx) = offered().await;
        assert!(r.replacer.deliver_telephone(r.slot, &plan));
        let mut issued = rx.await.unwrap();
        let begin = Durable::BeginCut {
            attempt: plan.attempt.clone(),
            revision: r.carriers.snapshot(Some(&stamp.original)).revision,
        };
        assert!(r.replacer.telephone_begin(&stamp, &begin).await.unwrap().1);
        assert!(!issued.unobserved(&stamp));
        let mut unrelated = stamp.clone();
        unrelated.accepted.record_id.push_str("-other");
        assert!(!issued.mark_attempted(&unrelated));
        assert!(issued.mark_attempted(&stamp));
        assert!(!issued.mark_attempted(&stamp));

        let owner = r.replacer.owner();
        let release = if end {
            Some(owner.fence_and_join(r.slot, "cnv").unwrap())
        } else {
            owner
                .turn(r.slot, |s| ((), s.fence_connection(&stamp.candidate)))
                .unwrap();
            None
        };
        assert!(!issued.unobserved(&unrelated));
        for foreign in [
            Registration {
                candidate: c("bob"),
                ..stamp.clone()
            },
            Registration {
                generation: stamp.generation + 1,
                ..stamp.clone()
            },
        ] {
            assert!(!issued.unobserved(&foreign));
        }
        owner
            .read(r.slot, |s| {
                assert!(s.owns_cut(&plan));
                assert!(!s.attachment(&stamp.candidate).unwrap().sends);
            })
            .unwrap();
        assert!(!r.carriers.telephone_withdrawn(&stamp, &issued));
        assert!(issued.unobserved(&stamp));
        assert!(!issued.unobserved(&stamp));
        assert!(!r.carriers.telephone_published(&stamp, &plan.attempt));
        assert!(!r.carriers.telephone_withdrawn(&unrelated, &issued));
        assert!(r.carriers.telephone_withdrawn(&stamp, &issued));
        assert!(!r.carriers.telephone_done(&stamp, Physical::Uncertain));
        if let Some(release) = release {
            tokio::time::timeout(std::time::Duration::from_secs(2), release.joined())
                .await
                .unwrap()
                .unwrap();
            assert!(owner.read(r.slot, |_| ()).is_err());
        } else {
            owner
                .read(r.slot, |s| {
                    assert!(!s.owns_cut(&plan));
                    assert!(s
                        .edges()
                        .all(|e| e.source != stamp.candidate && e.receiver != stamp.candidate));
                })
                .unwrap();
        }
        eventually("unobserved SIP result settled", || {
            finished(&r, "phone-1").is_some()
        })
        .await;
        let record = finished(&r, "phone-1").unwrap();
        assert_eq!(record.state, DurableState::Unknown);
        assert_eq!(record.outcome, Some(Finish::UnknownAfterCut));
        assert_eq!(r.sink.writes().finishes, 1);
        r.stop.cancel();
    }
}

#[path = "telephone_cut_cancel.rs"]
mod cut_cancel;
