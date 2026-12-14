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
