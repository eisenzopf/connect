//! A cancel on either side of the moment the owner issues a phone's cut.
//! Before it, the cancel stops the move for good. After it, the cut decides.
use super::*;

/// A dialled phone whose move was cancelled before any cut was issued: the
/// worker is stopped, no cut can be armed or recorded any more, even before
/// the phone is known to be gone, and the move ends cancelled with the dial
/// as its only outside step.
#[tokio::test]
async fn a_cancel_before_the_phone_cut_is_issued_stops_it_for_good() {
    let (r, stamp, stop) = allocated().await;
    let (_, dialled) = r
        .replacer
        .telephone_begin(&stamp, &dial(&r, &stamp))
        .await
        .unwrap();
    assert!(dialled);
    assert_eq!(
        r.replacer.cancel(stamp.slot, &stamp.original),
        ReplaceStatus::CancelRequested
    );
    eventually("cancel decided", || stop.is_cancelled()).await;
    assert!(
        r.replacer.telephone_ready(&stamp).is_none(),
        "a cancelled move armed its cut"
    );
    for track in [audio(Direction::Receive), audio(Direction::Send)] {
        r.replacer
            .ready(stamp.slot, &stamp.original, &stamp.candidate, &track);
    }
    ordering::next_session_barrier(&r).await;
    assert!(r.media.cuts.lock().unwrap().is_empty(), "a cut was issued");
    let made_up = Durable::BeginCut {
        attempt: CutAttempt {
            original: stamp.original.clone(),
            route_generation: 1,
            sequence: 1,
        },
        revision: r.carriers.snapshot(Some(&stamp.original)).revision,
    };
    let recorded = r.replacer.telephone_begin(&stamp, &made_up).await;
    assert!(recorded.is_none_or(|(_, confirmed)| !confirmed));
    assert_eq!(
        r.sink.writes().finishes,
        0,
        "ended before the phone was gone"
    );
    assert!(r.carriers.telephone_done(&stamp, Physical::Gone));
    eventually("settled", || finished(&r, "phone-1").is_some()).await;
    assert_eq!(
        finished(&r, "phone-1").unwrap().state,
        DurableState::Cancelled
    );
    assert_eq!(r.sink.writes().externals, 1);
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

/// The cut was issued to the phone's worker. A cancel then is refused: the
/// worker is not stopped, the cut may still be recorded, and its actual
/// result alone decides how the move ends.
#[tokio::test]
async fn a_cancel_after_the_phone_cut_is_issued_is_refused_and_the_cut_decides() {
    for moved in [true, false] {
        let (r, stamp, stop) = allocated().await;
        let (_, dialled) = r
            .replacer
            .telephone_begin(&stamp, &dial(&r, &stamp))
            .await
            .unwrap();
        assert!(dialled);
        let receiver = r.replacer.telephone_ready(&stamp).unwrap();
        eventually("exact cut issued", || {
            !r.media.cuts.lock().unwrap().is_empty()
        })
        .await;
        let plan = r.media.cuts.lock().unwrap()[0].clone();
        assert!(r.replacer.deliver_telephone(r.slot, &plan));
        let delivery = receiver.await.unwrap();
        assert_eq!(
            r.replacer.status(stamp.slot, &stamp.original),
            ReplaceStatus::Committing
        );
        assert_eq!(
            r.replacer.cancel(stamp.slot, &stamp.original),
            ReplaceStatus::Committing,
            "a cancel after the cut was issued is refused"
        );
        ordering::next_session_barrier(&r).await;
        assert!(
            !stop.is_cancelled(),
            "the refused cancel stopped the worker"
        );
        assert_eq!(
            r.replacer.status(stamp.slot, &stamp.original),
            ReplaceStatus::Committing
        );
        let begin = Durable::BeginCut {
            attempt: plan.attempt.clone(),
            revision: r.carriers.snapshot(Some(&stamp.original)).revision,
        };
        let (_, confirmed) = r.replacer.telephone_begin(&stamp, &begin).await.unwrap();
        assert!(confirmed, "the issued cut could not be recorded");
        if moved {
            publish_observation(&r, &plan.attempt);
            assert!(r.carriers.telephone_published(&stamp, &plan.attempt));
        } else {
            r.replacer
                .complete_cut(r.slot, &plan.attempt, CutOutcome::Uncertain);
            assert!(r.carriers.telephone_done(&stamp, Physical::Uncertain));
        }
        drop(delivery);
        eventually("settled", || finished(&r, "phone-1").is_some()).await;
        assert_eq!(
            finished(&r, "phone-1").unwrap().state,
            if moved {
                DurableState::Completed
            } else {
                DurableState::Unknown
            },
            "never cancelled"
        );
        assert_eq!(r.sink.writes().externals, 2);
        assert_eq!(r.sink.writes().finishes, 1);
        r.stop.cancel();
    }
}
