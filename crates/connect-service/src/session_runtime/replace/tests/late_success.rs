//! A success the media path reports only after the move ended as Unknown or
//! Cancelled starts nothing and rewrites nothing.
use super::*;

/// Everything a late report could change: the record, what was written, the
/// cuts sent and whether audio is routed to or from the new device.
fn settled(r: &Rig, operation: &str) -> (DurableRecord, (u64, u64), usize, bool) {
    (
        finished(r, operation).unwrap(),
        (r.sink.writes().externals, r.sink.writes().finishes),
        r.media.cuts.lock().unwrap().len(),
        routed(r),
    )
}

fn routed(r: &Rig) -> bool {
    let phone = c("phone");
    r.replacer
        .owner()
        .read(r.slot, |s| {
            s.edges().any(|e| e.source == phone || e.receiver == phone)
        })
        .unwrap()
}

fn late_readiness(r: &Rig, operation: &str) {
    for track in [audio(Direction::Receive), audio(Direction::Send)] {
        r.replacer.ready(r.slot, &o(operation), &c("phone"), &track);
    }
    r.carriers.report(
        r.slot,
        vec![MediaEffect::Prepared {
            original: operation.into(),
        }],
    );
}

#[tokio::test]
async fn a_late_success_after_unknown_changes_nothing() {
    let r = accepted_rig("late").await;
    prepared(&r, "late").await;
    let plan = ready_and_cut(&r, "late").await;
    // The switch was sent, but its result was never observed.
    r.replacer
        .complete_cut(r.slot, &plan.attempt, CutOutcome::Published);
    eventually("unknown", || finished(&r, "late").is_some()).await;
    let before = settled(&r, "late");
    assert_eq!(before.0.state, DurableState::Unknown);
    let (_, (_, finishes), cuts, _) = before;
    assert_eq!((finishes, cuts), (1, 1));

    let accepted =
        r.replacer
            .published(r.slot, &plan.attempt, r#"{"generation":2}"#.into(), |_| {
                true
            });
    assert!(!accepted, "a late result was taken as this move's outcome");
    r.replacer
        .complete_cut(r.slot, &plan.attempt, CutOutcome::Published);
    late_readiness(&r, "late");
    ordering::next_session_barrier(&r).await;
    assert!(settled(&r, "late") == before);
    r.stop.cancel();
}

#[tokio::test]
async fn a_late_success_after_cancel_changes_nothing() {
    let r = accepted_rig("late").await;
    let unmoved = routed(&r);
    prepared(&r, "late").await;
    r.replacer.cancel(r.slot, &o("late"));
    eventually("cancelled", || finished(&r, "late").is_some()).await;
    let before = settled(&r, "late");
    assert_eq!(before.0.state, DurableState::Cancelled);
    let (_, (_, finishes), cuts, still_routed) = before;
    assert_eq!((finishes, cuts, still_routed), (1, 0, unmoved));

    late_readiness(&r, "late");
    ordering::next_session_barrier(&r).await;
    assert!(settled(&r, "late") == before);
    r.stop.cancel();
}

#[path = "one_attempt.rs"]
mod one_attempt;
