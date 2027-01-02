//! One move, one attempt, one result: what a switch that was never sent,
//! or whose result nobody can tell, leaves behind.
use super::*;

/// Who hears whom on `track`, sorted.
fn routes(r: &Rig, track: &str) -> Vec<(String, String)> {
    let mut routes = r
        .replacer
        .owner()
        .read(r.slot, |s| {
            s.edges()
                .filter(|e| e.track.as_str() == track)
                .map(|e| (e.source.as_str().to_owned(), e.receiver.as_str().to_owned()))
                .collect::<Vec<_>>()
        })
        .unwrap();
    routes.sort();
    routes
}

fn pair(a: &str, b: &str) -> Vec<(String, String)> {
    let mut routes = vec![(a.to_owned(), b.to_owned()), (b.to_owned(), a.to_owned())];
    routes.sort();
    routes
}

fn active(r: &Rig, connection: &str) -> bool {
    r.replacer
        .owner()
        .read(r.slot, |s| {
            s.attachment(&c(connection))
                .is_some_and(|a| a.state == connect_session_runtime::AttachmentState::Active)
        })
        .unwrap()
}

/// Ask the owner for a data stream from `source` to `receiver`.
fn data_stream(r: &Rig, source: &str, receiver: &str) -> bool {
    r.replacer
        .owner()
        .turn(r.slot, |s| {
            let granted = s
                .subscribe(Edge {
                    source: c(source),
                    receiver: c(receiver),
                    track: TrackId::new("data").unwrap(),
                })
                .is_ok();
            (granted, Vec::new())
        })
        .unwrap()
}

/// A move up to the point where its switch was sent and nobody can say
/// whether it was applied.
async fn unsure(operation: &str) -> (Rig, CutPlan) {
    let r = accepted_rig(operation).await;
    prepared(&r, operation).await;
    let plan = ready_and_cut(&r, operation).await;
    r.replacer
        .complete_cut(r.slot, &plan.attempt, CutOutcome::Uncertain);
    eventually("unknown", || finished(&r, operation).is_some()).await;
    (r, plan)
}

/// The old test's sentence: an uncertain switch gives the new device no
/// media and no right to write data. The record says Unknown, the old device
/// keeps the call, and the owner refuses the new device every stream.
#[tokio::test]
async fn an_uncertain_switch_gives_the_new_device_no_media_and_no_data_stream() {
    // Where a switch was seen to happen, the new device may have both.
    let done = accepted_rig("seen").await;
    prepared(&done, "seen").await;
    let plan = ready_and_cut(&done, "seen").await;
    publish_observation(&done, &plan.attempt);
    eventually("completed", || finished(&done, "seen").is_some()).await;
    assert_eq!(
        finished(&done, "seen").unwrap().state,
        DurableState::Completed
    );
    assert_eq!(routes(&done, "audio"), pair("bob", "phone"));
    assert!(active(&done, "phone"));
    assert!(data_stream(&done, "phone", "bob"));
    assert!(data_stream(&done, "bob", "phone"));
    done.stop.cancel();

    let (r, _) = unsure("unsure").await;
    let record = finished(&r, "unsure").unwrap();
    assert_eq!(record.state, DurableState::Unknown);
    assert_eq!(record.outcome, Some(Finish::Unknown));
    assert_eq!(
        (r.sink.writes().externals, r.sink.writes().finishes),
        (1, 1)
    );
    assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
    assert_eq!(
        routes(&r, "audio"),
        pair("bob", "laptop"),
        "the old device keeps the call and the new one carries nothing"
    );
    assert!(active(&r, "laptop"));
    assert!(!active(&r, "phone"), "the new device is in the call");
    assert!(
        !data_stream(&r, "phone", "bob"),
        "the new device got a data stream to write to"
    );
    assert!(
        !data_stream(&r, "bob", "phone"),
        "the new device got a data stream to read"
    );
    assert!(routes(&r, "data").is_empty());
    r.stop.cancel();
}

/// The old test's sentence: Unknown later met by a definite refusal. Today
/// an Unknown record is final. A refusal that arrives after it rewrites
/// nothing, and neither it nor a new readiness report sends a second switch.
#[tokio::test]
async fn a_refusal_that_arrives_after_unknown_rewrites_nothing_and_sends_no_second_switch() {
    let (r, plan) = unsure("unsure").await;
    let before = late_success::settled(&r, "unsure");
    assert_eq!(before.0.state, DurableState::Unknown);
    let (_, written, cuts, routed) = &before;
    assert_eq!((*written, *cuts, *routed), ((1, 1), 1, false));

    r.replacer
        .complete_cut(r.slot, &plan.attempt, CutOutcome::Unpublished);
    late_success::late_readiness(&r, "unsure");
    ordering::next_session_barrier(&r).await;
    assert!(late_success::settled(&r, "unsure") == before);
    // Nor can the move still be cancelled into another result.
    assert!(matches!(
        r.replacer.cancel(r.slot, &o("unsure")),
        ReplaceStatus::Finished(record) if record == before.0
    ));
    late_success::late_readiness(&r, "unsure");
    ordering::next_session_barrier(&r).await;
    assert!(late_success::settled(&r, "unsure") == before);
    assert_eq!(routes(&r, "audio"), pair("bob", "laptop"));
    assert!(active(&r, "laptop"));
    r.stop.cancel();
}

/// The old test's sentence: a switch refused before it was sent ends Failed
/// once, the call continues, and nobody is told the new device is ready.
/// Here the record that must come before the switch is refused, so the
/// switch is never sent. The move ends at its own deadline.
#[tokio::test]
async fn a_switch_refused_before_it_is_sent_ends_failed_once_and_the_call_stays() {
    use connect_protocol::transitions::OperationState;
    let r = rig();
    let (send, mut notices) = tokio::sync::mpsc::channel(8);
    *r.sink.notices.lock().unwrap() = Some(send);
    r.replacer
        .submit(r.slot, &grant(), submit("unsent", 2_000))
        .unwrap();
    prepared(&r, "unsent").await;
    r.sink.memory.fail_next(DurableError::Unknown);
    for track in [audio(Direction::Receive), audio(Direction::Send)] {
        r.replacer.ready(r.slot, &o("unsent"), &c("phone"), &track);
    }
    eventually("finish", || finished(&r, "unsent").is_some()).await;
    let done = finished(&r, "unsent").unwrap();
    assert_eq!(done.state, DurableState::Failed);
    assert_eq!(done.outcome, Some(Finish::ExpiredAfterTeardown));
    assert_eq!(
        done.outcome.as_ref().and_then(Finish::code),
        Some("expired")
    );
    assert!(r.media.cuts.lock().unwrap().is_empty(), "a switch was sent");
    assert_eq!(
        (r.sink.writes().externals, r.sink.writes().finishes),
        (0, 1)
    );
    assert_eq!(routes(&r, "audio"), pair("bob", "laptop"));
    assert!(active(&r, "laptop"));
    // The new device stays attached, as it was before the move, and no sound
    // goes to it or comes from it.
    assert!(!late_success::routed(&r));

    // Told that it was being prepared and that it failed, never that it
    // was switching or done.
    let original = r
        .sink
        .memory
        .record(&submit("unsent", 0).key)
        .unwrap()
        .accepted;
    let told = |notices: &mut tokio::sync::mpsc::Receiver<_>| {
        let mut states = Vec::new();
        while let Ok((about, state)) = notices.try_recv() {
            if about == original {
                states.push(state);
            }
        }
        states
    };
    assert_eq!(
        told(&mut notices),
        vec![OperationState::Preparing, OperationState::Failed]
    );

    // A readiness report after the end starts nothing.
    let before = late_success::settled(&r, "unsent");
    late_success::late_readiness(&r, "unsent");
    ordering::next_session_barrier(&r).await;
    assert!(late_success::settled(&r, "unsent") == before);
    assert!(told(&mut notices).is_empty());
    r.stop.cancel();
}

/// The old test's sentence: a move cancelled after its new device started,
/// whose device is then revoked, ends Cancelled. The revocation that follows
/// the cancel neither changes the result nor writes a second one.
#[tokio::test]
async fn a_move_cancelled_and_then_revoked_ends_cancelled_once() {
    let r = rig();
    let mut g = grant();
    g.revocable_elsewhere = true;
    r.replacer
        .submit(r.slot, &g, submit("stopped", 60_000))
        .unwrap();
    prepared(&r, "stopped").await;
    r.replacer.cancel(r.slot, &o("stopped"));
    // The credential is withdrawn and the new device is gone.
    r.fresh.0.store(false, Ordering::Release);
    r.replacer.target_lost(r.slot, &c("phone"));
    eventually("cancelled", || finished(&r, "stopped").is_some()).await;
    let before = late_success::settled(&r, "stopped");
    assert_eq!(before.0.state, DurableState::Cancelled);
    assert_eq!(before.0.outcome, Some(Finish::Cancelled));
    let (_, written, cuts, routed) = &before;
    assert_eq!((*written, *cuts, *routed), ((0, 1), 0, false));
    assert_eq!(routes(&r, "audio"), pair("bob", "laptop"));
    assert!(active(&r, "laptop"));

    r.replacer.target_lost(r.slot, &c("phone"));
    late_success::late_readiness(&r, "stopped");
    ordering::next_session_barrier(&r).await;
    assert!(late_success::settled(&r, "stopped") == before);
    r.stop.cancel();
}

#[path = "out_of_time.rs"]
mod out_of_time;
