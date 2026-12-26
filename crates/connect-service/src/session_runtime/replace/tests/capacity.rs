use super::*;

/// The capacity scope of alice's tenant: its durable key.
fn tenant() -> TenantId {
    capacity_tenant(KEYS.tenant).unwrap()
}

#[tokio::test]
async fn a_cancel_is_acknowledged_as_requested_until_the_finish_commits() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-cancel", 60_000))
        .unwrap();
    prepared(&r, "op-cancel").await;
    r.sink.hold();
    // The acknowledgement is pending, never "cancelled".
    assert_eq!(
        r.replacer.cancel(r.slot, &o("op-cancel")),
        ReplaceStatus::CancelRequested
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        r.replacer.status(r.slot, &o("op-cancel")),
        ReplaceStatus::CancelRequested
    );
    // Repeating the request changes nothing and writes nothing.
    assert_eq!(
        r.replacer.cancel(r.slot, &o("op-cancel")),
        ReplaceStatus::CancelRequested
    );
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            ..Default::default()
        },
        "the cancel decision is not written"
    );
    r.sink.release();
    eventually("finish", || finished(&r, "op-cancel").is_some()).await;
    let done = finished(&r, "op-cancel").unwrap();
    assert_eq!(done.state, DurableState::Cancelled);
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 0,
            finishes: 1,
            journal_entries: 2
        }
    );
    // After the finish a cancel answers from the record.
    assert!(matches!(
        r.replacer.cancel(r.slot, &o("op-cancel")),
        ReplaceStatus::Finished(_)
    ));
    r.stop.cancel();
}

#[tokio::test]
async fn an_admitted_replace_holds_capacity_until_its_finish_commits() {
    use connect_session_runtime::capacity::{units, Phase};
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-cap", 60_000))
        .unwrap();
    // Two recipients: reserve 3, in flight.
    let in_flight = units(
        3,
        Phase::InFlight {
            unknown: false,
            cancel_requested: false,
        },
    );
    assert_eq!(r.carriers.held(&tenant()), in_flight);
    prepared(&r, "op-cap").await;
    r.sink.hold();
    r.replacer.cancel(r.slot, &o("op-cap"));
    // The cancel request spends its reserved unit; the rest stays held for
    // the terminal facts until the finish commits.
    assert_eq!(
        r.carriers.held(&tenant()),
        units(
            3,
            Phase::InFlight {
                unknown: false,
                cancel_requested: true,
            },
        )
    );
    r.sink.release();
    eventually("finish", || finished(&r, "op-cap").is_some()).await;
    assert_eq!(r.carriers.held(&tenant()), Units::default());
    r.stop.cancel();
}

#[tokio::test]
async fn a_replace_whose_terminal_reservation_does_not_fit_is_refused_and_writes_nothing() {
    // Reserve 3 in flight needs 2*3+1+1 = 8 journal units.
    let r = rig_with(budget(7), budget(1_000));
    assert_eq!(
        r.replacer
            .submit(r.slot, &grant(), submit("op-full", 60_000)),
        Err(ReplaceRefusal::Capacity)
    );
    assert_eq!(r.sink.writes(), Writes::default());
    assert_eq!(r.carriers.held(&tenant()), Units::default());
    // Room for exactly one: the second is refused while the first is held.
    let r = rig_with(budget(8), budget(1_000));
    r.replacer
        .submit(r.slot, &grant(), submit("op-one", 60_000))
        .unwrap();
    let mut second = submit("op-two", 60_000);
    second.new = c("tablet");
    assert_eq!(
        r.replacer.submit(r.slot, &grant(), second),
        Err(ReplaceRefusal::Capacity)
    );
    r.stop.cancel();
}

/// Ruling 3: a durable write failure must not lose the handle. The finish
/// fails more times than the ordered worker retries; the carriers keep the
/// accepted handle and the decided outcome, report Committing meanwhile, and
/// finish the same record once the writer recovers.
#[tokio::test]
async fn a_finish_that_fails_is_retried_with_the_same_handle_until_it_commits() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-down", 60_000))
        .unwrap();
    prepared(&r, "op-down").await;
    let plan = ready_and_cut(&r, "op-down").await;
    let key = submit("op-down", 0).key;
    let accepted = r.sink.memory.record(&key).unwrap().accepted;
    let (send, mut notices) = tokio::sync::mpsc::channel(2);
    *r.sink.notices.lock().unwrap() = Some(send);
    r.sink.failing_finishes.store(8, Ordering::Release);
    publish_observation(&r, &plan.attempt);
    for expected in 1..=8 {
        r.sink.refusal(&r.sink.finish_failed).await;
        assert_eq!(r.sink.finish_calls.load(Ordering::Acquire), expected);
        if expected != 8 {
            r.sink.progress.signal_commit_for_test();
        }
    }
    assert!(notices.try_recv().is_err());
    assert!(r.replacer.owner().settlement_pending(r.slot, &o("op-down")));
    assert_eq!(
        r.replacer.status(r.slot, &o("op-down")),
        ReplaceStatus::Committing,
        "not reported done while the finish has not committed"
    );
    assert!(
        r.carriers.held(&tenant()) != Units::default(),
        "capacity still held"
    );
    r.sink.progress.signal_commit_for_test();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), notices.recv())
            .await
            .unwrap(),
        Some((
            accepted.clone(),
            connect_protocol::transitions::OperationState::Completed
        ))
    );
    assert_eq!(r.sink.finish_calls.load(Ordering::Acquire), 9);
    assert!(!r.replacer.owner().settlement_pending(r.slot, &o("op-down")));
    let done = finished(&r, "op-down").unwrap();
    assert_eq!(done.state, DurableState::Completed);
    assert_eq!(done.accepted, accepted, "same operation ID and record");
    assert_eq!(r.sink.writes().finishes, 1);
    assert_eq!(r.sink.writes().journal_entries, 2);
    assert_eq!(r.carriers.held(&tenant()), Units::default());
    r.stop.cancel();
}

/// E1: while the cut is in flight the replace reports Committing, and a
/// cancel arriving then is refused: the finish follows the cut's result.
#[tokio::test]
async fn a_cancel_after_the_cut_starts_is_refused_and_stays_committing() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-late-cancel", 60_000))
        .unwrap();
    prepared(&r, "op-late-cancel").await;
    // The takeover reached the adapter and is held there (no result yet).
    let plan = ready_and_cut(&r, "op-late-cancel").await;
    assert_eq!(
        r.replacer.status(r.slot, &o("op-late-cancel")),
        ReplaceStatus::Committing
    );
    assert_eq!(
        r.replacer.cancel(r.slot, &o("op-late-cancel")),
        ReplaceStatus::Committing,
        "a cancel after the cut starts is refused"
    );
    assert_eq!(
        r.replacer.status(r.slot, &o("op-late-cancel")),
        ReplaceStatus::Committing
    );
    publish_observation(&r, &plan.attempt);
    eventually("finish", || finished(&r, "op-late-cancel").is_some()).await;
    let done = finished(&r, "op-late-cancel").unwrap();
    assert_eq!(done.state, DurableState::Completed, "not cancelled");
    r.stop.cancel();
}

#[tokio::test]
async fn status_says_preparing_only_once_the_media_path_finished_preparation() {
    // Strict gate 1: Preparing means the target's allocation is accepted.
    let r = rig();
    r.media.hold_preparation.store(true, Ordering::Release);
    r.replacer
        .submit(r.slot, &grant(), submit("op-gate", 60_000))
        .unwrap();
    eventually("prepare effect", || {
        r.media
            .effects
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, Effect::Prepare { .. }))
    })
    .await;
    assert_eq!(
        r.replacer.receipt_state_for_test(r.slot, &o("op-gate")),
        Some(ReceiptState::Preparing),
        "the owner is preparing"
    );
    assert_eq!(
        r.replacer.status(r.slot, &o("op-gate")),
        ReplaceStatus::Accepted,
        "not Preparing before the media path can accept the allocation"
    );
    r.carriers.report(
        r.slot,
        vec![MediaEffect::Prepared {
            original: o("op-gate").as_str().into(),
        }],
    );
    assert_eq!(
        r.replacer.status(r.slot, &o("op-gate")),
        ReplaceStatus::Preparing
    );
    r.stop.cancel();
}

#[tokio::test]
async fn one_installation_cannot_spend_its_last_reservation_again_in_another_tenant() {
    let r = rig_with(budget(8), budget(100));
    r.replacer
        .submit(r.slot, &grant(), submit("first", 60_000))
        .unwrap();
    let mut other = grant();
    other.keys.tenant += 1;
    other.tenant = "another".into();
    let mut request = submit("second", 60_000);
    request.key.keys = other.keys;
    request.key.tenant = other.tenant.clone();
    request.new = c("tablet");
    assert_eq!(
        r.replacer.submit(r.slot, &other, request),
        Err(ReplaceRefusal::Capacity)
    );
    assert_eq!(
        r.carriers
            .held(&capacity_tenant(other.keys.tenant).unwrap()),
        Units::default()
    );
    r.stop.cancel();
}

#[tokio::test]
async fn a_fresh_submission_never_cancels_a_recovered_unknown_hold() {
    use crate::session_runtime::replace_wiring::recovered_capacity;
    use connect_session_runtime::{capacity::Kind, recovery::Rehold};
    let r = rig();
    let entry = Rehold {
        original: o("unknown"),
        record: "1".into(),
        tenant: tenant(),
        kind: Kind::native(3).at_restart(),
    };
    assert!(recovered_capacity(vec![entry.clone(), entry.clone()]).is_err());
    let owed = entry.kind.units();
    r.carriers
        .install_capacity(recovered_capacity(vec![entry]).unwrap().ledger);
    assert_eq!(
        r.replacer
            .submit(r.slot, &grant(), submit("unknown", 60_000)),
        Err(ReplaceRefusal::Conflict)
    );
    assert_eq!(r.carriers.held(&tenant()), owed);
    assert_eq!(r.sink.writes(), Writes::default());
    r.stop.cancel();
}

#[tokio::test]
async fn excess_fanout_cannot_be_admitted_with_a_truncated_reservation() {
    let r = rig();
    let mut request = submit("excess-fanout", 60_000);
    request.recipients = (0..257).map(|i| format!("recipient-{i}")).collect();
    assert_eq!(
        r.replacer.submit(r.slot, &grant(), request),
        Err(ReplaceRefusal::Capacity)
    );
    assert_eq!(r.sink.writes(), Writes::default());
    assert_eq!(r.carriers.held(&tenant()), Units::default());
    r.stop.cancel();
}

#[tokio::test]
async fn writer_progress_during_a_failed_finish_is_latched_once() {
    let r = rig();
    let request = submit("latched", 60_000);
    r.replacer
        .submit(r.slot, &grant(), request.clone())
        .unwrap();
    prepared(&r, "latched").await;
    let plan = ready_and_cut(&r, "latched").await;
    let accepted = r.sink.memory.record(&request.key).unwrap().accepted;
    let (send, mut notices) = tokio::sync::mpsc::channel(2);
    *r.sink.notices.lock().unwrap() = Some(send);
    r.sink.failing_finishes.store(1, Ordering::Release);
    r.sink.hold();
    publish_observation(&r, &plan.attempt);
    let started = tokio::time::timeout(Duration::from_secs(3), r.sink.finishing.notified()).await;
    // These commits both precede the refusal. Only a listener sampled
    // before the write can wake, and only one retry is necessary.
    r.sink.progress.signal_commit_for_test();
    r.sink.progress.signal_commit_for_test();
    r.sink.release();
    started.unwrap();
    r.sink.refusal(&r.sink.finish_failed).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), notices.recv())
            .await
            .unwrap(),
        Some((
            accepted,
            connect_protocol::transitions::OperationState::Completed
        ))
    );
    assert_eq!(r.sink.finish_calls.load(Ordering::Acquire), 2);
    assert_eq!(r.sink.writes().externals, 1);
    assert_eq!(r.sink.writes().finishes, 1);
    assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
    r.stop.cancel();
}
