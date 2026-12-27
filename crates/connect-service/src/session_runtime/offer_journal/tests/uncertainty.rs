use super::*;
use readiness::Fixture;
use std::sync::atomic::Ordering;

fn begin(f: &Fixture, open: &Open) -> durable::Result<durable::Done<()>> {
    f.rt.block_on(open.begin().wait())
}

fn independent(f: &Fixture, operation: &str) -> (Open, Admission) {
    let mut input = f.request.clone();
    input.operation = operation.into();
    let cursor = f.world.cursor();
    // An unanswered original still owns its public Connection. A second
    // operation may not take that name, even after an uncertain dispatch.
    assert!(matches!(
        f.rt.block_on(input.clone().reserve(&f.db, f.world.store.clone())),
        Err(durable::Error::Conflict(
            "public connection name already in use"
        ))
    ));
    assert!(f.world.operation_events(&cursor).is_empty());
    input.source.connection_id = Some(format!("connection-{operation}"));
    let Reservation::New(open) =
        f.rt.block_on(input.clone().reserve(&f.db, f.world.store.clone()))
            .unwrap()
            .value
    else {
        panic!("an independent Connection did not obtain its own original")
    };
    (open, input)
}

#[test]
fn a_lost_dispatch_reply_never_authorizes_a_send_or_a_second_attempt() {
    for committed in [false, true] {
        let f = Fixture::new();
        let open = f.open("lost");
        let registration = readiness::register(&open);
        open.attempt.lose_begin.store(committed, Ordering::Release);
        open.attempt
            .rollback_begin
            .store(!committed, Ordering::Release);
        assert!(matches!(begin(&f, &open), Err(durable::Error::Storage)));
        assert!(open.begun().is_err());
        assert!(registration.committing().is_err());
        assert!(matches!(begin(&f, &open), Err(durable::Error::Conflict(_))));
        assert_eq!(
            f.row("lost").status().unwrap(),
            if committed {
                durable::Status::Committing
            } else {
                durable::Status::Accepted
            }
        );
        // A rolled-back effect ordinal may be reused by this independent offer.
        let (next, _) = independent(&f, "other");
        let _other = readiness::register(&next);
        begin(&f, &next).unwrap();
        let (_, other_effect) = next.begun().unwrap();
        open.attempt.lose_finish.store(true, Ordering::Release);
        let done = f.settle(&open, OfferOutcome::Failed);
        assert_eq!(done.state, durable::OperationState::Failed);
        assert_eq!(done.revision, if committed { 3 } else { 2 });
        registration.publish(done).unwrap();
        let pending =
            f.rt.block_on(f.db.read(|r| r.unfinished_effects()))
                .unwrap()
                .value;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].op, next.op());
        assert_eq!(pending[0].effect, other_effect);
        assert_eq!(pending[0].state, durable::EffectState::Submitting);
    }
}

#[test]
fn a_failed_terminal_append_preserves_the_original_and_the_exact_outcome() {
    let f = Fixture::new();
    let cursor = f.world.cursor();
    let open = f.open("pre-dispatch-cancel");
    let refused = Arc::new(FailAfterInsert(f.world.store.clone()));
    assert!(open
        .settle(f.world.store.clone(), OfferOutcome::Unknown)
        .is_err());
    assert!(matches!(
        f.rt.block_on(
            open.settle(refused, OfferOutcome::Cancelled)
                .unwrap()
                .wait()
        ),
        Err(durable::Error::Storage)
    ));
    assert_eq!(
        f.row("pre-dispatch-cancel").status().unwrap(),
        durable::Status::Accepted
    );
    assert_eq!(f.world.operation_events(&cursor).len(), 1);
    assert!(matches!(
        f.rt.block_on(
            open.settle(f.world.store.clone(), OfferOutcome::Failed)
                .unwrap()
                .wait()
        ),
        Err(durable::Error::Conflict(_))
    ));
    assert_eq!(
        f.settle(&open, OfferOutcome::Cancelled).status().unwrap(),
        durable::Status::Cancelled
    );
    assert_eq!(f.world.operation_events(&cursor).len(), 2);
    assert!(begin(&f, &open).is_err());
    assert!(f
        .rt
        .block_on(f.db.read(|r| r.unfinished_effects()))
        .unwrap()
        .value
        .is_empty());
}

#[test]
fn retry_reuses_the_observed_ready_result_even_after_a_later_release() {
    let f = Fixture::new();
    let before = f.world.cursor();
    let open = f.open("ready-retry");
    let journal = f.world.store.clone();
    assert!(open.retry_selected(journal.clone()).is_err());
    let registered = f.rt.block_on(readiness::activate(&f.db, &open));
    let mut evidence = readiness::observation(&open);
    let mut failed = open
        .ready(
            Arc::new(FailAfterInsert(journal.clone())),
            &evidence,
            &readiness::bindings(),
        )
        .unwrap();
    assert!(matches!(
        f.rt.block_on(failed.wait()),
        Err(durable::Error::Storage)
    ));
    assert_eq!(f.world.operation_events(&before).len(), 1);
    assert_eq!(
        f.row("ready-retry").status().unwrap(),
        durable::Status::Committing
    );
    evidence.stream_revision += 1;
    let mut altered = open
        .ready(journal.clone(), &evidence, &readiness::bindings())
        .unwrap();
    assert!(matches!(
        f.rt.block_on(altered.wait()),
        Err(durable::Error::Conflict(_))
    ));
    let mut cancelled = open
        .settle(journal.clone(), OfferOutcome::Cancelled)
        .unwrap();
    assert!(matches!(
        f.rt.block_on(cancelled.wait()),
        Err(durable::Error::Conflict(_))
    ));
    let done =
        f.rt.block_on(open.retry_selected(journal.clone()).unwrap().wait())
            .unwrap()
            .value;
    assert_eq!(done, f.row("ready-retry"));
    assert_eq!(done.status().unwrap(), durable::Status::Succeeded);
    assert_eq!(
        ready::details(done.outcome.as_deref()).unwrap()["stream_revision"],
        2
    );
    registered.publish(done).unwrap();
    assert!(open.retry_selected(journal).is_err());
    assert_eq!(f.world.operation_events(&before).len(), 2);
}

#[test]
fn unknown_is_not_reported_as_a_cancellation_or_as_an_interrupted_restart() {
    let f = Fixture::new();
    let open = f.open("uncertain");
    let active = readiness::register(&open);
    begin(&f, &open).unwrap();
    let (_, effect) = open.begun().unwrap();
    readiness::claim(&f.db, &open);
    let row = f.settle(&open, OfferOutcome::Unknown);
    assert_eq!(row.status().unwrap(), durable::Status::Unknown);
    active.publish(row).unwrap();
    let state =
        f.rt.block_on(f.db.read(move |r| r.effect(effect)))
            .unwrap()
            .value
            .unwrap();
    assert_eq!(state.state, durable::EffectState::Unknown);
    assert!(begin(&f, &open).is_err());
    let (unresolved, request) = independent(&f, "offer-1");
    let _retained = readiness::register(&unresolved);
    begin(&f, &unresolved).unwrap();
    readiness::claim(&f.db, &unresolved);
    let Fixture {
        world,
        request: _,
        db,
        rt,
        installation,
        _dir,
    } = f;
    let (world, db) = next_writer(world, db, Some(installation));
    let recover = || {
        rt.block_on(recover_unfinished(
            &db,
            world.store.clone(),
            chrono::Utc::now().timestamp_millis() as u64,
        ))
        .unwrap()
    };
    let recovered = recover();
    assert_eq!(recovered.closed.len(), 1);
    assert_eq!(recovered.closed[0].op, unresolved.op());
    assert_eq!(
        recovered.closed[0].status().unwrap(),
        durable::Status::Unknown
    );
    assert!(recover().closed.is_empty());
    let Reservation::Replay(replay) = rt
        .block_on(request.reserve(&db, world.store.clone()))
        .unwrap()
        .value
    else {
        panic!("a dispatched offer was reissued after restart")
    };
    assert_eq!(replay, recovered.closed[0]);
}

#[test]
fn malformed_historical_success_never_becomes_public_ready_details() {
    let valid = serde_json::json!({"streams":["mic"],"stream_revision":2,"participant_revision":4});
    let decode =
        |value: &serde_json::Value| ready::details(Some(&serde_json::to_vec(value).unwrap()));
    assert_eq!(decode(&valid).unwrap(), valid);
    assert!(ready::details(None).is_err());
    assert!(ready::details(Some(b"{")).is_err());
    for (name, value) in [
        ("streams", serde_json::json!(["mic", "mic"])),
        ("streams", serde_json::json!([])),
        ("streams", serde_json::json!([""])),
        ("stream_revision", serde_json::json!(0)),
        (
            "participant_revision",
            serde_json::json!(9007199254740992u64),
        ),
        ("private_consultation", serde_json::json!("hidden")),
    ] {
        let mut wrong = valid.clone();
        wrong[name] = value;
        assert!(decode(&wrong).is_err(), "{wrong}");
    }
}

#[test]
fn isolated_offer_receipts_require_one_exact_muted_profile() {
    let mut details = serde_json::json!({
        "streams":["mic"],"stream_revision":2,"participant_revision":4,
        "private_consultation":{"profile":"connect-private-audio-v1","operation_record_id":"original","prepared_muted":true}
    });
    let decode = |v: &serde_json::Value| ready::details(Some(&serde_json::to_vec(v).unwrap()));
    assert_eq!(decode(&details).unwrap(), details);
    details["private_consultation"]["prepared_muted"] = false.into();
    assert!(decode(&details).is_err());
    details["private_consultation"]["prepared_muted"] = true.into();
    details["handoff_preparation"] =
        serde_json::json!({"profile":"connect-handoff-preparation-v1","prepared_muted":true});
    assert!(decode(&details).is_err());
    details["private_consultation"] = serde_json::Value::Null;
    assert!(decode(&details).is_err());
    details
        .as_object_mut()
        .unwrap()
        .remove("private_consultation");
    assert_eq!(decode(&details).unwrap(), details);
    details["handoff_preparation"]["operation_record_id"] = "injected".into();
    assert!(decode(&details).is_err());
}
