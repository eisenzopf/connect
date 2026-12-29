//! Fail the job after the INSERT and before COMMIT. Its captured receipt
//! identifies exactly the key SQLite can reuse after the rollback.
use super::*;
use std::sync::OnceLock;

type Captured = Arc<OnceLock<durable::EffectKey>>;
thread_local! {
    static ROLLBACK: std::cell::RefCell<Option<Captured>> = const { std::cell::RefCell::new(None) };
}

pub(in crate::session_runtime::durable_binding) fn rollback_next() -> Option<Captured> {
    ROLLBACK.take()
}

fn rollback(f: &Fixture, accepted: &AcceptedRef, request: &ExternalAttempt) -> durable::EffectKey {
    let key = Captured::default();
    ROLLBACK.set(Some(key.clone()));
    assert_eq!(
        f.sink.begin_external(accepted, request),
        Err(DurableError::Unknown)
    );
    *key.get().unwrap()
}

fn effect(f: &Fixture, key: durable::EffectKey) -> Option<durable::EffectRecord> {
    f._runtime
        .block_on(f.durable.read(move |r| r.effect(key)))
        .unwrap()
        .value
}

#[test]
fn rollback_cannot_transfer_a_reused_effect_key_to_another_operation() {
    let f = fixture();
    let a = prepared_native(&f, "lost-a");
    let b = prepared_native(&f, "other-b");
    let abandoned = takeover("lost-a");
    let key = rollback(&f, &a, &abandoned);
    assert!(effect(&f, key).is_none());
    assert_eq!(
        stored(&f, "lost-a").state,
        durable::OperationState::Accepted
    );
    f.sink.begin_external(&b, &takeover("other-b")).unwrap();
    let actual = effect(&f, key).unwrap();
    assert_eq!(actual.op, stored(&f, "other-b").op);
    assert_eq!(actual.state, durable::EffectState::Submitting);
    assert_eq!(
        f.sink.begin_external(&a, &abandoned),
        Err(DurableError::Refused)
    );
    let done = f
        .sink
        .finish(&a, &Finish::Unknown, &[note(&owner())])
        .unwrap();
    assert_eq!(done.accepted, a);
    assert_eq!(done.state, DurableState::Failed);
    assert_eq!(effect(&f, key), Some(actual));
    let cancelled = f
        .sink
        .finish(&b, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(cancelled.state, DurableState::Cancelled);
    assert_eq!(effect(&f, key).unwrap().state, durable::EffectState::Failed);
    assert_eq!(f.entries().len(), 2);
}

#[test]
fn a_rolled_back_retry_keeps_the_previous_attempt_for_settlement_only() {
    let f = fixture();
    let a = prepared_native(&f, "rollover");
    let first = takeover("rollover");
    f.sink.begin_external(&a, &first).unwrap();
    let before = f
        ._runtime
        .block_on(f.durable.read(|r| r.unfinished_effects()))
        .unwrap()
        .value;
    assert_eq!(before.len(), 1);
    let second = ExternalAttempt {
        id: "rollover:takeover:2".into(),
        idempotency_key: "rollover:2".into(),
        ..first.clone()
    };
    let key = rollback(&f, &a, &second);
    assert!(effect(&f, key).is_none());
    assert_eq!(effect(&f, before[0].effect).as_ref(), Some(&before[0]));
    for stale in [&first, &second] {
        assert_eq!(f.sink.begin_external(&a, stale), Err(DurableError::Refused));
    }
    let third = ExternalAttempt {
        id: "rollover:takeover:3".into(),
        idempotency_key: "rollover:3".into(),
        ..first
    };
    f.sink.begin_external(&a, &third).unwrap();
    assert_eq!(
        effect(&f, before[0].effect).unwrap().state,
        durable::EffectState::Failed
    );
    assert_eq!(
        effect(&f, key).unwrap().state,
        durable::EffectState::Submitting
    );
    assert_eq!(
        f.sink.begin_external(&a, &second),
        Err(DurableError::Refused)
    );
    assert_eq!(
        f.sink
            .finish(&a, &Finish::Unknown, &[note(&owner())])
            .unwrap()
            .state,
        DurableState::Unknown
    );
    assert_eq!(
        effect(&f, key).unwrap().state,
        durable::EffectState::Unknown
    );
    assert_eq!(f.entries().len(), 1);
}

#[test]
fn admitted_cancel_after_nonpublication_respects_committing_even_on_restart() {
    use crate::session_runtime::durable_open::test_config;
    let f = fixture();
    let early = prepared_native(&f, "cancel-before-begin");
    let late = prepared_native(&f, "cancel-after-begin");
    f.sink
        .begin_external(&late, &takeover("cancel-after-begin"))
        .unwrap();
    let reason = Finish::Failed {
        problem: connect_media::replace::FinishProblem::NotPublished,
    };
    let signal = Finish::CancelledAfterNonpublication;
    for (accepted, expected) in [(&early, Finish::Cancelled), (&late, reason.clone())] {
        let done = f.sink.finish(accepted, &signal, &[note(&owner())]).unwrap();
        assert_eq!(done.outcome.as_ref(), Some(&expected));
        let replay = f.sink.finish(accepted, &signal, &[note(&owner())]).unwrap();
        assert_eq!(replay.outcome, done.outcome);
    }
    assert_eq!(f.entries().len(), 2);
    drop(f.sink);
    drop(f.journal);
    f.world.release_view();
    Arc::try_unwrap(f.durable).ok().unwrap().close();
    let db = Arc::new(
        durable::Durable::open(&f.dir.path().join("state.sqlite"), test_config(2)).unwrap(),
    );
    let world = f.world.reopen();
    world.install_history(&db, &f._runtime);
    let journal = Arc::new(TestJournal::new(world.store.clone()));
    let sink = DurableBinding::new(db, journal, f._runtime.handle().clone());
    let done = sink.stored(&late.key).unwrap().unwrap();
    assert_eq!(done.state, DurableState::Failed);
    assert_eq!(done.outcome, Some(reason));
    assert_eq!(
        sink.stored(&early.key).unwrap().unwrap().state,
        DurableState::Cancelled
    );
}
