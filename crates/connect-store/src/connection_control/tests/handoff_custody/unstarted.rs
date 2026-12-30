//! Reserve and Begin use the real installed attempt journal. No Core invocation.
use super::*;

#[test]
fn returned_worker_refuses_only_the_original_unsubmitted_reservation() {
    let disposition = OutgoingDisposition::Leave;
    let (f, sources, origin) = fixture(disposition);
    let lease = prepare(&f, &sources, &origin, disposition);
    let stale = prepare(&f, &sources, &origin, disposition);
    let before = status(&f, &origin);
    assert_eq!(before.state, OperationState::Preparing);
    assert_eq!(before.effects[0].state, EffectState::Prepared);

    assert!(f.store.refuse_unstarted_native_handoff(&lease).unwrap());
    let after = status(&f, &origin);
    assert_eq!(after.state, OperationState::Failed);
    assert_eq!(after.record_id, before.record_id);
    assert_eq!(after.revision, before.revision + 1);
    assert_eq!(
        after.causal_event_ids.len(),
        before.causal_event_ids.len() + 1
    );
    assert_eq!(
        after.problem,
        Some(json!({"source":"native-handoff","code":"conflict"}))
    );
    assert_eq!(after.effects.len(), 1);
    assert_eq!(after.effects[0].id, before.effects[0].id);
    assert_eq!(after.effects[0].state, EffectState::Cancelled);
    assert_eq!(after.effects[0].attempt, 0);
    assert_eq!(after.effects[0].submission_generation, 0);

    assert!(!f.store.refuse_unstarted_native_handoff(&lease).unwrap());
    assert!(f.store.native_handoff_attempt_read(&stale).is_err());
    assert_eq!(status(&f, &origin), after);
}

#[test]
fn returned_worker_cannot_overwrite_begin_or_an_uncertain_switch() {
    let disposition = OutgoingDisposition::Observe;
    let (f, sources, origin) = fixture(disposition);
    let lease = prepare(&f, &sources, &origin, disposition);
    let stale = prepare(&f, &sources, &origin, disposition);
    let attempt = begin(&f, lease);
    let started = status(&f, &origin);
    assert_eq!(started.effects[0].state, EffectState::Submitting);
    assert!(!f.store.refuse_unstarted_native_handoff(&stale).unwrap());
    assert_eq!(status(&f, &origin), started);

    f.store.record_native_handoff_uncertain(&attempt).unwrap();
    let unknown = status(&f, &origin);
    assert_eq!(unknown.state, OperationState::Unknown);
    assert!(!f.store.refuse_unstarted_native_handoff(&stale).unwrap());
    assert_eq!(status(&f, &origin), unknown);
}

#[test]
fn returned_worker_cannot_borrow_another_installation_or_replace_cancellation() {
    let disposition = OutgoingDisposition::Observe;
    let (f, sources, origin) = fixture(disposition);
    let lease = prepare(&f, &sources, &origin, disposition);
    let foreign = Fixture::new();
    assert!(!foreign
        .store
        .refuse_unstarted_native_handoff(&lease)
        .unwrap());
    assert_eq!(status(&f, &origin).state, OperationState::Preparing);

    cancel(&f, &origin);
    let cancelled = status(&f, &origin);
    assert_eq!(cancelled.state, OperationState::Cancelled);
    assert!(!f.store.refuse_unstarted_native_handoff(&lease).unwrap());
    assert_eq!(status(&f, &origin), cancelled);
}

#[test]
fn returned_worker_cannot_settle_under_a_revoked_controller_grant() {
    let disposition = OutgoingDisposition::Observe;
    let (f, sources, origin) = fixture(disposition);
    let lease = prepare(&f, &sources, &origin, disposition);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    let before = status(&f, &origin);
    match f.store.refuse_unstarted_native_handoff(&lease) {
        Err(error) => assert!(matches!(error.code.as_str(), "unauthorized" | "forbidden")),
        Ok(changed) => assert!(!changed),
    }
    assert_eq!(status(&f, &origin), before);
}
