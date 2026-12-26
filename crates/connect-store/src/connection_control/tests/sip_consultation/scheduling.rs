//! Scheduling/execution lane isolation only, never allocation or media authority.
use super::*;

#[test]
fn reserved_sip_metadata_excludes_generic_execution_and_compensation_before_any_child() {
    let (f, root, policy) = fixture();
    f.store.reserve_sip_consultation_leg(&root, policy).unwrap();
    let before = counts(&f);
    assert!(f
        .store
        .claim_transition(&f.admin, &root.request().operation_id, 60)
        .unwrap()
        .is_none());
    assert_eq!(counts(&f), before);
    use crate::runtime_membership::topology::attempts::control;
    use connect_protocol::transitions::OperationState;
    let unclaimed = |expected| {
        let c = f.store.connection().unwrap();
        let row = control::row(&c, root.record_id(), false).unwrap().unwrap();
        assert_eq!(row.record.state, expected);
        assert!(row.worker.is_none() && row.runtime.is_none() && row.lease_until.is_none());
        let Slot::Issued(slot) = slot(&c, root.record_id()).unwrap() else {
            panic!()
        };
        assert!(!slot.linked && !slot.discarded);
    };
    unclaimed(OperationState::Accepted);
    // Simulate an uncertain projection without creating a child or a generic
    // lease. Only the original signed movement may attempt reconciliation.
    control::uncertain_projection_for_test(&f.store, root.record_id());
    unclaimed(OperationState::Unknown);
    assert_eq!(
        f.store
            .claim_transition_cleanup(&f.admin, &root.request().operation_id, 60)
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    unclaimed(OperationState::Unknown);
    assert_eq!(counts(&f), before);
}

#[test]
fn sip_ready_hint_refuses_public_sibling_and_unobserved_ready_metadata_without_effects() {
    let (f, root, policy) = fixture();
    assert!(!f
        .store
        .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
        .unwrap());
    let candidate = f.store.reserve_sip_consultation_leg(&root, policy).unwrap();
    assert!(!f
        .store
        .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
        .unwrap());
    let child = f
        .store
        .prepare_private_initial_telephone(&candidate)
        .unwrap();
    let _signal = initial::signaling(&f, &child);
    let before = counts(&f);
    crate::transitions::private_execution::sip::fixture::unobserved_ready(
        &f.store,
        root.record_id(),
    );
    assert!(!f
        .store
        .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
        .unwrap());
    assert_eq!(counts(&f), before);
}

#[test]
fn native_ready_hint_still_requires_the_original_registered_private_candidate() {
    let (f, sources, _, root) = consultation_reads::fixture();
    assert!(!f
        .store
        .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
        .unwrap());
    let candidate = consultation_audiences::candidate(&f, &root);
    assert_ne!(candidate.connection_id(), sources[2].connection_id());
    assert!(f
        .store
        .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
        .unwrap());
    f.retire_offer(&candidate);
    assert!(!f
        .store
        .native_consultation_has_ready_leg(&f.keys[0], root.record_id())
        .unwrap());
}
