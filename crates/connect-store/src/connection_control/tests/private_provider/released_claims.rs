//! A movement that finished `unknown` keeps the Session for itself until the
//! exact end of what it left behind is captured. Its outcome never changes.
use super::*;
use crate::runtime_membership::topology::attempts::control;
use connect_protocol::transitions::{HoldTreatment, TransitionCommand, TransitionIntent};

/// Ask for another consultation with the same private pair.
fn consult(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    operation: &str,
) -> crate::Result<OperationRecord> {
    f.store.admit_transition_command(
        &f.keys[0],
        TransitionCommand {
            payload_extensions: Default::default(),
            operation_id: operation.into(),
            conversation_id: f.cid.clone(),
            session_id: "session".into(),
            connection_id: Some(sources[0].connection_id().into()),
            expected_revision: f.runtime_session().session.topology_revision,
            intent: TransitionIntent::Consult {
                retained_connid: sources[1].connection_id().into(),
                private_participants: vec![f.pids[0].clone(), f.pids[2].clone()],
                hold_treatment: HoldTreatment::Silence,
            },
        },
    )
}

/// Who holds the Session, with which generation, and whether it was given back.
fn holder(store: &Store, origin: &NativeConsultationOrigin) -> (String, u64, bool) {
    let c = store.connection().unwrap();
    let original = control::parent(&c, origin.record_id()).unwrap().unwrap();
    let claim = control::reservation(&c, &original.admission.tenant, "session", "session")
        .unwrap()
        .unwrap();
    (claim.record, claim.generation, claim.released)
}

fn refused(f: &Fixture, sources: &[Arc<NativeMediaOrigin>], operation: &str) {
    assert_eq!(consult(f, sources, operation).unwrap_err().code, "conflict");
}

/// The media preparation was stopped before anything was submitted. The
/// provider that was prepared for it is still there.
fn stopped() -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    NativeConsultationOrigin,
    PrivateProviderApplied,
) {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    let lease = f
        .store
        .prepare_native_consultation(
            read(&f, &sources, &candidate, &origin),
            media_plan(&origin, &sources, &candidate),
        )
        .unwrap()
        .unwrap();
    assert!(f
        .store
        .settle_native_consultation_preparation(&lease.preparation())
        .unwrap());
    assert_eq!(original(&f, &origin).state, OperationState::Unknown);
    (f, sources, origin, receipt)
}

#[test]
fn the_captured_provider_end_gives_the_session_back_and_keeps_the_outcome() {
    let (f, sources, origin, receipt) = stopped();
    let outcome = |f: &Fixture| {
        let record = original(f, &origin);
        (record.state, record.problem, record.result, record.effects)
    };
    let finished = outcome(&f);
    let (record, generation, released) = holder(&f.store, &origin);
    assert_eq!((record.as_str(), released), (origin.record_id(), false));
    refused(&f, &sources, "too-early");

    f.store.record_private_provider_closed(&receipt).unwrap();
    assert_eq!(outcome(&f), finished);
    assert_eq!(holder(&f.store, &origin), (record, generation, true));
    let next = consult(&f, &sources, "second-consultation").unwrap();
    assert_eq!(next.state, OperationState::Accepted);
    assert_eq!(
        holder(&f.store, &origin),
        (next.record_id.clone(), generation + 1, false)
    );

    // The same end reported again belongs to the first claim, not to this one.
    f.store.record_private_provider_closed(&receipt).unwrap();
    assert_eq!(
        holder(&f.store, &origin),
        (next.record_id, generation + 1, false)
    );
    refused(&f, &sources, "third-consultation");
    assert_eq!(outcome(&f), finished);
}

#[test]
fn a_submitted_switch_keeps_the_session_after_the_provider_ended() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    let lease = f
        .store
        .prepare_native_consultation(
            read(&f, &sources, &candidate, &origin),
            media_plan(&origin, &sources, &candidate),
        )
        .unwrap()
        .unwrap();
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    drop(read);
    f.store.native_consultation_uncertain(attempt).unwrap();
    cancel(&f, &origin, "cancel-uncertain");
    assert_eq!(original(&f, &origin).state, OperationState::Unknown);
    f.store.record_private_provider_closed(&receipt).unwrap();
    assert!(!holder(&f.store, &origin).2);
    refused(&f, &sources, "after-uncertain-switch");
}

#[test]
fn an_open_consultation_keeps_the_session_after_its_provider_ended() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let capture = created(&f, &context, "ended-while-open");
    f.store
        .record_private_provider_created_closed(&capture)
        .unwrap();
    let state = original(&f, &origin).state;
    assert!(!state.terminal() && state != OperationState::Unknown);
    assert!(!holder(&f.store, &origin).2);
    refused(&f, &sources, "while-still-open");
}

#[test]
fn an_instance_nobody_confirmed_keeps_the_session() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = unbusy(|| f.store.try_private_provider_read(&context));
    let attempt = f
        .store
        .begin_private_provider_context(context, read)
        .unwrap();
    f.store.private_provider_uncertain(&attempt).unwrap();
    let capture = attempt.created("found-after-uncertainty".into()).unwrap();
    f.store.record_private_provider_created(&capture).unwrap();
    f.store
        .record_private_provider_created_closed(&capture)
        .unwrap();
    cancel(&f, &origin, "cancel-found-instance");
    assert_eq!(original(&f, &origin).state, OperationState::Unknown);
    // Another instance may exist, so this end is not the end of all of them.
    assert!(!holder(&f.store, &origin).2);
    refused(&f, &sources, "after-unconfirmed-creation");
}

#[test]
fn a_restart_reads_the_same_claim_from_the_journal() {
    for closed in [false, true] {
        let (f, _, origin, receipt) = stopped();
        if closed {
            f.store.record_private_provider_closed(&receipt).unwrap();
        }
        let before = holder(&f.store, &origin);
        assert_eq!(before.2, closed);
        let next = f.restart();
        assert_eq!(holder(&next.store, &origin), before);
    }
}
