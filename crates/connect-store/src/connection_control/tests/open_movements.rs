//! A movement whose media switch may have happened stays open until its owner
//! reports it. `unknown` is written only when nobody can report it any more,
//! and it is final. Controlled Core observations, no live media.
use super::*;
use crate::runtime_membership::topology::attempts::control;
use connect_protocol::transitions::{
    EffectState, OperationAction, OperationRecord, OperationState, OutgoingDisposition,
};

fn get(f: &Fixture, key: &str, operation: &str) -> OperationRecord {
    f.store
        .execute_operation_action(
            key,
            OperationAction::Get {
                operation_id: operation.into(),
            },
        )
        .unwrap()
}

/// What the owner holds. A deadline test outlives the reader's own key.
fn held(f: &Fixture, record: &str) -> OperationRecord {
    control::row(&f.store.connection().unwrap(), record, true)
        .unwrap()
        .unwrap()
        .record
}

fn cancel(f: &Fixture, key: &str, operation: &str) -> Value {
    f.store
        .execute_operation_action(
            key,
            OperationAction::Cancel {
                operation_id: format!("cancel-{operation}"),
                target_operation_id: operation.into(),
                reason: None,
            },
        )
        .unwrap()
        .result
        .unwrap()
}

fn finished_unknown(f: &Fixture, record: &str) -> bool {
    control::finished_unknown(&f.store.connection().unwrap(), record).unwrap()
}

fn unchanged_media(observed: &Value) -> connect_protocol::native_audience::AudienceMetadata {
    crate::native_stream_projection::unchanged_audience_metadata_for_test(observed)
}

fn assert_open(record: &OperationRecord) {
    assert_eq!(record.state, OperationState::Preparing);
    assert!(record.cancel_requested);
    assert_eq!(record.effects[0].state, EffectState::Submitting);
}

#[test]
fn a_cancelled_handoff_waits_past_its_deadline_for_the_exact_confirmation() {
    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let operation = origin.request().operation_id.clone();
    let lease = handoff_custody::prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let plan = lease.plan().unwrap();
    let attempt = handoff_custody::begin(&f, lease);
    let decision = cancel(&f, &f.admin, &operation);
    assert_eq!(decision["disposition"], "cancel_requested");
    assert_eq!(decision["state_at_decision"], "preparing");
    let open = get(&f, &f.admin, &operation);
    assert_open(&open);

    // No worker lease, deadline or recovery worker may answer for the switch.
    let clock = crate::test_clock::Clock::at(crate::now() + 61);
    assert_eq!(get(&f, &f.admin, &operation), open);
    drop(clock);
    let clock = crate::test_clock::Clock::at(open.expires_at.unwrap() + 1);
    let before = held(&f, origin.record_id());
    assert_eq!(f.store.recover_transition_work(100).unwrap(), 0);
    assert_eq!(held(&f, origin.record_id()), before);

    let observed = handoff_custody::observation(&sources, &origin, &plan);
    let media = unchanged_media(&observed);
    let receipt = attempt.applied(observed, media).unwrap();
    f.store.record_native_handoff_applied(&receipt).unwrap();
    assert_eq!(f.store.recover_transition_work(100).unwrap(), 0);
    let done = f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    assert_eq!(done.state, OperationState::Completed);
    assert!(done.cancel_requested);
    drop(clock);
    assert_eq!(get(&f, &f.admin, &operation), done);
}

#[test]
fn a_handoff_nobody_can_report_finishes_unknown_at_its_deadline() {
    for cancelled in [false, true] {
        let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
        let operation = origin.request().operation_id.clone();
        let lease = handoff_custody::prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
        let attempt = handoff_custody::begin(&f, lease);
        if cancelled {
            cancel(&f, &f.admin, &operation);
        }
        let open = get(&f, &f.admin, &operation);
        assert_eq!(open.state, OperationState::Preparing);
        let clock = crate::test_clock::Clock::at(open.expires_at.unwrap() + 1);
        assert_eq!(f.store.recover_transition_work(100).unwrap(), 0);
        // Its task ended without a report.
        drop(attempt);
        assert_eq!(f.store.recover_transition_work(100).unwrap(), 1);
        assert!(finished_unknown(&f, origin.record_id()));
        drop(clock);
        let finished = get(&f, &f.admin, &operation);
        assert_eq!(finished.state, OperationState::Unknown);
        assert_eq!(finished.effects[0].state, EffectState::Unknown);
    }
}

#[test]
fn a_finished_unknown_handoff_takes_no_later_result() {
    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let operation = origin.request().operation_id.clone();
    let receipt = handoff_roles::capture(&f, &sources, &origin, OutgoingDisposition::Observe);
    // Settle it as if nobody held the receipt, then bring the receipt back.
    let expires = get(&f, &f.admin, &operation).expires_at.unwrap();
    crate::runtime_membership::topology::attempts::reporter::lose_for_test(
        &f.store.connection().unwrap(),
        origin.record_id(),
    );
    let clock = crate::test_clock::Clock::at(expires + 1);
    assert_eq!(f.store.recover_transition_work(100).unwrap(), 1);
    drop(clock);
    let finished = get(&f, &f.admin, &operation);
    assert_eq!(finished.state, OperationState::Unknown);
    let written = f.count("durable_journal_facts");
    assert!(f.store.complete_native_handoff(&receipt).unwrap().is_none());
    assert_eq!(get(&f, &f.admin, &operation), finished);
    assert_eq!(f.count("durable_journal_facts"), written);
}

#[test]
fn a_handoff_that_changed_nothing_fails_and_gives_the_session_back() {
    for cancelled in [false, true] {
        let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
        let operation = origin.request().operation_id.clone();
        let next = |name: &str| {
            let mut command = handoff_reads::command(&f, &sources, OutgoingDisposition::Observe, 3);
            command.operation_id = name.into();
            f.store.admit_transition_command(&f.keys[0], command)
        };
        let audible = || {
            let pair = |to: usize, from: usize| {
                f.store
                    .try_native_media_read(&sources[to], Some(&sources[from]))
                    .is_ok()
            };
            [pair(0, 1), pair(1, 0), pair(1, 2), pair(2, 1)]
        };
        let before = audible();
        assert!(before[0] && before[1]);
        let lease = handoff_custody::prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
        // Nothing was submitted yet, so nothing can be proved about a switch.
        let plan = lease.plan().unwrap();
        let attempt = handoff_custody::begin(&f, lease);
        assert!(!audible()[0], "a submitted switch suspends the old pair");
        if cancelled {
            cancel(&f, &f.admin, &operation);
        }
        assert_eq!(next("too-early").unwrap_err().code, "conflict");

        f.store.record_native_handoff_not_applied(&attempt).unwrap();
        let done = get(&f, &f.admin, &operation);
        let expected = if cancelled {
            OperationState::Cancelled
        } else {
            OperationState::Failed
        };
        assert_eq!(done.state, expected);
        assert_eq!(done.effects[0].state, EffectState::Failed);
        assert_eq!(
            done.problem.as_ref().unwrap()["code"],
            "native-handoff-not-applied"
        );
        // Everybody hears whom they heard before.
        assert_eq!(audible(), before);
        // A repeated report writes nothing, and a late result is refused.
        let written = f.count("durable_journal_facts");
        f.store.record_native_handoff_not_applied(&attempt).unwrap();
        assert!(f.store.record_native_handoff_uncertain(&attempt).is_err());
        let observed = handoff_custody::observation(&sources, &origin, &plan);
        let media = unchanged_media(&observed);
        let receipt = attempt.applied(observed, media).unwrap();
        assert!(f.store.record_native_handoff_applied(&receipt).is_err());
        assert_eq!(f.count("durable_journal_facts"), written);
        // The next handoff may follow at once.
        next("after-it-failed").unwrap();

        let admin = f.admin.clone();
        let later = f.restart();
        let action = OperationAction::Get {
            operation_id: operation,
        };
        let read = later
            .store
            .execute_operation_action(&admin, action)
            .unwrap();
        assert_eq!(
            (read.state, &read.effects),
            (expected, &done.effects),
            "the journal replays the same end"
        );
    }
}

#[test]
fn a_final_unknown_is_not_changed_by_a_proof_that_comes_too_late() {
    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let operation = origin.request().operation_id.clone();
    let lease = handoff_custody::prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let attempt = handoff_custody::begin(&f, lease);
    f.store.record_native_handoff_uncertain(&attempt).unwrap();
    f.store.record_native_handoff_not_applied(&attempt).unwrap();
    assert!(finished_unknown(&f, origin.record_id()));
    assert_eq!(
        get(&f, &f.admin, &operation).effects[0].state,
        EffectState::Unknown
    );
}

#[test]
fn a_restart_finishes_a_cancelled_handoff_as_unknown() {
    let (f, sources, origin) = handoff_custody::fixture(OutgoingDisposition::Observe);
    let operation = origin.request().operation_id.clone();
    let lease = handoff_custody::prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let attempt = handoff_custody::begin(&f, lease);
    cancel(&f, &f.admin, &operation);
    assert_open(&get(&f, &f.admin, &operation));
    let admin = f.admin.clone();
    let next = f.restart();
    let finished = next
        .store
        .execute_operation_action(
            &admin,
            OperationAction::Get {
                operation_id: operation,
            },
        )
        .unwrap();
    assert_eq!(finished.state, OperationState::Unknown);
    assert!(finished.cancel_requested);
    assert!(
        control::finished_unknown(&next.store.connection().unwrap(), origin.record_id()).unwrap()
    );
    drop(attempt);
}

fn consultation() -> consultation_audiences::EstablishedFixture {
    consultation_audiences::established_fixture()
}

#[test]
fn a_cancelled_consultation_still_completes_on_its_confirmation() {
    let (f, _, _, origin, _, receipt) = consultation();
    let decision = cancel(&f, &f.keys[0], "native-consultation");
    assert_eq!(decision["disposition"], "cancel_requested");
    let open = get(&f, &f.keys[0], "native-consultation");
    assert_eq!(open.state, OperationState::Preparing);
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    control::APPLIED_ROW.set(None);
    let done = f.store.complete_native_consultation(&receipt).unwrap();
    assert_eq!(
        control::APPLIED_ROW.take(),
        Some("ORCH-OPERATION/abort-applied")
    );
    assert_eq!(done.state, OperationState::Completed);
    assert!(!finished_unknown(&f, origin.record_id()));
}

/// The deadline passes between the two saves. The first one decides.
#[test]
fn a_recorded_switch_completes_its_consultation_at_the_deadline() {
    for cancelled in [false, true] {
        let (f, _, _, origin, _, receipt) = consultation();
        if cancelled {
            cancel(&f, &f.keys[0], "native-consultation");
        }
        let open = get(&f, &f.keys[0], "native-consultation");
        assert_eq!(open.state, OperationState::Preparing);
        let clock = crate::test_clock::Clock::at(open.expires_at.unwrap() + 1);
        assert_eq!(f.store.recover_transition_work(100).unwrap(), 1);
        drop(clock);
        assert!(!finished_unknown(&f, origin.record_id()));
        let ended = get(&f, &f.keys[0], "native-consultation");
        assert_eq!(ended.state, OperationState::Completed);
        assert_eq!(ended.problem, None);
        assert_eq!(ended.cancel_requested, cancelled);
        // The late save finds what it wanted to say.
        let late = f.store.complete_native_consultation(&receipt).unwrap();
        assert_eq!(late, ended);
    }
}

/// The customer's key is revoked after the switch. The consultation is
/// completed in the ordinary way, and its result doesn't name the customer.
/// (Found by the adversarial review: such a customer is refused `unauthorized`.)
#[test]
fn a_completed_consultation_leaves_out_a_customer_whose_key_was_revoked() {
    let (f, .., receipt) = consultation();
    f.revoke_key(&f.keys[1]);
    let before = f.runtime_session().session.topology_revision;
    let done = f.store.complete_native_consultation(&receipt).unwrap();
    assert_eq!(done.state, OperationState::Completed);
    let kept = done.result.as_ref().unwrap()["retained_connection_ids"].clone();
    assert_eq!(kept.as_array().unwrap().len(), 1, "{kept}");
    assert_eq!(kept[0], done.connection_id.clone().unwrap());
    // The ordinary completion, which moves the Session on.
    assert_eq!(f.runtime_session().session.topology_revision, before + 1);
}

/// A consultation that is switched, and even completed, is not thereby heard.
/// Only the consultant's first private sound says so, and then for good.
#[test]
fn a_named_consultation_is_heard_only_after_its_first_private_sound() {
    use crate::transitions::private_execution::standing::{named, Floor};
    let (f, _, _, origin, _, receipt) = consultation();
    let heard = || {
        let c = f.store.connection().unwrap();
        let standing = named(&c, origin.record_id()).unwrap().unwrap();
        assert_eq!(standing.floor, Floor::Private);
        standing.heard
    };
    assert!(!heard(), "switched");
    f.store.complete_native_consultation(&receipt).unwrap();
    assert!(!heard(), "completed");
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    assert!(heard());
}

/// The second save is refused for good. The first one still decides, whatever
/// became of the talk, and the caller can be given back.
#[test]
fn a_consultation_whose_completion_is_refused_is_completed_from_its_switch() {
    for lost in [None, Some("cancelled"), Some("native-confirmation-lost")] {
        let fixture = consultation();
        let (f, .., receipt) = &fixture;
        if let Some(reason) = lost {
            f.store
                .record_native_consultation_interrupted(receipt, reason)
                .unwrap();
            let open = get(f, &f.keys[0], "native-consultation");
            assert_eq!(open.state, OperationState::Preparing, "{reason}");
            assert_eq!(open.effects[0].state, EffectState::Confirmed);
        }
        control::APPLIED_ROW.set(None);
        let done = f.store.settle_switched_consultation(receipt).unwrap();
        assert_eq!(control::APPLIED_ROW.take(), Some("ORCH-OPERATION/applied"));
        assert_eq!(done.state, OperationState::Completed);
        assert_eq!(done.problem, None);
        // Nobody was shown to be gone, so the result names the customer too.
        let kept = &done.result.as_ref().unwrap()["retained_connection_ids"];
        assert_eq!(kept.as_array().unwrap().len(), 2, "{kept}");
        assert_eq!(get(f, &f.keys[0], "native-consultation"), done);
        let again = f.store.settle_switched_consultation(receipt).unwrap();
        assert_eq!(control::APPLIED_ROW.take(), None);
        assert_eq!(again, done);
        assert_eq!(f.runtime_session().session.topology_revision, 3);
        let (f, command, key, ..) = consultation_returns::returning(fixture, 3);
        f.store.admit_transition_command(&key, command).unwrap();
    }
}

#[test]
fn a_consultation_settled_from_its_recorded_switch_takes_no_later_result() {
    let (f, _, _, origin, _, receipt) = consultation();
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    // Settle it as if nobody held the receipt, then bring the receipt back.
    let expires = get(&f, &f.keys[0], "native-consultation")
        .expires_at
        .unwrap();
    crate::runtime_membership::topology::attempts::reporter::lose_for_test(
        &f.store.connection().unwrap(),
        origin.record_id(),
    );
    let clock = crate::test_clock::Clock::at(expires + 1);
    assert_eq!(f.store.recover_transition_work(100).unwrap(), 1);
    drop(clock);
    // The journal knows that Core switched, so nothing is unknown.
    assert!(!finished_unknown(&f, origin.record_id()));
    let finished = get(&f, &f.keys[0], "native-consultation");
    assert_eq!(finished.state, OperationState::Completed);
    let late = f.store.complete_native_consultation(&receipt).unwrap();
    assert_eq!(late, finished);
    assert_eq!(get(&f, &f.keys[0], "native-consultation"), finished);
}

/// A consultation that ended unfinished after a cancellation, and its return.
fn cancelled_then_returned() -> (consultation_returns::ReturnFixture, OperationRecord) {
    let fixture = consultation();
    let (f, _, _, origin, _, receipt) = &fixture;
    cancel(f, &f.keys[0], "native-consultation");
    f.store
        .record_native_consultation_interrupted(receipt, "cancelled")
        .unwrap();
    let parent = f.store.complete_native_consultation(receipt).unwrap();
    assert_eq!(parent.state, OperationState::Completed);
    assert!(!finished_unknown(f, origin.record_id()));
    (consultation_returns::returning(fixture, 4), parent)
}

#[test]
fn a_completed_return_leaves_its_cancelled_consultation_completed() {
    let ((f, command, key, parent, sources), before) = cancelled_then_returned();
    let (lease, _) = consultation_returns::prepared(&f, command.clone(), &key, &sources);
    let plan = lease.plan().unwrap();
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    drop(read);
    // The return itself is cancelled after its switch, and still completes.
    let decision = cancel(&f, &key, &command.operation_id);
    assert_eq!(decision["disposition"], "cancel_requested");
    let open = get(&f, &key, &command.operation_id);
    assert_open(&open);
    let observed = consultation_returns::observation(&plan);
    let media = unchanged_media(&observed);
    let receipt = attempt.applied(observed, media).unwrap();
    f.store
        .record_native_consultation_return_applied(&receipt)
        .unwrap();
    f.retire_offer(&sources[3]);
    let done = f
        .store
        .complete_native_consultation_return(&receipt)
        .unwrap()
        .unwrap();
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(get(&f, &f.keys[0], "native-consultation"), before);
    assert!(!finished_unknown(&f, &parent));
    // The caller and the customer hear each other again.
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[0]))
        .is_ok());
}

#[test]
fn an_uncertain_cancelled_return_finishes_unknown_and_keeps_the_private_audience() {
    let (f, command, key, _, sources) = consultation_returns::fixture_full();
    let (lease, origin) = consultation_returns::prepared(&f, command.clone(), &key, &sources);
    let read = f
        .store
        .native_consultation_return_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_consultation_return(lease, read)
        .unwrap();
    drop(read);
    cancel(&f, &key, &command.operation_id);
    assert_open(&get(&f, &key, &command.operation_id));
    f.store
        .native_consultation_return_uncertain(&attempt)
        .unwrap();
    assert_eq!(
        get(&f, &key, &command.operation_id).state,
        OperationState::Unknown
    );
    assert!(finished_unknown(&f, origin.record_id()));
    assert!(f
        .store
        .try_native_media_read(&sources[1], Some(&sources[0]))
        .is_err());
}

#[test]
fn a_refused_return_leaves_the_consultation_private_and_another_may_follow() {
    for cancelled in [false, true] {
        let (f, command, key, _, sources) = consultation_returns::fixture_full();
        let private = || {
            let hears = |to: usize, from: usize| {
                f.store
                    .try_native_media_read(&sources[to], Some(&sources[from]))
                    .is_ok()
            };
            [hears(0, 3), hears(3, 0), hears(1, 0), hears(0, 1)]
        };
        let before = private();
        assert_eq!(before, [true, true, false, false]);
        let consultation = get(&f, &f.keys[0], "native-consultation");
        let (lease, _) = consultation_returns::prepared(&f, command.clone(), &key, &sources);
        let begun = |lease: crate::NativeConsultationReturnLease| {
            let read = f
                .store
                .native_consultation_return_attempt_read(&lease)
                .unwrap();
            f.store
                .begin_native_consultation_return(lease, read)
                .unwrap()
                .0
        };
        let plan = lease.plan().unwrap();
        let attempt = begun(lease);
        if cancelled {
            cancel(&f, &key, &command.operation_id);
        }
        f.store
            .record_native_consultation_return_not_applied(&attempt)
            .unwrap();
        let done = get(&f, &key, &command.operation_id);
        assert_eq!(
            done.state,
            if cancelled {
                OperationState::Cancelled
            } else {
                OperationState::Failed
            }
        );
        assert_eq!(done.effects[0].state, EffectState::Failed);
        assert_eq!(private(), before);
        assert_eq!(get(&f, &f.keys[0], "native-consultation"), consultation);

        // The late result of the refused return is not the next one's.
        let seen = consultation_returns::observation(&plan);
        let late = attempt
            .applied(seen.clone(), unchanged_media(&seen))
            .unwrap();
        let mut again = command.clone();
        again.operation_id = "return-again".into();
        let (lease, _) = consultation_returns::prepared(&f, again, &key, &sources);
        let plan = lease.plan().unwrap();
        let attempt = begun(lease);
        assert!(f
            .store
            .record_native_consultation_return_applied(&late)
            .is_err());
        let seen = consultation_returns::observation(&plan);
        let receipt = attempt
            .applied(seen.clone(), unchanged_media(&seen))
            .unwrap();
        f.store
            .record_native_consultation_return_applied(&receipt)
            .unwrap();
        assert_eq!(
            get(&f, &key, "return-again").effects[0].state,
            EffectState::Confirmed
        );
    }
}

fn begin_return(
    f: &Fixture,
    lease: &std::sync::Arc<crate::NativeConsultationReturnLease>,
) -> Result<crate::NativeConsultationReturnAttempt> {
    let read = f
        .store
        .native_consultation_return_attempt_read(lease)
        .unwrap();
    let begun = f.store.try_begin_native_consultation_return_with_wait(
        lease.clone(),
        read,
        lease.expires_at(),
        &crate::AuthorityWait::new(std::time::Duration::from_secs(5)),
    )?;
    Ok(begun.unwrap().0)
}

#[test]
fn a_return_whose_attempt_was_handed_out_is_never_called_unentered() {
    let (f, command, key, _, sources) = consultation_returns::fixture_full();
    let (lease, _) = consultation_returns::prepared(&f, command.clone(), &key, &sources);
    let lease = std::sync::Arc::new(lease);
    let attempt = begin_return(&f, &lease).unwrap();
    let refused = || {
        let settled = f.store.settle_unentered_native_consultation_return(&lease);
        assert_eq!(settled.unwrap_err().code, "forbidden");
        let open = get(&f, &key, &command.operation_id);
        assert_eq!(open.state, OperationState::Preparing);
    };
    refused();
    drop(attempt);
    refused();
}

#[test]
fn a_return_that_was_never_entered_fails_at_once() {
    for saved in [false, true] {
        let (f, command, key, _, sources) = consultation_returns::fixture_full();
        let (lease, _) = consultation_returns::prepared(&f, command.clone(), &key, &sources);
        let lease = std::sync::Arc::new(lease);
        if saved {
            // The begin was saved and its caller got an error instead.
            crate::transitions::private_execution::LOSE_ANSWER.set(true);
            assert!(begin_return(&f, &lease).is_err());
        }
        assert!(f
            .store
            .settle_unentered_native_consultation_return(&lease)
            .unwrap());
        let done = get(&f, &key, &command.operation_id);
        assert_eq!(done.state, OperationState::Failed);
        assert_eq!(
            done.problem.unwrap()["code"],
            if saved {
                "native-consultation-return-not-applied"
            } else {
                "native-consultation-return-preflight-stopped"
            }
        );
        // Still private, and the next return is accepted.
        assert!(f
            .store
            .try_native_media_read(&sources[0], Some(&sources[1]))
            .is_err());
        let mut again = command.clone();
        again.operation_id = "return-again".into();
        consultation_returns::prepared(&f, again, &key, &sources);
    }
}
