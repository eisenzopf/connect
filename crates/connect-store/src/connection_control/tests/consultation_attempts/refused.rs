//! The media engine refused a submitted consultation before its first effect,
//! or was never entered. Nobody is in private, and the caller is heard again.
use super::*;

fn cancel(f: &Fixture) {
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-refused".into(),
                target_operation_id: "native-consultation".into(),
                reason: None,
            },
        )
        .unwrap();
}

fn heard(f: &Fixture, sources: &[Arc<NativeMediaOrigin>]) -> bool {
    f.store
        .try_native_media_read(&sources[0], Some(&sources[1]))
        .is_ok_and(|read| !read.target().publication_suspended)
}

#[test]
fn a_consultation_that_changed_nothing_fails_and_the_caller_is_heard_again() {
    for cancelled in [false, true] {
        let (f, sources, _, origin) = fixture();
        assert!(heard(&f, &sources));
        let attempt = begin(&f, prepare(&f, &sources, &origin));
        assert!(!heard(&f, &sources));
        if cancelled {
            cancel(&f);
            assert_eq!(status(&f).state, OperationState::Preparing);
        }
        f.store
            .record_native_consultation_not_applied(&attempt)
            .unwrap();
        let done = status(&f);
        assert_eq!(
            done.state,
            if cancelled {
                OperationState::Cancelled
            } else {
                OperationState::Failed
            }
        );
        assert_eq!(done.effects.len(), 1);
        assert_eq!(done.effects[0].state, EffectState::Failed);
        assert_eq!(done.effects[0].attempt, 1);
        if !cancelled {
            assert_eq!(
                done.problem.as_ref().unwrap()["code"],
                "native-consultation-not-applied"
            );
        }
        assert!(heard(&f, &sources));
        // The consultant's leg was prepared for this original alone.
        assert!(f
            .store
            .try_native_media_read(&sources[2], Some(&sources[1]))
            .is_err());

        // A repeated report writes nothing, and a late result is refused.
        let written = f.count("durable_journal_facts");
        f.store
            .record_native_consultation_not_applied(&attempt)
            .unwrap();
        let seen = observed(&plan(&sources, &origin));
        let media = crate::native_stream_projection::unchanged_audience_metadata_for_test(&seen);
        let receipt = attempt.applied(seen, media).unwrap();
        assert!(f
            .store
            .record_native_consultation_applied(&receipt)
            .is_err());
        assert_eq!(f.count("durable_journal_facts"), written);
        assert_eq!(status(&f), done);

        let key = f.keys[0].clone();
        let later = f.restart();
        let action = OperationAction::Get {
            operation_id: "native-consultation".into(),
        };
        let read = later.store.execute_operation_action(&key, action).unwrap();
        assert_eq!((read.state, read.effects), (done.state, done.effects));
    }
}

#[test]
fn a_reader_finishes_what_an_interrupted_report_left() {
    for by_status in [false, true] {
        let (f, sources, _, origin) = fixture();
        let attempt = begin(&f, prepare(&f, &sources, &origin));
        // The report stops after its first fact.
        assert!(f
            .store
            .mark_private_switch_unchanged(&attempt.proof())
            .unwrap()
            .is_some());
        if !by_status {
            assert_eq!(f.store.recover_transition_work(10).unwrap(), 1);
        }
        let done = status(&f);
        assert_eq!(done.state, OperationState::Failed);
        assert_eq!(
            done.problem.unwrap()["code"],
            "native-consultation-not-applied"
        );
        assert!(heard(&f, &sources));
    }
}

/// The media engine may have switched, so nothing opens the private floor
/// again: no cancellation, no deadline, and no proof that comes too late.
#[test]
fn a_consultation_that_ended_unknown_is_not_changed_by_a_late_proof() {
    for cancelled in [false, true] {
        let (f, sources, _, origin) = fixture();
        let attempt = begin(&f, prepare(&f, &sources, &origin));
        if cancelled {
            cancel(&f);
            assert_eq!(status(&f).state, OperationState::Preparing);
            assert!(!heard(&f, &sources));
        }
        crate::runtime_membership::topology::attempts::reporter::lose_for_test(
            &f.store.connection().unwrap(),
            origin.record_id(),
        );
        let expires = status(&f).expires_at.unwrap();
        let clock = crate::test_clock::Clock::at(expires + 1);
        f.store.recover_transition_work(10).unwrap();
        drop(clock);
        let done = status(&f);
        assert_eq!(done.state, OperationState::Unknown);
        f.store
            .record_native_consultation_not_applied(&attempt)
            .unwrap();
        assert_eq!(status(&f), done);
        assert!(!heard(&f, &sources));
    }
}

/// The begin was saved and its caller got an error instead of the attempt.
#[test]
fn a_begin_whose_answer_was_lost_ends_as_unchanged() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let proof = lease.preparation();
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    crate::transitions::private_execution::LOSE_ANSWER.set(true);
    assert!(f.store.begin_native_consultation(lease, read).is_err());
    assert!(!f
        .store
        .settle_native_consultation_preparation(&proof)
        .unwrap());
    let settle = || f.store.settle_unentered_native_consultation(&proof);
    assert!(settle().unwrap());
    let done = status(&f);
    assert_eq!(done.state, OperationState::Failed);
    assert_eq!(done.effects[0].state, EffectState::Failed);
    assert!(heard(&f, &sources));
    assert!(!settle().unwrap());
}

/// Whoever got the attempt may have entered the media engine. That stays true
/// when the attempt, or the receipt made from it, is lost.
#[test]
fn a_consultation_whose_attempt_was_handed_out_is_never_called_unentered() {
    for switched in [false, true] {
        let (f, sources, _, origin) = fixture();
        let lease = prepare(&f, &sources, &origin);
        let proof = lease.preparation();
        let attempt = begin(&f, lease);
        let refused = || {
            let settled = f.store.settle_unentered_native_consultation(&proof);
            assert_eq!(settled.unwrap_err().code, "forbidden");
            assert_eq!(status(&f).state, OperationState::Preparing);
            assert!(!heard(&f, &sources));
        };
        refused();
        if switched {
            let seen = observed(&plan(&sources, &origin));
            let media =
                crate::native_stream_projection::unchanged_audience_metadata_for_test(&seen);
            drop(attempt.applied(seen, media).unwrap());
        } else {
            drop(attempt);
        }
        refused();
        let expires = status(&f).expires_at.unwrap();
        let clock = crate::test_clock::Clock::at(expires + 1);
        f.store.recover_transition_work(10).unwrap();
        drop(clock);
        assert_eq!(status(&f).state, OperationState::Unknown);
        assert!(!heard(&f, &sources));
    }
}

#[test]
fn only_the_exact_attempt_can_say_that_nothing_changed() {
    let (f, sources, _, origin) = fixture();
    let attempt = begin(&f, prepare(&f, &sources, &origin));
    for part in ["attempt", "effect", "digest", "runtime"] {
        let mut proof = attempt.proof();
        match part {
            "attempt" => proof.attempt = "another",
            "effect" => proof.effect = "another",
            "digest" => proof.digest = "another",
            _ => proof.runtime = "another",
        }
        let refused = f.store.record_private_switch_not_applied(proof);
        assert_eq!(refused.unwrap_err().code, "forbidden", "{part}");
    }
    assert_eq!(status(&f).state, OperationState::Preparing);
    assert!(!heard(&f, &sources));
}

#[test]
fn a_recorded_switch_cannot_be_called_unchanged_later() {
    let (f, sources, _, origin) = fixture();
    let lease = prepare(&f, &sources, &origin);
    let proof = lease.preparation();
    let attempt = begin(&f, lease);
    let seen = observed(&plan(&sources, &origin));
    let media = crate::native_stream_projection::unchanged_audience_metadata_for_test(&seen);
    let receipt = attempt.applied(seen, media).unwrap();
    f.store
        .record_native_consultation_applied(&receipt)
        .unwrap();
    drop(receipt);
    let refused = f.store.settle_unentered_native_consultation(&proof);
    assert_eq!(refused.unwrap_err().code, "forbidden");
    assert_eq!(status(&f).effects[0].state, EffectState::Confirmed);
    assert!(!heard(&f, &sources));
}
