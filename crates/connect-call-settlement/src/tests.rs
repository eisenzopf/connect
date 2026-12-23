#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
use super::*;

const OLD: &str = "runtime-old";
const NOW: &str = "runtime-now";
const OUTCOMES: [Outcome; 2] = [Outcome::Unknown, Outcome::Completed];

fn call(outcome: Outcome) -> Call<'static> {
    Call {
        runtime: OLD,
        revision: 5,
        outcome,
        sent_at: Some(1_000),
        ring_limit: Some(180),
        retired: false,
        released: false,
    }
}

fn request() -> Request {
    Request {
        authorized: true,
        expected_revision: 5,
        without_ring_limit: false,
        evidence: Attestation::new("cred_1", "The trunk console shows no call").unwrap(),
    }
}

/// 1000 + 180 + 32 + 32.
const RINGING_OVER: u64 = 1_244;

#[test]
fn a_lost_call_is_held_after_every_start_until_released() {
    for outcome in OUTCOMES {
        let mut lost = call(outcome);
        assert_eq!(restart(&lost, NOW), Ok(Some(Custody::Held)));
        assert_eq!(restart(&lost, "runtime-later"), Ok(Some(Custody::Held)));
        lost.released = true;
        assert_eq!(restart(&lost, NOW), Ok(Some(Custody::Released)));
        assert_eq!(restart(&lost, "runtime-later"), Ok(Some(Custody::Released)));
    }
}

#[test]
fn only_a_lost_call_is_held() {
    for outcome in OUTCOMES {
        let lost = call(outcome);
        let retired = Call {
            retired: true,
            ..lost
        };
        let unsent = Call {
            sent_at: None,
            ..lost
        };
        assert_eq!(restart(&retired, NOW), Ok(None));
        assert_eq!(restart(&unsent, NOW), Ok(None));
        assert_eq!(restart(&lost, OLD), Ok(None), "a call of this runtime");
    }
}

#[test]
fn a_release_on_a_call_that_was_never_lost_is_an_invalid_record() {
    let mut own = call(Outcome::Completed);
    own.released = true;
    assert_eq!(restart(&own, OLD), Err(InvalidRecord));
    own.sent_at = None;
    assert_eq!(restart(&own, NOW), Err(InvalidRecord));
}

#[test]
fn a_release_is_accepted_from_the_exact_second_ringing_must_be_over() {
    for outcome in OUTCOMES {
        let lost = call(outcome);
        assert_eq!(
            release(&lost, NOW, RINGING_OVER - 1, request()),
            Err(Refused::TooEarly {
                until: RINGING_OVER
            })
        );
        let accepted = release(&lost, NOW, RINGING_OVER, request()).unwrap();
        assert_eq!(accepted.at(), RINGING_OVER);
        assert_eq!(accepted.evidence().credential(), "cred_1");
        assert!(!accepted.without_ring_limit());
    }
}

#[test]
fn the_dials_own_ring_limit_sets_the_time() {
    let lost = Call {
        ring_limit: Some(20),
        ..call(Outcome::Unknown)
    };
    assert_eq!(
        release(&lost, NOW, 1_083, request()),
        Err(Refused::TooEarly { until: 1_084 })
    );
    assert!(release(&lost, NOW, 1_084, request()).is_ok());
}

#[test]
fn a_dial_without_a_ring_limit_needs_an_explicit_yes() {
    let lost = Call {
        ring_limit: None,
        ..call(Outcome::Unknown)
    };
    let yes = Request {
        without_ring_limit: true,
        ..request()
    };
    assert_eq!(
        release(&lost, NOW, RINGING_OVER, request()),
        Err(Refused::RingLimitMismatch)
    );
    assert!(release(&lost, NOW, RINGING_OVER, yes.clone())
        .unwrap()
        .without_ring_limit());
    assert_eq!(
        release(&lost, NOW, RINGING_OVER - 1, yes.clone()),
        Err(Refused::TooEarly {
            until: RINGING_OVER
        })
    );
    // The same yes about a call that had a limit is wrong, so it is refused.
    assert_eq!(
        release(&call(Outcome::Unknown), NOW, RINGING_OVER, yes),
        Err(Refused::RingLimitMismatch)
    );
}

#[test]
fn a_caller_without_rights_learns_nothing() {
    let stranger = Request {
        authorized: false,
        expected_revision: 1,
        ..request()
    };
    let released = Call {
        released: true,
        ..call(Outcome::Unknown)
    };
    let retired = Call {
        retired: true,
        ..released
    };
    for target in [call(Outcome::Unknown), released, retired] {
        for now in [0, RINGING_OVER] {
            assert_eq!(
                release(&target, NOW, now, stranger.clone()),
                Err(Refused::Forbidden)
            );
        }
    }
}

#[test]
fn a_call_that_is_not_lost_cannot_be_released() {
    let lost = call(Outcome::Completed);
    let retired = Call {
        retired: true,
        ..lost
    };
    let unsent = Call {
        sent_at: None,
        ..lost
    };
    for (target, runtime) in [
        (lost, OLD),
        (lost, ""),
        (
            Call {
                runtime: "",
                ..lost
            },
            NOW,
        ),
        (retired, NOW),
        (unsent, NOW),
    ] {
        assert_eq!(
            release(&target, runtime, u64::MAX, request()),
            Err(Refused::NotLost)
        );
    }
}

#[test]
fn a_stale_or_second_decision_is_refused() {
    let lost = call(Outcome::Unknown);
    let stale = Request {
        expected_revision: 4,
        ..request()
    };
    assert_eq!(
        release(&lost, NOW, RINGING_OVER, stale),
        Err(Refused::StaleRevision)
    );
    let released = Call {
        released: true,
        ..lost
    };
    assert_eq!(
        release(&released, NOW, RINGING_OVER, request()),
        Err(Refused::AlreadyReleased)
    );
}

#[test]
fn a_time_past_the_end_of_the_clock_never_wraps() {
    let lost = Call {
        sent_at: Some(u64::MAX - 10),
        ..call(Outcome::Unknown)
    };
    assert_eq!(
        release(&lost, NOW, u64::MAX - 1, request()),
        Err(Refused::TooEarly { until: u64::MAX })
    );
}

#[test]
fn an_attestation_is_bounded_text_from_a_named_credential() {
    let longest = "x".repeat(512);
    assert!(Attestation::new("c", &longest).is_ok());
    for (credential, text) in [
        ("", "text"),
        ("c", ""),
        ("c", "two\nlines"),
        ("c", "nul\0"),
        ("c", "next\u{85}line"),
        ("c", &"x".repeat(513)),
        // 512 characters, but 1024 bytes.
        ("c", &"é".repeat(512)),
    ] {
        assert_eq!(Attestation::new(credential, text), Err(InvalidAttestation));
    }
}
