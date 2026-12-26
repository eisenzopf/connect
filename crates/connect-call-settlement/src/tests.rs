#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
use super::*;
use connect_orchestration::typed::Refusal;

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
        original_may_run: false,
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

/// One chart fact taken away from an otherwise complete decision.
type Without = (&'static str, fn(&mut GuardValues));

fn complete() -> GuardValues {
    GuardValues {
        event_custody_matches_fact_custody: true,
        fact_current_authority: true,
        fact_lost_call: true,
        event_now: Some(RINGING_OVER),
        fact_ringing_deadline: Some(RINGING_OVER),
        event_attributed_evidence: true,
        ..GuardValues::default()
    }
}

/// `release` checks most of these itself before it asks the chart, so only
/// the chart's own step can show that a guard left the row.
#[test]
fn the_chart_itself_refuses_a_decision_that_lacks_any_one_fact() {
    let release: [Without; 5] = [
        ("correlated", |f| {
            f.event_custody_matches_fact_custody = false
        }),
        ("currentAuthority", |f| f.fact_current_authority = false),
        ("lostCall", |f| f.fact_lost_call = false),
        ("ringingOver", |f| f.event_now = Some(RINGING_OVER - 1)),
        ("attributedEvidence", |f| {
            f.event_attributed_evidence = false
        }),
    ];
    let restart = &release[..3];
    let check = |source: State, event: Event, guards: &[Without]| {
        assert!(step(source, event, &complete()).is_ok(), "{event:?}");
        for (guard, remove) in guards {
            let mut facts = complete();
            remove(&mut facts);
            assert_eq!(
                step(source, event, &facts).err(),
                Some(Refusal::GuardRejected(guard)),
                "{event:?} without {guard}"
            );
        }
    };
    for outcome in OUTCOMES {
        let lost = call(outcome);
        check(
            lost.state(CapacityHold::Unknown),
            Event::CustodyRelease,
            &release,
        );
    }
    let connected = call(Outcome::Completed);
    for hold in [CapacityHold::Absent, CapacityHold::Released] {
        check(
            connected.state(hold),
            Event::OperationRestartConnected,
            &[restart[0], restart[2]],
        );
    }
    let unknown = call(Outcome::Unknown);
    for hold in [CapacityHold::Absent, CapacityHold::Released] {
        check(
            unknown.state(hold),
            Event::OperationRestartUnknown,
            &restart[..1],
        );
    }
}

const HERE: &str = "copy-here";

fn copied() -> CopiedCall<'static> {
    CopiedCall {
        accepted_by: Some("copy-original"),
        uncertain: true,
        released: false,
    }
}

fn stopped() -> CopyRequest {
    CopyRequest {
        authorized: true,
        original_stopped: true,
        taken_over: false,
        call_over: true,
        accepted_by_unknown: false,
        evidence: Attestation::new("cred_1", "The old machine is switched off").unwrap(),
    }
}

#[test]
fn a_copied_call_is_released_only_when_its_original_is_stopped() {
    let done = release_copied(&copied(), HERE, stopped()).unwrap();
    assert_eq!(done.evidence(), &stopped().evidence);
    let refused = |call: CopiedCall<'_>, here: &str, request| {
        release_copied(&call, here, request).unwrap_err()
    };
    let silent = CopyRequest {
        original_stopped: false,
        ..stopped()
    };
    assert_eq!(
        refused(copied(), HERE, silent),
        CopyRefused::OriginalNotStopped
    );
    let own = CopiedCall {
        accepted_by: Some(HERE),
        ..copied()
    };
    assert_eq!(refused(own, HERE, stopped()), CopyRefused::AcceptedHere);
    let known = CopiedCall {
        uncertain: false,
        ..copied()
    };
    assert_eq!(refused(known, HERE, stopped()), CopyRefused::NotUncertain);
    let again = CopiedCall {
        released: true,
        ..copied()
    };
    assert_eq!(
        refused(again, HERE, stopped()),
        CopyRefused::AlreadyReleased
    );
}

#[test]
fn a_call_or_copy_without_a_name_is_in_doubt() {
    for (accepted_by, here) in [
        (None, HERE),
        (Some(""), HERE),
        (Some("copy-original"), ""),
        (Some(""), ""),
    ] {
        let call = CopiedCall {
            accepted_by,
            ..copied()
        };
        assert_eq!(
            release_copied(&call, here, stopped()).unwrap_err(),
            CopyRefused::IdentityInDoubt
        );
    }
}

#[test]
fn a_caller_without_rights_learns_nothing_about_a_copied_call() {
    for call in [
        copied(),
        CopiedCall {
            accepted_by: None,
            ..copied()
        },
        CopiedCall {
            uncertain: false,
            released: true,
            ..copied()
        },
    ] {
        for original_stopped in [false, true] {
            let request = CopyRequest {
                authorized: false,
                original_stopped,
                ..stopped()
            };
            assert_eq!(
                release_copied(&call, HERE, request).unwrap_err(),
                CopyRefused::Forbidden
            );
        }
    }
}

#[test]
fn a_call_that_names_no_copy_needs_that_accepted_explicitly() {
    let unnamed = CopiedCall {
        accepted_by: None,
        ..copied()
    };
    let explicit = CopyRequest {
        accepted_by_unknown: true,
        ..stopped()
    };
    assert!(release_copied(&unnamed, HERE, explicit.clone()).is_ok());
    let running = CopyRequest {
        original_stopped: false,
        ..explicit.clone()
    };
    assert_eq!(
        release_copied(&unnamed, HERE, running).unwrap_err(),
        CopyRefused::OriginalNotStopped
    );
    assert_eq!(
        release_copied(&unnamed, "", explicit.clone()).unwrap_err(),
        CopyRefused::IdentityInDoubt
    );
    // It is no way around the name that a call does carry.
    for accepted_by in ["copy-original", HERE] {
        let named = CopiedCall {
            accepted_by: Some(accepted_by),
            ..copied()
        };
        assert_eq!(
            release_copied(&named, HERE, explicit.clone()).unwrap_err(),
            CopyRefused::AcceptedByKnown
        );
    }
}

#[test]
fn a_recorded_takeover_stands_in_for_the_statement_about_a_named_copy_only() {
    let silent = CopyRequest {
        original_stopped: false,
        taken_over: true,
        ..stopped()
    };
    assert!(release_copied(&copied(), HERE, silent.clone()).is_ok());
    let own = CopiedCall {
        accepted_by: Some(HERE),
        ..copied()
    };
    assert_eq!(
        release_copied(&own, HERE, silent.clone()).unwrap_err(),
        CopyRefused::AcceptedHere
    );
    let unnamed = CopiedCall {
        accepted_by: None,
        ..copied()
    };
    let explicit = CopyRequest {
        accepted_by_unknown: true,
        ..silent
    };
    assert_eq!(
        release_copied(&unnamed, HERE, explicit).unwrap_err(),
        CopyRefused::OriginalNotStopped
    );
}

#[test]
fn a_restored_copy_releases_nothing_until_an_operator_says_it_takes_over() {
    let asked = Request {
        original_may_run: true,
        ..request()
    };
    assert_eq!(
        release(&call(Outcome::Unknown), NOW, 10_000, asked).unwrap_err(),
        Refused::OriginalMayRun
    );
    assert!(release(&call(Outcome::Unknown), NOW, 10_000, request()).is_ok());
}

#[test]
fn a_dial_without_a_time_never_counts_as_long_ago() {
    let call = Call {
        sent_at: None,
        ..call(Outcome::Unknown)
    };
    assert_eq!(crate::release::ringing_over(&call), u64::MAX);
    assert_eq!(
        release(&call, NOW, u64::MAX, request()).unwrap_err(),
        Refused::NotLost
    );
}

/// The original is off, by either word, and the carrier may still ring.
#[test]
fn a_stopped_original_does_not_say_that_the_call_is_over() {
    for (original_stopped, taken_over) in [(true, false), (false, true), (true, true)] {
        let asked = CopyRequest {
            original_stopped,
            taken_over,
            call_over: false,
            ..stopped()
        };
        assert_eq!(
            release_copied(&copied(), HERE, asked).unwrap_err(),
            CopyRefused::CallMayRun
        );
    }
}

fn own() -> OwnLeg {
    OwnLeg {
        ended_runtime: true,
        uncertain: true,
        sent_at: Some(1_000),
        released: false,
    }
}

fn over() -> OwnRequest {
    OwnRequest {
        authorized: true,
        original_may_run: false,
        names_other_server: false,
        call_over: true,
        without_ring_limit: true,
        evidence: Attestation::new("cred_1", "Nobody is on this call any more").unwrap(),
    }
}

#[test]
fn an_own_leg_of_an_ended_runtime_is_released_once_ringing_must_be_over() {
    let decided = release_own(&own(), RINGING_OVER, over()).unwrap();
    assert_eq!(decided.at(), RINGING_OVER);
    assert!(decided.without_ring_limit());
    assert_eq!(
        release_own(&own(), RINGING_OVER - 1, over()),
        Err(OwnRefused::Call(Refused::TooEarly {
            until: RINGING_OVER
        }))
    );
}

#[test]
fn each_missing_fact_or_statement_keeps_an_own_leg_held() {
    use OwnRefused::{Call, CallMayRun, NamesOtherServer};
    let refused = |leg: fn(&mut OwnLeg), asked: fn(&mut OwnRequest), expected| {
        let (mut l, mut r) = (own(), over());
        leg(&mut l);
        asked(&mut r);
        assert_eq!(release_own(&l, u64::MAX, r), Err(expected));
    };
    refused(|_| {}, |r| r.authorized = false, Call(Refused::Forbidden));
    refused(|l| l.ended_runtime = false, |_| {}, Call(Refused::NotLost));
    refused(|l| l.uncertain = false, |_| {}, Call(Refused::NotLost));
    refused(|l| l.sent_at = None, |_| {}, Call(Refused::NotLost));
    refused(
        |l| l.released = true,
        |_| {},
        Call(Refused::AlreadyReleased),
    );
    refused(
        |_| {},
        |r| r.original_may_run = true,
        Call(Refused::OriginalMayRun),
    );
    refused(
        |_| {},
        |r| r.without_ring_limit = false,
        Call(Refused::RingLimitMismatch),
    );
    refused(|_| {}, |r| r.names_other_server = true, NamesOtherServer);
    refused(|_| {}, |r| r.call_over = false, CallMayRun);
}

fn dial() -> Dial<'static> {
    Dial {
        call: call(Outcome::Unknown),
        answered: false,
        answer_stored_first: true,
        dialled_by: Some("copy-here"),
        switched_on: true,
    }
}

#[test]
fn the_server_frees_an_unanswered_dial_from_the_exact_second_ringing_must_be_over() {
    let decide = |now| release_unanswered(&dial(), "copy-here", NOW, now);
    assert_eq!(decide(0), Err(Held::Until(RINGING_OVER)));
    assert_eq!(decide(RINGING_OVER - 1), Err(Held::Until(RINGING_OVER)));
    let decided = decide(RINGING_OVER).unwrap();
    assert_eq!((decided.at(), decided.ring_limit()), (RINGING_OVER, 180));
}

#[test]
fn each_missing_fact_keeps_a_dial_held_for_a_person() {
    type Break = fn(&mut Dial<'static>);
    let broken: [(Held, Break); 11] = [
        (Held::SwitchedOff, |d| d.switched_on = false),
        (Held::MayBeAnswered, |d| d.answered = true),
        // A dial from before the rule about the ACK.
        (Held::MayBeAnswered, |d| d.answer_stored_first = false),
        (Held::MayBeAnswered, |d| d.call.outcome = Outcome::Completed),
        (Held::NoRingLimit, |d| d.call.ring_limit = None),
        (Held::NotDialledHere, |d| d.dialled_by = Some("copy-before")),
        (Held::NotDialledHere, |d| d.dialled_by = None),
        (Held::NotLost, |d| d.call.retired = true),
        (Held::NotLost, |d| d.call.sent_at = None),
        (Held::NotLost, |d| d.call.runtime = NOW),
        (Held::AlreadyReleased, |d| d.call.released = true),
    ];
    for (held, change) in broken {
        let mut dial = dial();
        change(&mut dial);
        assert_eq!(
            release_unanswered(&dial, "copy-here", NOW, u64::MAX),
            Err(held)
        );
    }
    // A copy that does not know its own name frees nothing, also not a dial
    // that names nothing.
    let mut unnamed = dial();
    unnamed.dialled_by = Some("");
    assert_eq!(
        release_unanswered(&unnamed, "", NOW, u64::MAX),
        Err(Held::NotDialledHere)
    );
}
