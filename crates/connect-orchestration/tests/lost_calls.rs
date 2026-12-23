#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! Rules for a telephone call lost in a restart (ALIGN-029). Its outcome and
//! what it holds are separate facts. Only a person's decision ends the hold, or
//! the server's own for a dial that nobody answered.
use std::collections::BTreeSet;

use connect_orchestration::{
    typed::{
        connection_selection::{step, CapacityHold, Event, GuardValues, OperationEffect, State},
        Refusal,
    },
    Effect, RUNTIME_EXCLUDED_ROWS,
};
use serde_json::Value;

const CHART: &str = include_str!("../../../orchestration/connect.yaml");
const HOLD: &str = "Capacity.hold";

/// Rows the runtime can still run, that can fire while the hold is `hold` and
/// give it another value. States of other regions and all guards are ignored,
/// so this finds at least every real step.
fn leaves(chart: &Value, hold: &str) -> BTreeSet<(String, String)> {
    chart["transitions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| !RUNTIME_EXCLUDED_ROWS.contains(&row["id"].as_str().unwrap()))
        .filter(|row| {
            row["from"][HOLD]
                .as_array()
                .is_none_or(|from| from.contains(&Value::from(hold)))
        })
        .filter_map(|row| Some((row, row["assign"][HOLD].as_str()?)))
        .filter(|(_, to)| *to != hold)
        .map(|(row, to)| (row["id"].as_str().unwrap().to_owned(), to.to_owned()))
        .collect()
}

/// This covers paths of any length: if the only steps out of `unknown` are the
/// three releases, and `released` has no step out, then no sequence of
/// events reaches another value by another way.
#[test]
fn an_unknown_hold_ends_only_through_a_release() {
    let chart: Value = serde_json::from_str(CHART).unwrap();
    assert_eq!(
        leaves(&chart, "unknown"),
        BTreeSet::from(
            [
                "ORCH-OPERATION/custody-release",
                "ORCH-OPERATION/custody-release-copy",
                "ORCH-OPERATION/custody-release-unanswered",
            ]
            .map(|row| (row.to_owned(), "released".to_owned()))
        )
    );
    assert_eq!(leaves(&chart, "released"), BTreeSet::new());
}

#[test]
fn a_release_never_assigns_an_outcome() {
    let chart: Value = serde_json::from_str(CHART).unwrap();
    for row in chart["transitions"].as_array().unwrap() {
        if row["assign"][HOLD] == "released" || row["from"][HOLD] == serde_json::json!(["released"])
        {
            assert!(row["assign"]["Operation.effect"].is_null(), "{}", row["id"]);
        }
    }
}

fn lost(effect: OperationEffect, hold: CapacityHold) -> State {
    State {
        operation_effect: effect,
        capacity_hold: hold,
        ..State::default()
    }
}

const RINGING_OVER: u64 = 244;

/// Every fact that a release needs, at the first moment it is allowed.
fn allowed() -> GuardValues {
    GuardValues {
        event_custody_matches_fact_custody: true,
        fact_current_authority: true,
        fact_lost_call: true,
        event_attributed_evidence: true,
        event_now: Some(RINGING_OVER),
        fact_ringing_deadline: Some(RINGING_OVER),
        ..GuardValues::default()
    }
}

#[test]
fn an_attributed_release_ends_the_hold_and_keeps_the_outcome() {
    for effect in [OperationEffect::Unknown, OperationEffect::Applied] {
        let state = lost(effect, CapacityHold::Unknown);
        let (next, row) = step(state, Event::CustodyRelease, &allowed()).unwrap();
        assert_eq!(next, lost(effect, CapacityHold::Released));
        assert_eq!(row.effects, [Effect::JournalRecordCustodyRelease]);
        // A second decision finds nothing to end.
        assert_eq!(
            step(next, Event::CustodyRelease, &allowed()).unwrap_err(),
            Refusal::OutOfState
        );
    }
}

#[test]
fn a_release_needs_every_one_of_its_conditions() {
    type Break = fn(&mut GuardValues);
    let broken: [(&str, Break); 6] = [
        ("correlated", |g| {
            g.event_custody_matches_fact_custody = false
        }),
        ("currentAuthority", |g| g.fact_current_authority = false),
        ("lostCall", |g| g.fact_lost_call = false),
        ("ringingOver", |g| g.event_now = Some(RINGING_OVER - 1)),
        // A dial made before the ring limit existed has no known end.
        ("ringingOver", |g| g.fact_ringing_deadline = None),
        ("attributedEvidence", |g| {
            g.event_attributed_evidence = false
        }),
    ];
    for effect in [OperationEffect::Unknown, OperationEffect::Applied] {
        for (guard, change) in broken {
            let mut facts = allowed();
            change(&mut facts);
            let state = lost(effect, CapacityHold::Unknown);
            assert_eq!(
                step(state, Event::CustodyRelease, &facts).unwrap_err(),
                Refusal::GuardRejected(guard)
            );
        }
    }
}

#[test]
fn a_restart_holds_a_lost_connected_call_but_not_an_ordinary_finished_one() {
    let finished = lost(OperationEffect::Applied, CapacityHold::Absent);
    let ordinary = GuardValues {
        event_custody_matches_fact_custody: true,
        ..GuardValues::default()
    };
    assert_eq!(
        step(finished, Event::OperationRestartConnected, &ordinary).unwrap_err(),
        Refusal::GuardRejected("lostCall")
    );
    let call = GuardValues {
        fact_lost_call: true,
        ..ordinary
    };
    let (held, row) = step(finished, Event::OperationRestartConnected, &call).unwrap();
    assert_eq!(held, lost(OperationEffect::Applied, CapacityHold::Unknown));
    assert!(row.effects.is_empty(), "a restart sends nothing");
}

#[test]
fn a_released_call_stays_released_at_every_restart() {
    let call = GuardValues {
        event_custody_matches_fact_custody: true,
        fact_lost_call: true,
        ..GuardValues::default()
    };
    for (effect, event) in [
        (OperationEffect::Unknown, Event::OperationRestartUnknown),
        (OperationEffect::Applied, Event::OperationRestartConnected),
    ] {
        let released = lost(effect, CapacityHold::Released);
        let (next, row) = step(released, event, &call).unwrap();
        assert_eq!(next, released);
        assert!(row.effects.is_empty(), "a restart sends nothing");
    }
}

#[test]
fn the_ringing_bound_is_one_exact_tick() {
    use connect_orchestration::typed::connection_selection::Guards;
    let mut facts = allowed();
    assert!(facts.ringing_over(Event::CustodyRelease));
    facts.fact_ringing_deadline = Some(u64::MAX);
    facts.event_now = Some(u64::MAX - 1);
    assert!(!facts.ringing_over(Event::CustodyRelease));
}

/// Every fact that ends the hold of a call another copy accepted.
fn copied() -> GuardValues {
    GuardValues {
        event_custody_matches_fact_custody: true,
        fact_current_authority: true,
        fact_accepted_elsewhere: true,
        event_original_stopped: true,
        event_call_over: true,
        event_attributed_evidence: true,
        ..GuardValues::default()
    }
}

#[test]
fn a_copied_call_needs_the_original_stopped_and_never_a_time() {
    type Break = fn(&mut GuardValues);
    let broken: [(&str, Break); 6] = [
        ("correlated", |g| {
            g.event_custody_matches_fact_custody = false
        }),
        ("currentAuthority", |g| g.fact_current_authority = false),
        ("acceptedElsewhere", |g| g.fact_accepted_elsewhere = false),
        ("originalStopped", |g| g.event_original_stopped = false),
        ("callOver", |g| g.event_call_over = false),
        ("attributedEvidence", |g| {
            g.event_attributed_evidence = false
        }),
    ];
    let state = lost(OperationEffect::Unknown, CapacityHold::Unknown);
    let (next, row) = step(state, Event::CustodyReleaseCopy, &copied()).unwrap();
    assert_eq!(next, lost(OperationEffect::Unknown, CapacityHold::Released));
    assert_eq!(row.effects, [Effect::JournalRecordCustodyRelease]);
    for (guard, change) in broken {
        // Ringing that must be over does not stand in for anything here.
        let mut facts = GuardValues {
            fact_lost_call: true,
            event_now: Some(u64::MAX),
            fact_ringing_deadline: Some(0),
            ..copied()
        };
        change(&mut facts);
        assert_eq!(
            step(state, Event::CustodyReleaseCopy, &facts).unwrap_err(),
            Refusal::GuardRejected(guard)
        );
    }
    // Neither release accepts the statement made for the other.
    assert!(step(state, Event::CustodyRelease, &copied()).is_err());
    assert!(step(state, Event::CustodyReleaseCopy, &allowed()).is_err());
}

/// Every fact that ends the hold of a dial that nobody answered.
fn unanswered() -> GuardValues {
    GuardValues {
        event_custody_matches_fact_custody: true,
        fact_lost_call: true,
        event_now: Some(RINGING_OVER),
        fact_ringing_deadline: Some(RINGING_OVER),
        fact_unanswered: true,
        fact_dialled_here: true,
        ..GuardValues::default()
    }
}

#[test]
fn the_servers_own_release_needs_a_dial_that_nobody_answered() {
    type Break = fn(&mut GuardValues);
    let broken: [(&str, Break); 6] = [
        ("correlated", |g| {
            g.event_custody_matches_fact_custody = false
        }),
        ("lostCall", |g| g.fact_lost_call = false),
        ("ringingOver", |g| g.event_now = Some(RINGING_OVER - 1)),
        ("ringingOver", |g| g.fact_ringing_deadline = None),
        ("unanswered", |g| g.fact_unanswered = false),
        ("dialledHere", |g| g.fact_dialled_here = false),
    ];
    let state = lost(OperationEffect::Unknown, CapacityHold::Unknown);
    let event = Event::CustodyReleaseUnanswered;
    let (next, row) = step(state, event, &unanswered()).unwrap();
    assert_eq!(next, lost(OperationEffect::Unknown, CapacityHold::Released));
    assert_eq!(row.effects, [Effect::JournalRecordCustodyRelease]);
    for (guard, change) in broken {
        // No statement of a person stands in for a missing fact.
        let mut facts = GuardValues {
            fact_current_authority: true,
            event_attributed_evidence: true,
            event_original_stopped: true,
            event_call_over: true,
            ..unanswered()
        };
        change(&mut facts);
        assert_eq!(
            step(state, event, &facts).unwrap_err(),
            Refusal::GuardRejected(guard)
        );
    }
    // A connected call is never freed this way, and a person's release still
    // needs the person.
    let connected = lost(OperationEffect::Applied, CapacityHold::Unknown);
    assert_eq!(
        step(connected, event, &unanswered()).unwrap_err(),
        Refusal::OutOfState
    );
    assert!(step(state, Event::CustodyRelease, &unanswered()).is_err());
    assert!(step(state, Event::CustodyReleaseCopy, &unanswered()).is_err());
}
