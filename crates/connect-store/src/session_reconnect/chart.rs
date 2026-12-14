//! The frozen physical-loss boundary survives a restart. Before ending, compare
//! the candidate read by the wake worker with the boundary under writer custody.
use super::*;
use connect_orchestration::typed::{
    connection_selection::{Event, GuardValues, Guards},
    presence::{grace, Engagement, GraceChange},
    Refusal,
};

pub(super) fn in_time(now: i64, deadline: i64) -> bool {
    GuardValues {
        event_now: now.try_into().ok(),
        fact_grace_deadline: deadline.try_into().ok(),
        ..Default::default()
    }
    .grace_in_time(Event::SessionReconnected)
}

pub(super) fn expiry(
    sid: &str,
    owner: &str,
    candidate: Option<i64>,
    current: i64,
    now: i64,
    pending: bool,
) -> Result<bool> {
    let inputs = GuardValues {
        event_custody_matches_fact_custody: sid == owner,
        event_timer_matches_fact_grace_timer: candidate == Some(current),
        event_now: now.try_into().ok(),
        fact_grace_deadline: current.try_into().ok(),
        // Called only after obtaining exclusive custody and disproving a
        // public physical lifetime. Permission is recomputed in this turn.
        fact_no_eligible_or_pending: !pending,
        ..Default::default()
    };
    match grace(Engagement::Active, Event::SessionLastLoss, &inputs) {
        Ok(GraceChange::Arm) => {}
        Err(Refusal::GuardRejected("remainingSessionEmpty")) => return Ok(false),
        _ => return Err(Error::storage()),
    }
    match grace(Engagement::Grace, Event::GraceExpiry, &inputs) {
        Ok(GraceChange::FenceAndJoin) => Ok(true),
        Err(Refusal::GuardRejected(
            "graceExpired" | "remainingSessionEmpty" | "graceTimerMatches",
        )) => Ok(false),
        _ => Err(Error::storage()),
    }
}

#[test]
fn boundary_belongs_to_one_session_and_one_physical_loss() {
    assert!(in_time(9, 10));
    assert!(!in_time(10, 10));
    assert!(!expiry("s", "s", Some(10), 10, 9, false).unwrap());
    assert!(expiry("s", "s", Some(10), 10, 10, false).unwrap());
    assert!(!expiry("s", "s", Some(9), 10, 11, false).unwrap());
    assert!(!expiry("s", "s", Some(10), 10, 11, true).unwrap());
    assert!(expiry("other", "s", Some(10), 10, 11, false).is_err());
}
