//! Convert retained facts into typed restart events. Only the generated
//! chart can request a close-out or a capacity hold. No restart row dispatches
//! an adapter, even when the original still owns a submitted effect.
use super::*;
use connect_orchestration::typed::Deadline;
use connect_orchestration::{
    typed::connection_selection::{
        step, CapacityHold, Event, GuardValues, Guards, OperationEffect, State,
    },
    Effect,
};

pub(super) struct Close {
    pub decision: Option<(OperationClose, CloseReason)>,
    pub rehold: bool,
}

pub(super) fn operation(
    op: &OperationRecord,
    outside: Option<&Outside>,
    now: u64,
) -> Result<Close, RecoveryError> {
    let refused = || RecoveryError::RejectedRecord(op.record.clone());
    let prior_unknown = op.phase == OperationPhase::Unknown;
    // Only an operation already closed as Unknown can have been released.
    if op.released && !prior_unknown {
        return Err(refused());
    }
    let risk = outside.and_then(|entry| entry.reason()).or_else(|| {
        (op.phase == OperationPhase::Committing).then_some(CloseReason::CommitInFlight)
    });
    let source = State {
        operation_effect: if prior_unknown {
            OperationEffect::Unknown
        } else {
            OperationEffect::Pending
        },
        capacity_hold: if op.released {
            CapacityHold::Released
        } else {
            CapacityHold::Absent
        },
        ..State::default()
    };
    let guards = GuardValues {
        event_custody_matches_fact_custody: !op.record.is_empty() && !op.epoch.is_empty(),
        fact_no_submission: risk.is_none() && !prior_unknown,
        fact_possible_submission: risk.is_some(),
        event_now: Some(now),
        fact_effect_deadline: Some(op.expires_at.map_or(Deadline::Never, Deadline::At)),
        ..GuardValues::default()
    };
    let event = if prior_unknown || risk.is_some() {
        Event::OperationRestartUnknown
    } else if guards.effect_expired(Event::OperationRestartExpired) {
        Event::OperationRestartExpired
    } else {
        Event::OperationRestartInterrupted
    };
    let (next, row) = step(source, event, &guards).map_err(|_| refused())?;
    let decision = match (next.operation_effect, row.effects) {
        (OperationEffect::Unknown, []) if prior_unknown => None,
        (OperationEffect::Unknown, [Effect::JournalFinishOriginalOperation]) => {
            Some((OperationClose::Unknown, risk.ok_or_else(refused)?))
        }
        (OperationEffect::Failed, [Effect::JournalFinishOriginalOperation]) => Some(match event {
            Event::OperationRestartExpired => {
                (OperationClose::Expired, CloseReason::DeadlinePassed)
            }
            Event::OperationRestartInterrupted => {
                (OperationClose::Interrupted, CloseReason::InProcessWorkLost)
            }
            _ => return Err(refused()),
        }),
        _ => return Err(refused()),
    };
    Ok(Close {
        decision,
        rehold: next.capacity_hold == CapacityHold::Unknown,
    })
}

pub(super) fn identified(e: &EffectRecord) -> bool {
    !e.record.is_empty() && !e.effect.is_empty() && !e.attempt.is_empty() && !e.epoch.is_empty()
}

pub(super) fn attempt(e: &EffectRecord) -> Result<EffectClose, RecoveryError> {
    let refused = || RecoveryError::RejectedRecord(e.record.clone());
    let event = match e.reach {
        Reach::InProcess => Event::EffectRestartLostWithProcess,
        Reach::External => Event::EffectRestartUnknown,
    };
    let guards = GuardValues {
        event_custody_matches_fact_custody: identified(e),
        fact_no_submission: e.reach == Reach::InProcess,
        fact_possible_submission: e.reach == Reach::External,
        ..GuardValues::default()
    };
    let (next, row) = step(State::default(), event, &guards).map_err(|_| refused())?;
    match (next.operation_effect, row.effects) {
        (OperationEffect::Failed, [Effect::JournalCloseOriginalAttempt]) => {
            Ok(EffectClose::LostWithProcess)
        }
        (OperationEffect::Pending, [Effect::JournalCloseOriginalAttempt]) => {
            Ok(EffectClose::Unknown)
        }
        _ => Err(refused()),
    }
}
