//! Convert retained facts into typed restart events. Only the generated
//! chart can request a close-out or a capacity hold. No restart row dispatches
//! an adapter, even when the original still owns a submitted effect.
use super::*;
use connect_orchestration::{
    typed::connection_selection::{step, CapacityHold, Event, GuardValues, OperationEffect, State},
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
    let expired = op.expires_at.is_some_and(|deadline| deadline <= now);
    let risk = outside.and_then(|entry| entry.reason()).or_else(|| {
        (op.phase == OperationPhase::Committing).then_some(CloseReason::CommitInFlight)
    });
    let event = if prior_unknown || risk.is_some() {
        Event::OperationRestartUnknown
    } else if expired {
        Event::OperationRestartExpired
    } else {
        Event::OperationRestartInterrupted
    };
    let source = State {
        operation_effect: if prior_unknown {
            OperationEffect::Unknown
        } else {
            OperationEffect::Pending
        },
        ..State::default()
    };
    let guards = GuardValues {
        correlated: !op.record.is_empty() && !op.epoch.is_empty(),
        no_submission: risk.is_none() && !prior_unknown,
        possible_submission: risk.is_some(),
        effect_expired: expired,
        effect_in_time: !expired,
        ..GuardValues::default()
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

pub(super) fn attempt(e: &EffectRecord) -> Result<EffectClose, RecoveryError> {
    let refused = || RecoveryError::RejectedRecord(e.record.clone());
    let event = match e.reach {
        Reach::InProcess => Event::EffectRestartLostWithProcess,
        Reach::External => Event::EffectRestartUnknown,
    };
    let guards = GuardValues {
        correlated: !e.record.is_empty()
            && !e.effect.is_empty()
            && !e.attempt.is_empty()
            && !e.epoch.is_empty(),
        no_submission: e.reach == Reach::InProcess,
        possible_submission: e.reach == Reach::External,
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
