//! Restart recovery: close out what a previous process left unfinished.
//!
//! Live Session state is never restored from storage. When a process starts,
//! the durable store hands this module the operations and effect attempts that
//! an earlier process (another owner epoch) left unfinished, as plain values.
//! [`recover`] returns the close-out decisions; the caller hands them to the
//! durable store as conditional writes. This is one of the two places where
//! durable records inform the runtime, so it is kept a pure function: no I/O,
//! no clock, no storage handle. The caller supplies the wall time used for
//! deadlines in the same units as [`OperationRecord::expires_at`].
//!
//! The rules:
//!
//! * Work that lived only in the dead process is gone with it. An operation
//!   none of whose effects reached outside the process closes `Interrupted`
//!   (or `Expired` once its deadline has passed). The client may retry the same
//!   original; that is the recovery path, not this module.
//! * An effect that may have left the process (a provider call, a remote peer,
//!   another process) has an outcome nobody here can know. Its attempt closes
//!   `Unknown`, and so does its operation. Reconciliation happens later under
//!   the same attempt ID.
//! * Nothing is ever dispatched or resubmitted. The decision types have no
//!   variant that sends anything; an undispatched effect is only ever closed as
//!   not dispatched.
//!
//! The in-process/external distinction is the effect's [`Reach`], recorded by
//! the dispatcher when the attempt is reserved. Any effect that sends a message
//! or packet off the host, or asks another process to act, is `External`, even
//! if the code that sends it runs in this process.

use crate::ids::OriginalId;
use std::collections::{HashMap, HashSet};

/// Where an effect's physical consequence lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Reach {
    /// Its physical state lives only in this process's memory (for example a
    /// route installed in the in-process media adapter) and ends with it.
    InProcess,
    /// It may have changed something outside this process: a provider, a
    /// remote peer or another process. A crash leaves its outcome unknown.
    External,
}

/// Durable phase of an operation that is not finished.
///
/// Finished operations (completed, cancelled, failed, expired, refused) are not
/// passed in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OperationPhase {
    Accepted,
    Preparing,
    Ready,
    /// The commit decision (for example a guarded route publication) was in
    /// flight: it may or may not have taken effect.
    Committing,
    /// Closed by an earlier recovery or cancellation; the original may still
    /// be retried by its client.
    Interrupted,
    /// Awaiting reconciliation.
    Unknown,
}

/// Durable phase of an effect attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EffectPhase {
    /// Reserved, never handed to its executor.
    Prepared,
    /// Handed to its executor; no outcome recorded.
    Submitting,
    /// The effect happened. `undone` is true once a confirmed compensating
    /// effect has reversed it.
    Confirmed {
        undone: bool,
    },
    Failed,
    Cancelled,
    /// Outcome unknown; awaiting reconciliation.
    Unknown,
}

/// One unfinished operation, as the durable store holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationRecord {
    /// Stable record ID (the durable key).
    pub record: Box<str>,
    pub original: OriginalId,
    /// Current durable revision. Every close-out is conditional on it.
    pub revision: u64,
    pub phase: OperationPhase,
    /// Owner epoch of the process that last held the operation.
    pub epoch: Box<str>,
    /// Wall-clock deadline in the caller's units, if any.
    pub expires_at: Option<u64>,
}

/// One effect attempt, as the durable store holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectRecord {
    /// Stable effect ID.
    pub effect: Box<str>,
    /// Stable attempt ID; reconciliation runs under it.
    pub attempt: Box<str>,
    /// Operation record this effect belongs to. An effect of an operation
    /// that is finished (so not passed in) is still judged on its own.
    pub record: Box<str>,
    pub reach: Reach,
    pub phase: EffectPhase,
    /// Owner epoch of the process that reserved or dispatched the attempt.
    pub epoch: Box<str>,
}

/// Everything recovery needs, as values.
#[derive(Clone, Copy, Debug)]
pub struct RecoveryInput<'a> {
    /// This process's owner epoch. Records that carry it are left alone.
    pub current_epoch: &'a str,
    /// Wall time in the units of [`OperationRecord::expires_at`].
    pub now: u64,
    pub operations: &'a [OperationRecord],
    pub effects: &'a [EffectRecord],
}

/// The phase an operation closes into.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OperationClose {
    /// Nothing outside the process changed; the client may retry.
    Interrupted,
    /// Something may have changed outside the process; reconcile.
    Unknown,
    /// Its deadline passed and nothing outside the process changed. Terminal.
    Expired,
}

/// Why an operation closed the way it did, for the journal entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CloseReason {
    /// All of its work lived in the dead process.
    InProcessWorkLost,
    /// One of its effects was submitting or already unknown.
    EffectOutcomeUnknown,
    /// One of its external effects happened and was not undone, so the
    /// operation is partly applied outside the process.
    ExternalEffectApplied,
    /// Its commit decision was in flight.
    CommitInFlight,
    DeadlinePassed,
}

/// Close one operation, conditional on its durable revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationDecision {
    pub record: Box<str>,
    pub original: OriginalId,
    /// Write only if the durable revision is still this one.
    pub from_revision: u64,
    pub from: OperationPhase,
    pub to: OperationClose,
    pub reason: CloseReason,
}

/// The phase an effect attempt closes into.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EffectClose {
    /// Prepared and never dispatched. Durable state: cancelled.
    NotDispatched,
    /// An in-process effect whose physical state ended with the process.
    /// Durable state: failed, code `runtime-interrupted`.
    LostWithProcess,
    /// It may have left the process. Durable state: unknown; reconcile under
    /// the same attempt ID, never resubmit.
    Unknown,
}

/// Close one effect attempt, conditional on its durable phase.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectDecision {
    pub effect: Box<str>,
    pub attempt: Box<str>,
    pub record: Box<str>,
    /// Write only if the durable phase is still this one.
    pub from: EffectPhase,
    pub to: EffectClose,
}

/// A record recovery deliberately did not decide.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Left {
    /// The record carries this process's epoch: it is live work, not debris.
    OperationOfCurrentProcess {
        record: Box<str>,
    },
    EffectOfCurrentProcess {
        effect: Box<str>,
    },
}

/// The close-out decisions, in input order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryPlan {
    pub operations: Vec<OperationDecision>,
    pub effects: Vec<EffectDecision>,
    pub left: Vec<Left>,
}

impl RecoveryPlan {
    pub fn is_empty(&self) -> bool {
        self.operations.is_empty() && self.effects.is_empty()
    }
}

/// The input breaks the durable store's own uniqueness rules.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryError {
    DuplicateOperation(Box<str>),
    DuplicateEffect(Box<str>),
}

impl std::fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DuplicateOperation(r) => write!(f, "operation record {r} appears twice"),
            Self::DuplicateEffect(e) => write!(f, "effect {e} appears twice"),
        }
    }
}

impl std::error::Error for RecoveryError {}

/// What an operation's effects say about the world outside the process.
#[derive(Clone, Copy, Default)]
struct Outside {
    outcome_unknown: bool,
    applied: bool,
}

impl Outside {
    fn note(&mut self, e: &EffectRecord) {
        match (e.reach, e.phase) {
            // An earlier recovery already called it unknown: keep that fact.
            (_, EffectPhase::Unknown) | (Reach::External, EffectPhase::Submitting) => {
                self.outcome_unknown = true
            }
            (Reach::External, EffectPhase::Confirmed { undone: false }) => self.applied = true,
            _ => {}
        }
    }

    fn reason(self) -> Option<CloseReason> {
        if self.outcome_unknown {
            Some(CloseReason::EffectOutcomeUnknown)
        } else if self.applied {
            Some(CloseReason::ExternalEffectApplied)
        } else {
            None
        }
    }
}

/// Decide how to close out what earlier processes left unfinished.
///
/// Work is linear in the number of records. Output follows input order, so the
/// same records in the same order always give the same plan, and the set of
/// decisions does not depend on order at all.
pub fn recover(input: &RecoveryInput<'_>) -> Result<RecoveryPlan, RecoveryError> {
    let mut seen = HashSet::with_capacity(input.effects.len());
    let mut outside: HashMap<&str, Outside> = HashMap::with_capacity(input.operations.len());
    for e in input.effects {
        if !seen.insert(&*e.effect) {
            return Err(RecoveryError::DuplicateEffect(e.effect.clone()));
        }
        outside.entry(&e.record).or_default().note(e);
    }

    let mut plan = RecoveryPlan::default();
    let mut closing: HashMap<&str, OperationClose> = HashMap::with_capacity(input.operations.len());
    let mut ops = HashSet::with_capacity(input.operations.len());
    for op in input.operations {
        if !ops.insert(&*op.record) {
            return Err(RecoveryError::DuplicateOperation(op.record.clone()));
        }
        if *op.epoch == *input.current_epoch {
            plan.left.push(Left::OperationOfCurrentProcess {
                record: op.record.clone(),
            });
            continue;
        }
        let Some((to, reason)) = close_operation(op, outside.get(&*op.record), input.now) else {
            // Already closed by an earlier pass: its effects follow that close.
            match op.phase {
                OperationPhase::Unknown => closing.insert(&op.record, OperationClose::Unknown),
                OperationPhase::Interrupted => {
                    closing.insert(&op.record, OperationClose::Interrupted)
                }
                _ => None,
            };
            continue;
        };
        closing.insert(&op.record, to);
        plan.operations.push(OperationDecision {
            record: op.record.clone(),
            original: op.original.clone(),
            from_revision: op.revision,
            from: op.phase,
            to,
            reason,
        });
    }

    for e in input.effects {
        if *e.epoch == *input.current_epoch {
            plan.left.push(Left::EffectOfCurrentProcess {
                effect: e.effect.clone(),
            });
            continue;
        }
        let to = match (e.phase, e.reach) {
            (EffectPhase::Submitting, Reach::External) => EffectClose::Unknown,
            (EffectPhase::Submitting, Reach::InProcess) => EffectClose::LostWithProcess,
            // Cancel an undispatched effect only when its operation is known
            // not to have reached outside the process. Under an Unknown
            // operation, reconciliation decides; an effect of a finished
            // operation (not passed in) is not ours to judge.
            (EffectPhase::Prepared, _) => match closing.get(&*e.record) {
                Some(OperationClose::Interrupted | OperationClose::Expired) => {
                    EffectClose::NotDispatched
                }
                Some(OperationClose::Unknown) | None => continue,
            },
            _ => continue,
        };
        plan.effects.push(EffectDecision {
            effect: e.effect.clone(),
            attempt: e.attempt.clone(),
            record: e.record.clone(),
            from: e.phase,
            to,
        });
    }
    Ok(plan)
}

/// `None` leaves the operation as it is.
fn close_operation(
    op: &OperationRecord,
    outside: Option<&Outside>,
    now: u64,
) -> Option<(OperationClose, CloseReason)> {
    if op.phase == OperationPhase::Unknown {
        return None;
    }
    if let Some(reason) = outside.and_then(|o| o.reason()) {
        return Some((OperationClose::Unknown, reason));
    }
    if op.phase == OperationPhase::Committing {
        return Some((OperationClose::Unknown, CloseReason::CommitInFlight));
    }
    if op.expires_at.is_some_and(|at| at <= now) {
        return Some((OperationClose::Expired, CloseReason::DeadlinePassed));
    }
    if op.phase == OperationPhase::Interrupted {
        return None;
    }
    Some((OperationClose::Interrupted, CloseReason::InProcessWorkLost))
}

#[cfg(test)]
mod tests;
