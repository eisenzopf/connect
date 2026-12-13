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
//! The in-process/external distinction is the effect's [`Reach`]. Any effect
//! that sends a message or packet off the host, or asks another process to
//! act, is `External`, even if the code that sends it runs in this process.
//!
//! # Expected inputs
//!
//! Under the results-only rule, transient state never reaches disk. So the
//! durable store is expected to pass only:
//!
//! * operations in `Accepted` or `Committing` (and `Interrupted` or `Unknown`
//!   left by an earlier pass);
//! * `External` effect attempts, reserved durably just before they are sent.
//!
//! `Committing` is written only just before an external attempt is sent. An
//! in-memory commit (for example a local route cut) is never recorded, so a
//! restart sees that operation as `Accepted` and closes it `Interrupted`. That
//! is why a `Committing` operation always closes `Unknown` here, with no lookup
//! of its effects' reach: by construction something was about to leave the
//! process.
//!
//! `Preparing` and `Ready` operations and `InProcess` effects are tolerated and
//! decided by the same rules, but the dispatcher is not expected to record
//! them.
//!
//! # Durable states
//!
//! There is no new durable state. [`OperationClose::Expired`] is recorded as
//! `failed` with error code `expired`, as existing deadline handling does.

use crate::capacity::{Kind, Phase, StreamStage, Units};
use crate::ids::{OriginalId, TenantId};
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
    /// The capacity reservation this operation took when it was accepted, if
    /// any.
    pub reservation: Option<Reservation>,
    /// In the new design a cancel has no durable record: it changes live
    /// state, and the durable write is the finish with outcome Cancelled. So
    /// this is absent at restart and the store passes `false`. An Unknown
    /// operation is then re-held as not cancelled, over-reserving by at most
    /// one slot until reconciliation finishes it. The field stays so a caller
    /// that does know can say so.
    pub cancel_requested: bool,
}

/// The capacity entry an operation took when it was accepted. Tenant and kind
/// (with a native operation's terminal reserve) are written with the accepted
/// operation, in the same insert, so a restart can hold it again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reservation {
    pub tenant: TenantId,
    pub kind: Reserved,
}

/// Which [`Kind`] of capacity entry an operation holds, with only the facts
/// fixed at acceptance. Its state at restart comes from the operation's phase.
///
/// Tasks are not operations and do not come through recovery; the service
/// re-adds them from their own records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reserved {
    /// A native offer or replacement source, with its terminal reserve
    /// (resources plus one, 1..=257; passed through, the ledger validates).
    Native { reserve: u16 },
    /// A native stream operation.
    Stream,
    /// A ledger-version-1 operation.
    Operation,
    /// A native data write.
    DataWrite,
    /// A native DTMF delivery.
    DtmfDelivery,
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
    /// Durable state: `failed` with error code `expired` (there is no expired
    /// operation state).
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

/// A reservation the service must hold again before admitting new work: pass
/// it to [`crate::capacity::CapacityLedger::rehold`], which never refuses for
/// budget. Release it when the operation finishes (reconciliation, retry or
/// expiry).
///
/// `kind` is the operation's entry in its restart state, which is the same
/// whether the operation ends `Unknown` or `Interrupted`, because either way
/// its finish is still owed and goes through the budget like any other write:
///
/// * `Native`: in flight with outcome unknown, `r` journal units (one row
///   per recipient plus the operation fact, what any finish other than
///   Completed writes), plus the decision slot and one receipt unless a
///   cancel was requested.
/// * `Stream`: stage `Later` (the store counts an unknown or interrupted
///   stream as neither accepted nor preparing), 1 journal unit plus 2 and
///   one receipt unless a cancel was requested.
/// * `Operation`, `DataWrite`, `DtmfDelivery`: their units do not depend on
///   state.
///
/// Without that room, a full quota could refuse an Unknown operation's
/// reconciled finish, or an un-retried Interrupted original's finish as
/// failed `expired`, and leave it open for ever.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rehold {
    pub record: Box<str>,
    pub original: OriginalId,
    pub tenant: TenantId,
    pub kind: Kind,
}

impl Rehold {
    /// Units held for this entry.
    pub fn units(&self) -> Units {
        self.kind.units()
    }
}

/// The capacity entry of an unfinished operation after a restart: the entry
/// as accepted, with the operation's cancel flag, in the form
/// [`Kind::at_restart`] gives (the one mapping, kept in capacity).
fn restart_kind(kind: Reserved, cancel_requested: bool) -> Kind {
    let accepted = match kind {
        Reserved::Native { reserve } => Kind::Native {
            reserve,
            phase: Phase::InFlight {
                unknown: false,
                cancel_requested,
            },
        },
        Reserved::Stream => Kind::Stream {
            stage: StreamStage::Accepted,
            cancel_requested,
        },
        Reserved::Operation => Kind::Operation,
        Reserved::DataWrite => Kind::DataWrite,
        Reserved::DtmfDelivery => Kind::DtmfDelivery,
    };
    accepted.at_restart()
}

/// The close-out decisions, in input order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryPlan {
    pub operations: Vec<OperationDecision>,
    pub effects: Vec<EffectDecision>,
    pub left: Vec<Left>,
    /// Reservations of dead-epoch operations that end this pass `Unknown` or
    /// `Interrupted` (closed now, or already in that phase); see [`Rehold`].
    /// `Expired` holds nothing: this plan writes its finish at start-up,
    /// before new work is admitted. A live-epoch operation's reservation is
    /// already held by this process. This is a read-only list for the in-memory capacity
    /// owner; it writes nothing durable.
    pub rehold: Vec<Rehold>,
}

impl RecoveryPlan {
    /// True when the plan asks for no durable write. `rehold` is not a write.
    pub fn is_empty(&self) -> bool {
        self.operations.is_empty() && self.effects.is_empty()
    }
}

/// The input breaks the durable store's own uniqueness rules.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryError {
    DuplicateOperation(Box<str>),
    DuplicateEffect(Box<str>),
    /// An effect carries this process's epoch but its operation carries a dead
    /// one. A live process acts only on operations it owns.
    EpochMismatch {
        effect: Box<str>,
        record: Box<str>,
    },
}

impl std::fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DuplicateOperation(r) => write!(f, "operation record {r} appears twice"),
            Self::DuplicateEffect(e) => write!(f, "effect {e} appears twice"),
            Self::EpochMismatch { effect, record } => write!(
                f,
                "effect {effect} belongs to the current process but its operation {record} does not"
            ),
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
    let live = |epoch: &str| epoch == input.current_epoch;
    // Operations passed in, by record, with whether a dead epoch owns them.
    let mut dead_ops: HashMap<&str, bool> = HashMap::with_capacity(input.operations.len());
    for op in input.operations {
        if dead_ops.insert(&op.record, !live(&op.epoch)).is_some() {
            return Err(RecoveryError::DuplicateOperation(op.record.clone()));
        }
    }

    let mut seen = HashSet::with_capacity(input.effects.len());
    let mut outside: HashMap<&str, Outside> = HashMap::with_capacity(input.operations.len());
    for e in input.effects {
        if !seen.insert(&*e.effect) {
            return Err(RecoveryError::DuplicateEffect(e.effect.clone()));
        }
        if live(&e.epoch) {
            if dead_ops.get(&*e.record) == Some(&true) {
                return Err(RecoveryError::EpochMismatch {
                    effect: e.effect.clone(),
                    record: e.record.clone(),
                });
            }
            continue;
        }
        outside.entry(&e.record).or_default().note(e);
    }

    let mut plan = RecoveryPlan::default();
    for op in input.operations {
        if live(&op.epoch) {
            plan.left.push(Left::OperationOfCurrentProcess {
                record: op.record.clone(),
            });
            continue;
        }
        let decision = close_operation(op, outside.get(&*op.record), input.now);
        let ends = match decision {
            Some((to, _)) => Some(to),
            None => match op.phase {
                OperationPhase::Unknown => Some(OperationClose::Unknown),
                OperationPhase::Interrupted => Some(OperationClose::Interrupted),
                _ => None,
            },
        };
        let holds = matches!(
            ends,
            Some(OperationClose::Unknown | OperationClose::Interrupted)
        );
        if let (true, Some(reservation)) = (holds, &op.reservation) {
            plan.rehold.push(Rehold {
                record: op.record.clone(),
                original: op.original.clone(),
                tenant: reservation.tenant.clone(),
                kind: restart_kind(reservation.kind, op.cancel_requested),
            });
        }
        let Some((to, reason)) = decision else {
            continue;
        };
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
        if live(&e.epoch) {
            plan.left.push(Left::EffectOfCurrentProcess {
                effect: e.effect.clone(),
            });
            continue;
        }
        let to = match (e.phase, e.reach) {
            (EffectPhase::Submitting, Reach::External) => EffectClose::Unknown,
            (EffectPhase::Submitting, Reach::InProcess) => EffectClose::LostWithProcess,
            // An attempt that was never sent has nothing to reconcile, whatever
            // its operation closes into: reconciliation asks about attempts
            // that were sent, and recovery never sends. So cancel it whenever
            // a dead epoch owned its operation. An effect of an operation that
            // is finished (not passed in) may be a pending compensation that
            // its own path still owns, and one of a live operation is that
            // operation's, so both are left.
            (EffectPhase::Prepared, _) => match dead_ops.get(&*e.record) {
                Some(true) => EffectClose::NotDispatched,
                Some(false) | None => continue,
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
