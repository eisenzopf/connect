//! Operation inputs, accepted handles, stored records and typed outcomes.
//! The SQL and the checks that change a record live in the parent writer.
use crate::codes::{Capacity, Command, FailureCode, OperationState};
use crate::keys::{OpKey, PrincipalKey, SessionKey, TenantKey};
use crate::{Error, OperationSource, Result};

/// The accepted original command.
#[derive(Clone, Copy, Debug)]
pub struct AcceptIntent<'a> {
    /// The principal that issued it; its tenant is stored with it.
    pub owner: PrincipalKey,
    /// The client's logical mutation ID: 1 to 128 bytes.
    pub operation_id: &'a [u8],
    pub command: Command,
    /// SHA-256 of the canonical command. Idempotency compares only this.
    pub digest: &'a [u8; 32],
    pub session: Option<SessionKey>,
    /// `r`, the admitted terminal reserve: required when the command's
    /// operation holds [`crate::CapacityKind::Native`] and NULL otherwise.
    pub terminal_reserve: Option<u16>,
    /// Wall-clock deadline in Unix milliseconds, if the command has one.
    pub expires_at: Option<i64>,
    /// The integer key of the connect-store conversation its journal
    /// entries go to, from the Session owner (transition, boundary entries 3
    /// and 6). Stored by the accept INSERT; no lookup.
    pub journal: Option<i64>,
}

/// Proof that this process accepted an operation and has not finished it.
/// Only [`crate::Tx::accept`] makes one and [`crate::Tx::finish`] consumes it. It carries
/// the owner epoch that made it: a handle from another process (an earlier
/// epoch, or another writer) is refused before any statement.
#[derive(Debug)]
pub struct Accepted {
    pub(crate) issuance: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub(crate) device: Option<crate::offer_dispatch::Original>,
    pub(crate) device_signal: Option<crate::keys::EffectKey>,
    pub(crate) op: i64,
    pub(crate) revision: u64,
    pub(crate) epoch: i64,
    pub(crate) writer: u64,
    pub(crate) operation_id: Vec<u8>,
    pub(crate) committing: bool,
    pub(crate) accepted_at: i64,
}

impl Accepted {
    pub fn op(&self) -> OpKey {
        OpKey(self.op)
    }
    /// The revision this handle last wrote.
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub fn accepted_at(&self) -> i64 {
        self.accepted_at
    }
    pub fn link(&self) -> OperationLink {
        OperationLink {
            op: self.op,
            operation_id: self.operation_id.clone(),
        }
    }
}

/// Names an operation in a journal event or call record. Made only from an
/// accepted handle or a stored record, so it cannot misstate the pair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationLink {
    pub(crate) op: i64,
    pub(crate) operation_id: Vec<u8>,
}

impl OperationLink {
    pub fn op(&self) -> OpKey {
        OpKey(self.op)
    }
    pub fn operation_id(&self) -> &[u8] {
        &self.operation_id
    }
}

/// What accept did.
#[derive(Debug)]
pub enum Accept {
    /// A new operation, or a new attempt of an interrupted one.
    New(Accepted),
    /// The same command was accepted before; this is its current record.
    Replay(OperationRecord),
}

/// The final outcome a command reports, with an optional stored answer
/// (for example created IDs) that a replay must return.
#[derive(Clone, Copy, Debug)]
pub enum Outcome<'a> {
    Succeeded(Option<&'a [u8]>),
    Failed {
        code: FailureCode,
        payload: Option<&'a [u8]>,
    },
    Cancelled(Option<&'a [u8]>),
}

impl<'a> Outcome<'a> {
    pub(super) fn parts(self) -> (OperationState, Option<FailureCode>, Option<&'a [u8]>) {
        match self {
            Self::Succeeded(p) => (OperationState::Succeeded, None, p),
            Self::Failed { code, payload } => (OperationState::Failed, Some(code), payload),
            Self::Cancelled(p) => (OperationState::Cancelled, None, p),
        }
    }
}

/// A restart close-out the service applies from the runtime's recovery plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Close {
    /// Accepted, nothing sent: Failed with code `Interrupted`; retryable.
    Interrupted,
    /// Accepted and past its deadline: Failed with code `Expired`. (A live
    /// owner whose deadline fires finishes with `Expired` itself, also from
    /// Committing.)
    Expired,
    /// Committing: an external attempt may have taken effect.
    Unknown,
}

/// What a stored `(state, code)` pair means, with the two close-out codes
/// mapped back: restart recovery reads this, never the raw pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Accepted,
    Committing,
    Succeeded,
    /// Failed with a code other than the two close-out codes.
    Failed(FailureCode),
    /// Written as Failed with code `interrupted`: accepted, nothing sent,
    /// its process died. Retryable.
    Interrupted,
    /// Written as Failed with code `expired`: by close-out of an Accepted
    /// row past its deadline, or by the owning process's own finish.
    Expired,
    Cancelled,
    Unknown,
}

impl Status {
    /// The stored pair this status is written as.
    pub fn stored(self) -> (OperationState, Option<FailureCode>) {
        match self {
            Self::Accepted => (OperationState::Accepted, None),
            Self::Committing => (OperationState::Committing, None),
            Self::Succeeded => (OperationState::Succeeded, None),
            Self::Failed(code) => (OperationState::Failed, Some(code)),
            Self::Interrupted => (OperationState::Failed, Some(FailureCode::Interrupted)),
            Self::Expired => (OperationState::Failed, Some(FailureCode::Expired)),
            Self::Cancelled => (OperationState::Cancelled, None),
            Self::Unknown => (OperationState::Unknown, None),
        }
    }

    /// The status a stored pair means. A Failed row without a code, or any
    /// other state with one, is refused: a dropped or misplaced code must
    /// not read as something else.
    pub fn from_stored(state: OperationState, code: Option<FailureCode>) -> Result<Self> {
        Ok(match (state, code) {
            (OperationState::Failed, Some(FailureCode::Interrupted)) => Self::Interrupted,
            (OperationState::Failed, Some(FailureCode::Expired)) => Self::Expired,
            (OperationState::Failed, Some(code)) => Self::Failed(code),
            (OperationState::Failed, None) => {
                return Err(Error::Invalid("a failed operation carries its code"))
            }
            (_, Some(_)) => return Err(Error::Invalid("only a failed operation carries a code")),
            (OperationState::Accepted, None) => Self::Accepted,
            (OperationState::Committing, None) => Self::Committing,
            (OperationState::Succeeded, None) => Self::Succeeded,
            (OperationState::Cancelled, None) => Self::Cancelled,
            (OperationState::Unknown, None) => Self::Unknown,
        })
    }
}

/// An operation as stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationRecord {
    pub op: OpKey,
    pub owner: PrincipalKey,
    pub operation_id: Vec<u8>,
    pub command: Command,
    pub digest: [u8; 32],
    pub session: Option<SessionKey>,
    pub state: OperationState,
    pub code: Option<FailureCode>,
    pub revision: u64,
    pub owner_epoch: u64,
    pub terminal_reserve: Option<u16>,
    pub expires_at: Option<i64>,
    pub accepted_at: i64,
    pub accepted_revision: u64,
    pub updated_at: i64,
    /// Shared by the committing job and its waiters. Cloning a terminal
    /// record never duplicates the source IDs or membership footprint.
    pub source: Option<std::sync::Arc<OperationSource>>,
    pub finished_at: Option<i64>,
    /// The key of the connect-store conversation its journal entries are
    /// addressed to.
    pub journal: Option<i64>,
    /// The stored answer, when the outcome had one.
    pub outcome: Option<Vec<u8>>,
    /// What was attempted outside for this operation, in the order it began.
    /// Folded from the journal with the operation itself, live and at a
    /// replay, so it leaves with it. Empty for a row of the older tables.
    pub attempts: Vec<Attempt>,
}

/// One external attempt as an operation's record shows it. It names no
/// provider reference and no idempotency key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attempt {
    pub effect: crate::EffectKey,
    pub provider: crate::Provider,
    pub state: crate::EffectState,
}

/// The most attempts a record keeps: the first and the latest ones.
pub const MAX_ATTEMPTS: usize = 64;

impl OperationRecord {
    /// Take up the saved state of one of this operation's attempts. A new
    /// attempt past the limit takes the place of the oldest but the first.
    pub(crate) fn observe_attempt(&mut self, e: &crate::EffectRecord) {
        if let Some(known) = self.attempts.iter_mut().find(|a| a.effect == e.effect) {
            known.state = e.state;
            return;
        }
        if self.attempts.len() == MAX_ATTEMPTS {
            self.attempts.remove(1);
        }
        self.attempts.push(Attempt {
            effect: e.effect,
            provider: e.provider,
            state: e.state,
        });
    }
    /// The end every attempt still open takes when its operation ends.
    pub(crate) fn close_attempts(&mut self, state: crate::EffectState) {
        for open in &mut self.attempts {
            if open.state == crate::EffectState::Submitting {
                open.state = state;
            }
        }
    }
    pub fn link(&self) -> OperationLink {
        OperationLink {
            op: self.op.0,
            operation_id: self.operation_id.clone(),
        }
    }
    pub fn tenant(&self) -> TenantKey {
        self.owner.tenant()
    }
    /// What the operation's command writes, from the capacity table.
    pub fn capacity(&self) -> Capacity {
        self.command.capacity()
    }
    /// The stored state and code, with the close-out codes mapped back.
    pub fn status(&self) -> Result<Status> {
        Status::from_stored(self.state, self.code)
    }
}

/// Purge result.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PurgeReport {
    pub removed: i64,
    pub batches: u64,
    /// Full sweep cost including the cutoff check even when no closed
    /// range exists (metered configs only).
    pub cost: crate::Cost,
}
