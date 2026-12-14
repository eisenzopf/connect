//! The only writer of `durable_operations`, `durable_operation_outcomes` and
//! `durable_operation_purges`. Results only.
//!
//! An operation is one row: Accepted at accept (one INSERT carrying tenant,
//! owner, binary operation ID, command code, digest and terminal reserve),
//! then a final outcome (one UPDATE, plus one outcome INSERT only when the
//! outcome has a payload). The one intermediate state, Committing, is written
//! only by [`Tx::begin_effect`](crate::Tx::begin_effect), immediately before
//! an external attempt is sent. Every update raises `revision`, and the
//! [`Accepted`] handle carries the revision it last wrote: a finish applies
//! only to that revision, so a stale handle cannot finish a newer attempt.
//!
//! There is no cancel column: a cancel is acknowledged as pending and the
//! client learns the result only from the committed finish
//! ([`Outcome::Cancelled`]).
//!
//! Terminal writes (finish, close-out, reconcile) spend the reservation the
//! runtime's capacity module made at admission. The writer has no capacity
//! check and never refuses a terminal write for budget.
//!
//! # Operation IDs: time-ordered from our SDKs
//!
//! Connect SDKs must generate time-ordered (UUIDv7-style) operation IDs, so
//! accepts insert at the right edge of `UNIQUE(operation_id, owner_k)`.
//! Random IDs from third-party clients are accepted at their measured cost
//! (10 million rows, cache evicted: accept p99 14.7 ms against 312 µs for
//! time-ordered IDs; same VM steps and pages). See `tests/op_index.rs`.
//!
//! # Idempotency: the owner's window first, the index as backstop
//!
//! The runtime owner answers a duplicate from its in-memory window (the
//! original still live, or finished within the retained window) without
//! reaching this writer. `UNIQUE(operation_id, owner_k)` stays as the
//! backstop: [`Tx::accept`] is `INSERT .. ON CONFLICT DO NOTHING`, and only a
//! duplicate the window missed pays the one indexed read. The index leads
//! with `operation_id` so that time-ordered IDs (UUIDv7 layout, which our
//! SDKs generate) insert at the right edge across all owners; a random ID
//! from a third-party client inserts at a random leaf, and that cost is
//! measured, not hidden (`tests/op_index.rs`).
//!
//! # Live-operation count with purge holes
//!
//! Keys are dense: `op_k` runs from 1 to the highest assigned key with no
//! gaps at commit time, because a rolled-back job (savepoint, transaction,
//! or a whole failed group) restores the writer's counter. Purge
//! ([`crate::Durable::purge_operations`]) removes only finished rows
//! (Succeeded, Cancelled, Failed other than `Interrupted`), in any key order,
//! and adds the number of rows each transaction actually deleted (SQLite's
//! `changes()`) to `purged_total` in the one-row ledger, with the highest key
//! assigned. Only purge writes that row, never admission. The live count is
//! `max(max(op_k), high_op_k) - purged_total`: O(1) at open and exact after
//! every commit. Purge also adds each tenant's deleted rows to
//! `durable_tenant_purges`, so per-tenant counts can be rebuilt.
use crate::check::{self, now_ms, storage};
use crate::codes::{Capacity, CapacityKind, Command, FailureCode, OperationState};
use crate::keys::{Keys, OpKey, PrincipalKey, SessionKey, TenantKey};
use crate::worker::{Reads, Tally, Tx};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension, Row};
use std::collections::HashMap;

/// Preflight for the last schema without original membership epochs.
/// Current files never scan historical operations for this check.
pub(crate) fn has_replacements(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM durable_operations WHERE command=?1)",
            [Command::ConnectionReplace],
            |row| row.get(0),
        )
        .map_err(storage)
}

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
    /// operation holds [`CapacityKind::Native`] and NULL otherwise.
    pub terminal_reserve: Option<u16>,
    /// Wall-clock deadline in Unix milliseconds, if the command has one.
    pub expires_at: Option<i64>,
    /// The integer key of the connect-store conversation its journal
    /// entries go to, from the Session owner (transition, boundary entries 3
    /// and 6). Stored by the accept INSERT; no lookup.
    pub journal: Option<i64>,
}

use crate::OperationSource;

/// Proof that this process accepted an operation and has not finished it.
/// Only [`Tx::accept`] makes one and [`Tx::finish`] consumes it. It carries
/// the owner epoch that made it: a handle from another process (an earlier
/// epoch, or another writer) is refused before any statement.
#[derive(Debug)]
pub struct Accepted {
    pub(crate) op: i64,
    pub(crate) revision: u64,
    pub(crate) epoch: i64,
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
    fn parts(self) -> (OperationState, Option<FailureCode>, Option<&'a [u8]>) {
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
}

impl OperationRecord {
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
    /// Summed cost of the batch jobs (metered configs only).
    pub cost: crate::Cost,
}

// Terminal writes already know the state, code and time. Return only
// the values the caller does not have, including the immutable subjects.
const CORE: &str = "op_k,tenant_k,command,digest,session_k,revision,owner_epoch,terminal_reserve,expires_at,accepted_at,journal_conversation_k,conversation_id,session_id,connection_id,expected_revision,accepted_revision,actor_participant_id,actor_epoch,initiator_identity,retained_identity,retained_connection_id,candidate_connection_id";
const KEY: &str = "owner_k,operation_id";
const STATUS: &str = "state,code,finished_at,committing_at";
const OUTCOME: &str = "CASE WHEN finished_at IS NOT NULL THEN (SELECT outcome FROM durable_operation_outcomes x WHERE x.op_k=o.op_k) END";

fn record(
    r: &Row<'_>,
    key: (i64, Vec<u8>),
    state: OperationState,
    code: Option<FailureCode>,
    finished_at: Option<i64>,
    committing_at: Option<i64>,
) -> rusqlite::Result<OperationRecord> {
    let accepted_at: i64 = r.get(9)?;
    let command = r.get(2)?;
    let revision: u64 = r.get(5)?;
    let accepted_revision: u64 = r.get(15)?;
    if !(1..=revision).contains(&accepted_revision) || Status::from_stored(state, code).is_err() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let updated_at = finished_at
        .or(committing_at)
        .unwrap_or(accepted_at)
        .max(accepted_at);
    Ok(OperationRecord {
        op: OpKey(r.get(0)?),
        owner: PrincipalKey {
            key: key.0,
            tenant: r.get(1)?,
        },
        operation_id: key.1,
        command,
        digest: r.get(3)?,
        session: r.get::<_, Option<i64>>(4)?.map(SessionKey),
        revision,
        owner_epoch: r.get(6)?,
        terminal_reserve: r.get(7)?,
        expires_at: r.get(8)?,
        accepted_at,
        journal: r.get(10)?,
        source: OperationSource::from_row(r, command)?.map(std::sync::Arc::new),
        accepted_revision,
        state,
        code,
        finished_at,
        updated_at,
        outcome: None,
    })
}

fn terminal_record(
    row: &Row<'_>,
    state: OperationState,
    code: Option<FailureCode>,
    finished_at: i64,
) -> rusqlite::Result<OperationRecord> {
    record(
        row,
        (row.get(22)?, row.get(23)?),
        state,
        code,
        Some(finished_at),
        None,
    )
}

fn with_outcome(r: &Row<'_>, key: (i64, Vec<u8>)) -> rusqlite::Result<OperationRecord> {
    let mut found = record(r, key, r.get(22)?, r.get(23)?, r.get(24)?, r.get(25)?)?;
    found.outcome = r.get(26)?;
    Ok(found)
}

fn keyed_outcome(r: &Row<'_>) -> rusqlite::Result<OperationRecord> {
    with_outcome(r, (r.get(27)?, r.get(28)?))
}

fn read(c: &Connection, owner: i64, operation_id: &[u8]) -> Result<Option<OperationRecord>> {
    c.prepare_cached(&format!(
        "SELECT {CORE},{STATUS},{OUTCOME} FROM durable_operations o WHERE o.owner_k=?1 AND o.operation_id=?2"
    ))
    .map_err(storage)?
    .query_row(params![owner, operation_id], |row|with_outcome(row,(owner,operation_id.to_vec())))
    .optional()
    .map_err(storage)
}

pub(crate) fn read_by_key(c: &Connection, op: i64) -> Result<Option<OperationRecord>> {
    c.prepare_cached(&format!(
        "SELECT {CORE},{STATUS},{OUTCOME},{KEY} FROM durable_operations o WHERE o.op_k=?1"
    ))
    .map_err(storage)?
    .query_row([op], keyed_outcome)
    .optional()
    .map_err(storage)
}

pub(crate) fn seed(c: &Connection, keys: &mut Keys, tally: &mut Tally) -> Result<()> {
    let max: i64 = c
        .query_row("SELECT max(op_k) FROM durable_operations", [], |r| {
            r.get::<_, Option<i64>>(0)
        })
        .map_err(storage)?
        .unwrap_or(0);
    let ledger: Option<(i64, i64)> = c
        .query_row(
            "SELECT high_op_k,purged_total FROM durable_operation_purges WHERE ledger=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(storage)?;
    let (high, purged) = ledger.unwrap_or((0, 0));
    keys.op = max.max(high);
    tally.purged_total = purged;
    Ok(())
}

fn check_reserve(command: Command, reserve: Option<u16>) -> Result<()> {
    match (command.capacity_kind(), reserve) {
        (Some(CapacityKind::Native), Some(_)) => Ok(()),
        (Some(CapacityKind::Native), None) => Err(Error::Invalid(
            "a native operation carries its terminal reserve",
        )),
        (_, Some(_)) => Err(Error::Invalid(
            "only a native operation carries a terminal reserve",
        )),
        (_, None) => Ok(()),
    }
}

impl Tx<'_> {
    fn store_outcome(&mut self, op: i64, payload: Option<&[u8]>) -> Result<()> {
        let Some(payload) = payload else {
            return Ok(());
        };
        let inserted = self
            .sql
            .prepare_cached(
                "INSERT INTO durable_operation_outcomes(op_k,outcome) VALUES(?1,?2) ON CONFLICT(op_k) DO UPDATE SET outcome=excluded.outcome",
            )
            .map_err(storage)?
            .execute(params![op, payload]);
        if inserted.is_err() {
            return self.poison(Error::Storage);
        }
        self.bytes += payload.len() + 8;
        Ok(())
    }

    /// Rules O1 to O7. A new operation is one INSERT. The caller has
    /// already checked the owner's in-memory window; the unique index is the
    /// backstop. A duplicate the window missed (same owner and operation ID)
    /// writes nothing: the INSERT does nothing and one read on the unique
    /// key returns the stored record.
    pub fn accept(&mut self, intent: AcceptIntent<'_>) -> Result<Accept> {
        self.accept_with_source(intent, None)
    }

    /// Accept with the public resource names used for status and replay.
    /// The source is part of the accept row, immutable across retries.
    pub fn accept_with_source(
        &mut self,
        intent: AcceptIntent<'_>,
        source: Option<&OperationSource>,
    ) -> Result<Accept> {
        let source_bytes = source
            .map(OperationSource::bound_bytes)
            .transpose()?
            .unwrap_or_default();
        let authority = source.and_then(|s| s.authority.as_ref());
        if authority.is_some() && intent.command != Command::ConnectionReplace {
            return Err(Error::Invalid("replacement authority on another command"));
        }
        check::key_bytes(intent.operation_id, "operation_id")?;
        check::assigned(intent.owner.key, self.keys.principal, "owner key")?;
        check_reserve(intent.command, intent.terminal_reserve)?;
        if let Some(session) = intent.session {
            crate::blocks::reserved(
                self.keys,
                crate::codes::KeyKind::Session,
                session.0,
                "session key",
            )?;
        }
        if let Some(at) = intent.expires_at {
            check::time(at, "expires_at")?;
        }
        if intent.journal.is_some_and(|key| key <= 0) {
            return Err(Error::Invalid("journal conversation key"));
        }
        let now = now_ms();
        let op = self.keys.op + 1;
        let inserted = self
            .sql
            .prepare_cached("INSERT INTO durable_operations(op_k,tenant_k,owner_k,operation_id,command,digest,session_k,state,revision,owner_epoch,terminal_reserve,expires_at,accepted_at,journal_conversation_k,conversation_id,session_id,connection_id,expected_revision,actor_participant_id,actor_epoch,initiator_identity,retained_identity,retained_connection_id,candidate_connection_id) VALUES(?1,?2,?3,?4,?5,?6,?7,1,1,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22) ON CONFLICT(operation_id,owner_k) DO NOTHING")
            .map_err(storage)?
            .execute(params![
                op,
                intent.owner.tenant,
                intent.owner.key,
                intent.operation_id,
                intent.command,
                &intent.digest[..],
                intent.session.map(|s| s.0),
                self.epoch,
                intent.terminal_reserve,
                intent.expires_at,
                now,
                intent.journal,
                source.map(|s| s.conversation_id.as_str()),
                source.map(|s| s.session_id.as_str()),
                source.and_then(|s| s.connection_id.as_deref()),
                source.and_then(|s| s.expected_revision),
                authority.map(|a| a.actor_participant_id.as_str()),
                authority.map(|a| a.actor_epoch),
                authority.map(|a| a.initiator_identity.as_str()),
                authority.map(|a| a.retained_identity.as_str()),
                authority.map(|a| a.retained_connection_id.as_str()),
                authority.and_then(|a| a.candidate_connection_id.as_deref()),
            ])
            .map_err(storage)?;
        if inserted == 1 {
            self.keys.op = op;
            self.tenant_add(intent.owner.tenant, 1, 0);
            self.bytes += 80 + intent.operation_id.len() + source_bytes;
            return Ok(Accept::New(Accepted {
                op,
                revision: 1,
                epoch: self.epoch,
                operation_id: intent.operation_id.to_vec(),
                committing: false,
                accepted_at: now,
            }));
        }
        let existing =
            read(self.sql, intent.owner.key, intent.operation_id)?.ok_or(Error::Storage)?;
        if existing.owner != intent.owner
            || existing.digest != *intent.digest
            || existing.command != intent.command
            || existing.journal != intent.journal
            || existing.source.as_deref() != source
        {
            return Err(Error::Conflict(
                "operation ID was used for a different command",
            ));
        }
        let retryable = existing.state == OperationState::Failed
            && existing.code == Some(FailureCode::Interrupted);
        if !retryable {
            return Ok(Accept::Replay(existing));
        }
        let revision: u64 = self
            .sql
            .prepare_cached("UPDATE durable_operations SET state=1,code=NULL,accepted_revision=revision+1,revision=revision+1,committing_at=NULL,owner_epoch=?3,terminal_reserve=?4,expires_at=?5,accepted_at=?6,finished_at=NULL WHERE op_k=?1 AND revision=?2 RETURNING revision")
            .map_err(storage)?
            .query_row(
                params![existing.op.0, check::to_i64(existing.revision, "revision")?, self.epoch, intent.terminal_reserve, intent.expires_at, now],
                |r| r.get(0),
            )
            .map_err(storage)?;
        Ok(Accept::New(Accepted {
            op: existing.op.0,
            revision,
            epoch: self.epoch,
            operation_id: existing.operation_id,
            committing: false,
            accepted_at: now,
        }))
    }

    /// Rules O8 and O9: one UPDATE to the final outcome, only at the
    /// revision the handle names, plus one INSERT when there is a payload.
    /// Waiters wake after the commit.
    ///
    /// The owning process (the current owner epoch, holding the handle) may
    /// finish with `Expired` when its own deadline fires, from Accepted or
    /// Committing; a handle of another epoch is refused before any
    /// statement. `Interrupted` stays reserved for restart close-out.
    pub fn finish(&mut self, accepted: Accepted, outcome: Outcome<'_>) -> Result<OperationRecord> {
        self.finish_kept(&accepted, outcome)
    }

    /// [`Tx::finish`] that leaves the handle with the caller, so a finish
    /// whose job or transaction failed can be retried with the same handle.
    /// The write is the same conditional UPDATE: once a finish has committed,
    /// the kept handle names an old revision and every later finish with it
    /// is refused as a conflict.
    pub fn finish_kept(
        &mut self,
        accepted: &Accepted,
        outcome: Outcome<'_>,
    ) -> Result<OperationRecord> {
        let (state, code, payload) = outcome.parts();
        if code == Some(FailureCode::Interrupted) {
            return Err(Error::Invalid("failure code is reserved for close-out"));
        }
        if accepted.epoch != self.epoch {
            return Err(Error::Conflict("operation attempt is no longer open"));
        }
        check::payload(payload, check::MAX_OUTCOME, "outcome")?;
        let finished_at = now_ms();
        let mut finished = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?3,code=?4,finished_at=?5,revision=revision+1 WHERE op_k=?1 AND revision=?2 RETURNING {CORE},{KEY}"))
            .map_err(storage)?
            .query_row(
                params![accepted.op, check::to_i64(accepted.revision, "revision")?, state, code, finished_at],
                |row| terminal_record(row,state,code,finished_at),
            )
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("operation attempt is no longer open"))?;
        self.bytes += 24;
        self.store_outcome(accepted.op, payload)?;
        finished.outcome = payload.map(<[u8]>::to_vec);
        self.finished.push(finished.clone());
        Ok(finished)
    }

    /// Rule O10: apply one restart close-out, only if the row still has the
    /// state and revision the service read.
    pub fn close_operation(
        &mut self,
        op: OpKey,
        from: OperationState,
        from_revision: u64,
        close: Close,
    ) -> Result<OperationRecord> {
        let (state, code) = match (from, close) {
            (OperationState::Accepted, Close::Interrupted) => {
                (OperationState::Failed, Some(FailureCode::Interrupted))
            }
            (OperationState::Accepted, Close::Expired) => {
                (OperationState::Failed, Some(FailureCode::Expired))
            }
            (OperationState::Committing, Close::Unknown) => (OperationState::Unknown, None),
            _ => return Err(Error::Invalid("close-out does not apply to that state")),
        };
        let finished_at = now_ms();
        let closed = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?4,code=?5,finished_at=?6,revision=revision+1 WHERE op_k=?1 AND state=?2 AND revision=?3 RETURNING {CORE},{KEY}"))
            .map_err(storage)?
            .query_row(
                params![op.0, from, check::to_i64(from_revision, "revision")?, state, code, finished_at],
                |row| terminal_record(row,state,code,finished_at),
            )
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("operation changed since it was read"))?;
        self.bytes += 24;
        self.finished.push(closed.clone());
        Ok(closed)
    }

    /// Rule O11: settle an Unknown operation once reconciliation knows the
    /// outcome, conditional on the revision read.
    pub fn reconcile_operation(
        &mut self,
        op: OpKey,
        from_revision: u64,
        outcome: Outcome<'_>,
    ) -> Result<OperationRecord> {
        let (state, code, payload) = outcome.parts();
        check::payload(payload, check::MAX_OUTCOME, "outcome")?;
        let finished_at = now_ms();
        let mut settled = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?3,code=?4,finished_at=?5,revision=revision+1 WHERE op_k=?1 AND revision=?2 AND state=6 RETURNING {CORE},{KEY}"))
            .map_err(storage)?
            .query_row(
                params![op.0, check::to_i64(from_revision, "revision")?, state, code, finished_at],
                |row| terminal_record(row,state,code,finished_at),
            )
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("operation changed since it was read"))?;
        self.bytes += 24;
        self.store_outcome(op.0, payload)?;
        settled.outcome = payload.map(<[u8]>::to_vec);
        self.finished.push(settled.clone());
        Ok(settled)
    }
}

/// Predicate for the second external attempt's INSERT. A later attempt
/// must still name this process's live Committing revision.
pub(crate) const COMMITTING: &str = "EXISTS (SELECT 1 FROM durable_operations WHERE op_k=?2 AND state=2 AND owner_epoch=?4 AND revision=?7)";

/// Called only by `begin_effect`: the operation is about to send an external
/// attempt. Keeps this table's SQL in this module. The handle follows the
/// revision it wrote.
pub(crate) fn mark_committing(tx: &mut Tx<'_>, accepted: &mut Accepted) -> Result<()> {
    if accepted.epoch != tx.epoch {
        return Err(Error::Conflict("operation attempt is no longer open"));
    }
    let changed = tx
        .sql
        .prepare_cached("UPDATE durable_operations SET state=2,revision=revision+1,owner_epoch=?3,committing_at=?4 WHERE op_k=?1 AND revision=?2")
        .map_err(storage)?
        .execute(params![accepted.op, check::to_i64(accepted.revision, "revision")?, tx.epoch, now_ms()])
        .map_err(storage)?;
    if changed != 1 {
        return Err(Error::Conflict("operation attempt is no longer open"));
    }
    accepted.revision += 1;
    accepted.committing = true;
    tx.bytes += 16;
    Ok(())
}

/// One purge batch over `op_k` in `[low, high]`: removes finished rows whose
/// finish is at or before `finished_before`, their outcomes, and adds what it
/// actually deleted to the ledger and to each tenant's purge row. When it
/// removes rows: the DELETE, the outcomes DELETE, the ledger upsert and one
/// upsert per tenant touched. One statement when it removes none.
pub(crate) fn purge_batch(
    tx: &mut Tx<'_>,
    low: i64,
    high: i64,
    finished_before: i64,
) -> Result<i64> {
    let tenants: Vec<i64> = tx
        .sql
        .prepare_cached("DELETE FROM durable_operations WHERE op_k BETWEEN ?1 AND ?2 AND state IN (3,4,5) AND (code IS NULL OR code<>1) AND finished_at<=?3 RETURNING tenant_k")
        .map_err(storage)?
        .query_map(params![low, high, finished_before], |r| r.get(0))
        .map_err(storage)?
        .collect::<rusqlite::Result<_>>()
        .map_err(storage)?;
    // changes(): the rows this statement actually deleted.
    let removed = i64::try_from(tx.sql.changes()).map_err(|_| Error::Storage)?;
    if removed != i64::try_from(tenants.len()).map_err(|_| Error::Storage)? {
        return tx.poison(Error::Storage);
    }
    if removed == 0 {
        return Ok(0);
    }
    tx.sql
        .prepare_cached("DELETE FROM durable_operation_outcomes WHERE op_k BETWEEN ?1 AND ?2 AND op_k NOT IN (SELECT op_k FROM durable_operations WHERE op_k BETWEEN ?1 AND ?2)")
        .map_err(storage)?
        .execute(params![low, high])
        .map_err(storage)?;
    let total = tx.tally.purged_total + removed;
    tx.sql
        .prepare_cached("INSERT INTO durable_operation_purges(ledger,high_op_k,purged_total,purged_at) VALUES(1,?1,?2,?3) ON CONFLICT(ledger) DO UPDATE SET high_op_k=excluded.high_op_k,purged_total=excluded.purged_total,purged_at=excluded.purged_at")
        .map_err(storage)?
        .execute(params![tx.keys.op, total, now_ms()])
        .map_err(storage)?;
    tx.tally.purged_total = total;
    let mut per_tenant: HashMap<i64, i64> = HashMap::new();
    for tenant in tenants {
        *per_tenant.entry(tenant).or_default() += 1;
    }
    let mut per_tenant: Vec<(i64, i64)> = per_tenant.into_iter().collect();
    per_tenant.sort_unstable();
    for (tenant, count) in per_tenant {
        tx.sql
            .prepare_cached("INSERT INTO durable_tenant_purges(tenant_k,operations) VALUES(?1,?2) ON CONFLICT(tenant_k) DO UPDATE SET operations=operations+excluded.operations")
            .map_err(storage)?
            .execute(params![tenant, count])
            .map_err(storage)?;
        tx.tenant_purged(tenant, count);
    }
    Ok(removed)
}

/// Each tenant's purged operation rows (`durable_tenant_purges`), for the
/// per-tenant rebuild at open.
pub(crate) fn tenant_purges(c: &Connection) -> Result<Vec<(i64, i64)>> {
    c.prepare("SELECT tenant_k,operations FROM durable_tenant_purges")
        .map_err(storage)?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(storage)?
        .collect::<rusqlite::Result<_>>()
        .map_err(storage)
}

/// Operation rows per tenant with `op_k` in `(after, through]`: the period
/// scan behind the per-tenant totals (written at a period close, and
/// rebuilt at open for the current period).
pub(crate) fn tenant_accepts(c: &Connection, after: i64, through: i64) -> Result<Vec<(i64, i64)>> {
    c.prepare_cached("SELECT tenant_k,count(*) FROM durable_operations WHERE op_k>?1 AND op_k<=?2 GROUP BY tenant_k")
        .map_err(storage)?
        .query_map(params![after, through], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(storage)?
        .collect::<rusqlite::Result<_>>()
        .map_err(storage)
}

impl crate::Durable {
    /// Purge finished operations (Succeeded, Cancelled, Failed other than
    /// Interrupted) finished at or before `finished_before`, walking `op_k`
    /// in ranges of `batch` keys. Only rows of closed journal periods are
    /// purged (see [`crate::Durable::close_period`]), so each closed
    /// period's per-tenant totals stay exact. Each batch is its own short
    /// transaction on the worker, never grouped with intents.
    pub async fn purge_operations(
        &self,
        finished_before: i64,
        batch: usize,
    ) -> Result<PurgeReport> {
        let batch = i64::try_from(batch)
            .ok()
            .filter(|b| *b > 0)
            .ok_or(Error::Invalid("purge batch"))?;
        let high = self
            .write_solo(|tx| Ok(tx.keys.op.min(tx.tally.closed_op_k)))
            .await?
            .value;
        let mut report = PurgeReport::default();
        let mut low = 1;
        while low <= high {
            let top = (low + batch - 1).min(high);
            let done = self
                .write_solo(move |tx| purge_batch(tx, low, top, finished_before))
                .await?;
            report.removed += done.value;
            report.cost = report.cost + done.cost;
            report.batches += 1;
            low = top + 1;
        }
        Ok(report)
    }

    /// Purge one `op_k` range in one transaction, in any order relative to
    /// earlier purges. Clipped to closed periods like
    /// [`Durable::purge_operations`](crate::Durable::purge_operations).
    pub async fn purge_operation_range(
        &self,
        low: i64,
        high: i64,
        finished_before: i64,
    ) -> Result<PurgeReport> {
        let done = self
            .write_solo(move |tx| {
                let top = high.min(tx.keys.op).min(tx.tally.closed_op_k);
                if low > top {
                    return Ok(0);
                }
                purge_batch(tx, low.max(1), top, finished_before)
            })
            .await?;
        Ok(PurgeReport {
            removed: done.value,
            batches: 1,
            cost: done.cost,
        })
    }
}

impl Reads<'_> {
    /// The stored record for idempotent replay and status: one read on the
    /// unique key.
    pub fn operation(
        &self,
        owner: PrincipalKey,
        operation_id: &[u8],
    ) -> Result<Option<OperationRecord>> {
        check::key_bytes(operation_id, "operation_id")?;
        Ok(read(self.sql, owner.key, operation_id)?.filter(|record| record.owner == owner))
    }

    pub fn operation_by_key(&self, op: OpKey) -> Result<Option<OperationRecord>> {
        read_by_key(self.sql, op.0)
    }

    /// Rows restart recovery judges: Accepted, Committing and Unknown, every
    /// owner epoch included. Reads only the partial index.
    pub fn unfinished_operations(&self) -> Result<Vec<OperationRecord>> {
        self.sql
            .prepare_cached(&format!("SELECT {CORE},{STATUS},NULL,{KEY} FROM durable_operations o INDEXED BY durable_operations_open WHERE o.state<=2 OR o.state=6 ORDER BY o.op_k"))
            .map_err(storage)?
            .query_map([], keyed_outcome)
            .map_err(storage)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(storage)
    }
}
