//! The only writer of `durable_operations`. Results only.
//!
//! An operation is one row: Accepted at accept, then a final outcome. The one
//! intermediate state, Committing, is written only by
//! [`Tx::begin_effect`](crate::Tx::begin_effect), immediately before an
//! external attempt is sent; in-memory work never writes here. Every update
//! raises `revision`.
//!
//! Restart: the store does not decide. [`Reads::unfinished`] hands the service
//! plain rows (state, revision, owner epoch, deadline) for the runtime's
//! recovery function, and the service applies its decisions with
//! [`Tx::close_operation`], conditional on the revision it read: an Accepted
//! row closes Failed with code `interrupted` (or `expired` past its
//! deadline), a Committing row closes Unknown. A retry with the same
//! operation ID and digest re-accepts a row that failed `interrupted` as a new
//! attempt; any other stored row answers the retry with its record; a
//! different digest is a conflict. Authorization is the caller's: check
//! current authorization before acting on a replayed record.
use crate::check::{self, now_ms, storage};
use crate::worker::{Reads, Tx};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension, Row};

/// Failure code a restart writes for an Accepted operation of a dead process.
pub const INTERRUPTED: &str = "interrupted";
/// Failure code for an operation whose deadline passed.
pub const EXPIRED: &str = "expired";

/// The idempotency key: the client's logical mutation ID within its owner.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct OperationKey {
    pub tenant_id: String,
    pub owner_id: String,
    pub operation_id: String,
}

impl OperationKey {
    pub fn new(
        tenant_id: impl Into<String>,
        owner_id: impl Into<String>,
        operation_id: impl Into<String>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            owner_id: owner_id.into(),
            operation_id: operation_id.into(),
        }
    }

    fn check(&self) -> Result<()> {
        check::id(&self.tenant_id, "tenant_id")?;
        check::id(&self.owner_id, "owner_id")?;
        check::id(&self.operation_id, "operation_id")
    }
}

/// The accepted original command.
#[derive(Clone, Copy, Debug)]
pub struct AcceptIntent<'a> {
    pub key: &'a OperationKey,
    pub command_type: &'a str,
    /// SHA-256 of the canonical command, lowercase hex.
    pub digest: &'a str,
    pub conversation_id: Option<&'a str>,
    pub session_id: Option<&'a str>,
    pub intent_json: Option<&'a str>,
    /// Wall-clock deadline in Unix milliseconds, if the command has one.
    pub expires_at: Option<i64>,
}

/// Proof that this process accepted an operation and has not finished it.
/// Only [`Tx::accept`] makes one and [`Tx::finish`] consumes it, so an effect
/// cannot begin, and an operation cannot finish, after the finish.
#[derive(Debug)]
pub struct Accepted {
    record_id: i64,
    attempt: u32,
    key: OperationKey,
}

impl Accepted {
    pub fn record_id(&self) -> i64 {
        self.record_id
    }
    pub fn attempt(&self) -> u32 {
        self.attempt
    }
    pub fn key(&self) -> &OperationKey {
        &self.key
    }
    pub fn link(&self) -> OperationLink {
        OperationLink {
            record_id: self.record_id,
            operation_id: self.key.operation_id.clone(),
        }
    }
}

/// Names an operation in a journal entry or call record. Made only from an
/// accepted handle or a stored record, so it cannot misstate the pair.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationLink {
    pub(crate) record_id: i64,
    pub(crate) operation_id: String,
}

impl OperationLink {
    pub fn record_id(&self) -> i64 {
        self.record_id
    }
    pub fn operation_id(&self) -> &str {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationState {
    Accepted,
    /// An external attempt is about to be, or was, sent.
    Committing,
    Succeeded,
    /// With a code; `interrupted` and `expired` are written only by close-out.
    Failed,
    /// A restart found it Committing; awaiting reconciliation.
    Unknown,
}

impl OperationState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Committing => "committing",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
    fn parse(text: &str) -> rusqlite::Result<Self> {
        Ok(match text {
            "accepted" => Self::Accepted,
            "committing" => Self::Committing,
            "succeeded" => Self::Succeeded,
            "failed" => Self::Failed,
            "unknown" => Self::Unknown,
            _ => return Err(rusqlite::Error::InvalidQuery),
        })
    }
    /// Accepted or Committing: the owning process may still finish it.
    pub fn is_open(self) -> bool {
        matches!(self, Self::Accepted | Self::Committing)
    }
}

/// The final outcome a command reports.
#[derive(Clone, Copy, Debug)]
pub enum Outcome<'a> {
    Succeeded(Option<&'a str>),
    Failed {
        code: &'a str,
        outcome_json: Option<&'a str>,
    },
}

/// A restart close-out the service applies from the runtime's recovery plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Close {
    /// Accepted, nothing sent: Failed with code `interrupted`; retryable.
    Interrupted,
    /// Accepted and past its deadline: Failed with code `expired`.
    Expired,
    /// Committing: an external attempt may have taken effect.
    Unknown,
}

/// An operation as stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationRecord {
    pub record_id: i64,
    pub key: OperationKey,
    pub command_type: String,
    pub digest: String,
    pub state: OperationState,
    pub code: Option<String>,
    pub attempt: u32,
    pub revision: u64,
    pub owner_epoch: String,
    pub expires_at: Option<i64>,
    pub outcome_json: Option<String>,
    pub accepted_at: i64,
    pub finished_at: Option<i64>,
}

impl OperationRecord {
    pub fn link(&self) -> OperationLink {
        OperationLink {
            record_id: self.record_id,
            operation_id: self.key.operation_id.clone(),
        }
    }
}

const COLUMNS: &str = "record_id,tenant_id,owner_id,operation_id,command_type,digest,state,code,attempt,revision,owner_epoch,expires_at,outcome_json,accepted_at,finished_at";

fn record(r: &Row<'_>) -> rusqlite::Result<OperationRecord> {
    Ok(OperationRecord {
        record_id: r.get(0)?,
        key: OperationKey {
            tenant_id: r.get(1)?,
            owner_id: r.get(2)?,
            operation_id: r.get(3)?,
        },
        command_type: r.get(4)?,
        digest: r.get(5)?,
        state: OperationState::parse(&r.get::<_, String>(6)?)?,
        code: r.get(7)?,
        attempt: r.get(8)?,
        revision: r.get(9)?,
        owner_epoch: r.get(10)?,
        expires_at: r.get(11)?,
        outcome_json: r.get(12)?,
        accepted_at: r.get(13)?,
        finished_at: r.get(14)?,
    })
}

fn read(c: &Connection, key: &OperationKey) -> Result<Option<OperationRecord>> {
    c.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM durable_operations WHERE tenant_id=?1 AND owner_id=?2 AND operation_id=?3"
    ))
    .map_err(storage)?
    .query_row(params![key.tenant_id, key.owner_id, key.operation_id], record)
    .optional()
    .map_err(storage)
}

impl Tx<'_> {
    /// Rules O1 to O5 and O7. A new operation is one INSERT.
    pub fn accept(&mut self, intent: AcceptIntent<'_>) -> Result<Accept> {
        intent.key.check()?;
        check::token(intent.command_type, "command_type")?;
        check::digest(intent.digest)?;
        check::optional_id(intent.conversation_id, "conversation_id")?;
        check::optional_id(intent.session_id, "session_id")?;
        check::json(intent.intent_json, check::MAX_DOCUMENT, "intent_json")?;
        if let Some(at) = intent.expires_at {
            check::time(at, "expires_at")?;
        }
        let key = intent.key;
        let now = now_ms();
        let inserted: Option<i64> = self
            .sql
            .prepare_cached("INSERT INTO durable_operations(tenant_id,owner_id,operation_id,command_type,digest,conversation_id,session_id,intent_json,state,attempt,revision,owner_epoch,expires_at,accepted_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'accepted',1,1,?9,?10,?11) ON CONFLICT(tenant_id,owner_id,operation_id) DO NOTHING RETURNING record_id")
            .map_err(storage)?
            .query_row(
                params![key.tenant_id, key.owner_id, key.operation_id, intent.command_type, intent.digest, intent.conversation_id, intent.session_id, intent.intent_json, self.epoch, intent.expires_at, now],
                |r| r.get(0),
            )
            .optional()
            .map_err(storage)?;
        if let Some(record_id) = inserted {
            return Ok(Accept::New(Accepted {
                record_id,
                attempt: 1,
                key: key.clone(),
            }));
        }
        let existing = read(&self.sql, key)?.ok_or(Error::Storage)?;
        if existing.digest != intent.digest || existing.command_type != intent.command_type {
            return Err(Error::Conflict(
                "operation ID was used for a different command",
            ));
        }
        let retryable = existing.state == OperationState::Failed
            && existing.code.as_deref() == Some(INTERRUPTED);
        if !retryable {
            return Ok(Accept::Replay(existing));
        }
        let attempt: u32 = self
            .sql
            .prepare_cached("UPDATE durable_operations SET state='accepted',code=NULL,attempt=attempt+1,revision=revision+1,owner_epoch=?3,expires_at=?4,accepted_at=?5,outcome_json=NULL,finished_at=NULL WHERE record_id=?1 AND revision=?2 RETURNING attempt")
            .map_err(storage)?
            .query_row(
                params![existing.record_id, existing.revision, self.epoch, intent.expires_at, now],
                |r| r.get(0),
            )
            .map_err(storage)?;
        Ok(Accept::New(Accepted {
            record_id: existing.record_id,
            attempt,
            key: key.clone(),
        }))
    }

    /// Rules O4, O8 and O9: one UPDATE from Accepted or Committing to the
    /// final outcome, only for the attempt the handle names. Waiters wake
    /// after the commit.
    pub fn finish(&mut self, accepted: Accepted, outcome: Outcome<'_>) -> Result<OperationRecord> {
        let (state, code, document) = match outcome {
            Outcome::Succeeded(d) => (OperationState::Succeeded, None, d),
            Outcome::Failed { code, outcome_json } => {
                check::token(code, "failure code")?;
                if code == INTERRUPTED || code == EXPIRED {
                    return Err(Error::Invalid("failure code is reserved for close-out"));
                }
                (OperationState::Failed, Some(code), outcome_json)
            }
        };
        check::json(document, check::MAX_DOCUMENT, "outcome_json")?;
        let finished = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?2,code=?3,outcome_json=?4,finished_at=?5,revision=revision+1 WHERE record_id=?1 AND attempt=?6 AND state IN ('accepted','committing') RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(
                params![accepted.record_id, state.as_str(), code, document, now_ms(), accepted.attempt],
                record,
            )
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("operation attempt is no longer open"))?;
        self.finished.push(finished.clone());
        Ok(finished)
    }

    /// Rule O10: apply one restart close-out, only if the row still has the
    /// state and revision the service read. Interrupted and Expired close an
    /// Accepted row; Unknown closes a Committing row.
    pub fn close_operation(
        &mut self,
        record_id: i64,
        from: OperationState,
        from_revision: u64,
        close: Close,
    ) -> Result<OperationRecord> {
        let (state, code) = match (from, close) {
            (OperationState::Accepted, Close::Interrupted) => ("failed", Some(INTERRUPTED)),
            (OperationState::Accepted, Close::Expired) => ("failed", Some(EXPIRED)),
            (OperationState::Committing, Close::Unknown) => ("unknown", None),
            _ => return Err(Error::Invalid("close-out does not apply to that state")),
        };
        let closed = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?4,code=?5,finished_at=?6,revision=revision+1 WHERE record_id=?1 AND state=?2 AND revision=?3 RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(
                params![record_id, from.as_str(), check::to_i64(from_revision, "revision")?, state, code, now_ms()],
                record,
            )
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("operation changed since it was read"))?;
        self.finished.push(closed.clone());
        Ok(closed)
    }

    /// Rule O11: settle an Unknown operation once reconciliation knows the
    /// outcome, conditional on the revision read.
    pub fn reconcile_operation(
        &mut self,
        record_id: i64,
        from_revision: u64,
        outcome: Outcome<'_>,
    ) -> Result<OperationRecord> {
        let (state, code, document) = match outcome {
            Outcome::Succeeded(d) => (OperationState::Succeeded, None, d),
            Outcome::Failed { code, outcome_json } => {
                check::token(code, "failure code")?;
                (OperationState::Failed, Some(code), outcome_json)
            }
        };
        check::json(document, check::MAX_DOCUMENT, "outcome_json")?;
        let settled = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?3,code=?4,outcome_json=?5,finished_at=?6,revision=revision+1 WHERE record_id=?1 AND revision=?2 AND state='unknown' RETURNING {COLUMNS}"))
            .map_err(storage)?
            .query_row(
                params![record_id, check::to_i64(from_revision, "revision")?, state.as_str(), code, document, now_ms()],
                record,
            )
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("operation changed since it was read"))?;
        self.finished.push(settled.clone());
        Ok(settled)
    }
}

/// Called only by `begin_effect`: the operation is about to send an external
/// attempt. Keeps the SQL for this table in this module.
pub(crate) fn mark_committing(tx: &Tx<'_>, accepted: &Accepted) -> Result<()> {
    let changed = tx
        .sql
        .prepare_cached("UPDATE durable_operations SET state='committing',revision=revision+1,owner_epoch=?3 WHERE record_id=?1 AND attempt=?2 AND state IN ('accepted','committing')")
        .map_err(storage)?
        .execute(params![accepted.record_id, accepted.attempt, tx.epoch])
        .map_err(storage)?;
    if changed != 1 {
        return Err(Error::Conflict("operation attempt is no longer open"));
    }
    Ok(())
}

impl Reads<'_> {
    /// The stored record for idempotent replay and status.
    pub fn operation(&self, key: &OperationKey) -> Result<Option<OperationRecord>> {
        key.check()?;
        read(self.sql, key)
    }

    /// Rows restart recovery judges: Accepted, Committing and Unknown, every
    /// owner epoch included (the recovery function leaves its own epoch's).
    pub fn unfinished_operations(&self) -> Result<Vec<OperationRecord>> {
        self.sql
            .prepare_cached(&format!("SELECT {COLUMNS} FROM durable_operations WHERE state IN ('accepted','committing','unknown') ORDER BY record_id"))
            .map_err(storage)?
            .query_map([], record)
            .map_err(storage)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(storage)
    }
}

pub(crate) fn read_for_wait(c: &Connection, key: &OperationKey) -> Result<Option<OperationRecord>> {
    read(c, key)
}
