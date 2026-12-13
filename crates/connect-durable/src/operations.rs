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
//! # Live-operation count with purge holes
//!
//! Keys are dense: `op_k` runs from 1 to the highest assigned key with no
//! gaps at write time. Purge ([`crate::Durable::purge_operations`]) removes
//! only finished rows (Succeeded, Cancelled, Failed other than
//! `Interrupted`), so Accepted, Committing, Unknown and Interrupted rows stay
//! and leave holes around them. Each purge batch, in its own transaction,
//! upserts the single ledger row with the cumulative `removed_total` and the
//! highest key assigned. The live count is therefore
//! `max(max(op_k), high_op_k) - removed_total`: O(1) at open, exact after
//! every commit, and no row is written per admission.
use crate::check::{self, now_ms, storage};
use crate::codes::{CapacityKind, Command, FailureCode, OperationState};
use crate::keys::{Keys, OpKey, PrincipalKey, SessionKey, TenantKey};
use crate::worker::{Reads, Tally, Tx};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension, Row};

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
    /// `r`, the admitted terminal reserve: required for a `Native` command
    /// and NULL for every other capacity kind.
    pub terminal_reserve: Option<u16>,
    /// Wall-clock deadline in Unix milliseconds, if the command has one.
    pub expires_at: Option<i64>,
}

/// Proof that this process accepted an operation and has not finished it.
/// Only [`Tx::accept`] makes one and [`Tx::finish`] consumes it.
#[derive(Debug)]
pub struct Accepted {
    pub(crate) op: i64,
    pub(crate) revision: u64,
    pub(crate) operation_id: Vec<u8>,
}

impl Accepted {
    pub fn op(&self) -> OpKey {
        OpKey(self.op)
    }
    /// The revision this handle last wrote.
    pub fn revision(&self) -> u64 {
        self.revision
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
    /// Accepted and past its deadline: Failed with code `Expired`.
    Expired,
    /// Committing: an external attempt may have taken effect.
    Unknown,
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
    pub finished_at: Option<i64>,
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
    /// The capacity kind, derived from the command code.
    pub fn capacity_kind(&self) -> CapacityKind {
        self.command.capacity_kind()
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

const COLUMNS: &str = "o.op_k,o.owner_k,o.tenant_k,o.operation_id,o.command,o.digest,o.session_k,o.state,o.code,o.revision,o.owner_epoch,o.terminal_reserve,o.expires_at,o.accepted_at,o.finished_at";
const RETURNING: &str = "op_k,owner_k,tenant_k,operation_id,command,digest,session_k,state,code,revision,owner_epoch,terminal_reserve,expires_at,accepted_at,finished_at";

fn record(r: &Row<'_>) -> rusqlite::Result<OperationRecord> {
    Ok(OperationRecord {
        op: OpKey(r.get(0)?),
        owner: PrincipalKey {
            key: r.get(1)?,
            tenant: r.get(2)?,
        },
        operation_id: r.get(3)?,
        command: r.get(4)?,
        digest: r.get(5)?,
        session: r.get::<_, Option<i64>>(6)?.map(SessionKey),
        state: r.get(7)?,
        code: r.get(8)?,
        revision: r.get(9)?,
        owner_epoch: r.get(10)?,
        terminal_reserve: r.get(11)?,
        expires_at: r.get(12)?,
        accepted_at: r.get(13)?,
        finished_at: r.get(14)?,
        outcome: None,
    })
}

fn with_outcome(r: &Row<'_>) -> rusqlite::Result<OperationRecord> {
    let mut found = record(r)?;
    found.outcome = r.get(15)?;
    Ok(found)
}

fn read(c: &Connection, owner: i64, operation_id: &[u8]) -> Result<Option<OperationRecord>> {
    c.prepare_cached(&format!(
        "SELECT {COLUMNS},x.outcome FROM durable_operations o LEFT JOIN durable_operation_outcomes x ON x.op_k=o.op_k WHERE o.owner_k=?1 AND o.operation_id=?2"
    ))
    .map_err(storage)?
    .query_row(params![owner, operation_id], with_outcome)
    .optional()
    .map_err(storage)
}

pub(crate) fn read_by_key(c: &Connection, op: i64) -> Result<Option<OperationRecord>> {
    c.prepare_cached(&format!(
        "SELECT {COLUMNS},x.outcome FROM durable_operations o LEFT JOIN durable_operation_outcomes x ON x.op_k=o.op_k WHERE o.op_k=?1"
    ))
    .map_err(storage)?
    .query_row([op], with_outcome)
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
            "SELECT high_op_k,removed_total FROM durable_operation_purges WHERE ledger=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(storage)?;
    let (high, removed) = ledger.unwrap_or((0, 0));
    keys.op = max.max(high);
    tally.removed_total = removed;
    Ok(())
}

fn check_reserve(command: Command, reserve: Option<u16>) -> Result<()> {
    match (command.capacity_kind(), reserve) {
        (CapacityKind::Native, Some(_)) => Ok(()),
        (CapacityKind::Native, None) => Err(Error::Invalid(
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

    /// Rules O1 to O7. A new operation is one INSERT. A duplicate (same
    /// owner and operation ID) writes nothing: the INSERT does nothing and
    /// one read on the unique key returns the stored record. The runtime's
    /// owner answers duplicates it still holds without reaching here.
    pub fn accept(&mut self, intent: AcceptIntent<'_>) -> Result<Accept> {
        check::key_bytes(intent.operation_id, "operation_id")?;
        check::assigned(intent.owner.key, self.keys.principal, "owner key")?;
        check_reserve(intent.command, intent.terminal_reserve)?;
        if let Some(session) = intent.session {
            check::assigned(session.0, self.keys.session, "session key")?;
        }
        if let Some(at) = intent.expires_at {
            check::time(at, "expires_at")?;
        }
        let now = now_ms();
        let op = self.keys.op + 1;
        let inserted = self
            .sql
            .prepare_cached("INSERT INTO durable_operations(op_k,tenant_k,owner_k,operation_id,command,digest,session_k,state,revision,owner_epoch,terminal_reserve,expires_at,accepted_at) VALUES(?1,?2,?3,?4,?5,?6,?7,1,1,?8,?9,?10,?11) ON CONFLICT(owner_k,operation_id) DO NOTHING")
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
                now
            ])
            .map_err(storage)?;
        if inserted == 1 {
            self.keys.op = op;
            self.bytes += 80 + intent.operation_id.len();
            return Ok(Accept::New(Accepted {
                op,
                revision: 1,
                operation_id: intent.operation_id.to_vec(),
            }));
        }
        let existing =
            read(self.sql, intent.owner.key, intent.operation_id)?.ok_or(Error::Storage)?;
        if existing.digest != *intent.digest || existing.command != intent.command {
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
            .prepare_cached("UPDATE durable_operations SET state=1,code=NULL,revision=revision+1,owner_epoch=?3,terminal_reserve=?4,expires_at=?5,accepted_at=?6,finished_at=NULL WHERE op_k=?1 AND revision=?2 RETURNING revision")
            .map_err(storage)?
            .query_row(
                params![existing.op.0, check::to_i64(existing.revision, "revision")?, self.epoch, intent.terminal_reserve, intent.expires_at, now],
                |r| r.get(0),
            )
            .map_err(storage)?;
        Ok(Accept::New(Accepted {
            op: existing.op.0,
            revision,
            operation_id: existing.operation_id,
        }))
    }

    /// Rules O8 and O9: one UPDATE to the final outcome, only at the
    /// revision the handle names, plus one INSERT when there is a payload.
    /// Waiters wake after the commit.
    pub fn finish(&mut self, accepted: Accepted, outcome: Outcome<'_>) -> Result<OperationRecord> {
        let (state, code, payload) = outcome.parts();
        if matches!(code, Some(FailureCode::Interrupted | FailureCode::Expired)) {
            return Err(Error::Invalid("failure code is reserved for close-out"));
        }
        check::payload(payload, check::MAX_OUTCOME, "outcome")?;
        let mut finished = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?3,code=?4,finished_at=?5,revision=revision+1 WHERE op_k=?1 AND revision=?2 RETURNING {RETURNING}"))
            .map_err(storage)?
            .query_row(
                params![accepted.op, check::to_i64(accepted.revision, "revision")?, state, code, now_ms()],
                record,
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
        let closed = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?4,code=?5,finished_at=?6,revision=revision+1 WHERE op_k=?1 AND state=?2 AND revision=?3 RETURNING {RETURNING}"))
            .map_err(storage)?
            .query_row(
                params![op.0, from, check::to_i64(from_revision, "revision")?, state, code, now_ms()],
                record,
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
        let mut settled = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?3,code=?4,finished_at=?5,revision=revision+1 WHERE op_k=?1 AND revision=?2 AND state=6 RETURNING {RETURNING}"))
            .map_err(storage)?
            .query_row(
                params![op.0, check::to_i64(from_revision, "revision")?, state, code, now_ms()],
                record,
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

/// Called only by `begin_effect`: the operation is about to send an external
/// attempt. Keeps this table's SQL in this module. The handle follows the
/// revision it wrote.
pub(crate) fn mark_committing(tx: &mut Tx<'_>, accepted: &mut Accepted) -> Result<()> {
    let changed = tx
        .sql
        .prepare_cached("UPDATE durable_operations SET state=2,revision=revision+1,owner_epoch=?3 WHERE op_k=?1 AND revision=?2")
        .map_err(storage)?
        .execute(params![accepted.op, check::to_i64(accepted.revision, "revision")?, tx.epoch])
        .map_err(storage)?;
    if changed != 1 {
        return Err(Error::Conflict("operation attempt is no longer open"));
    }
    accepted.revision += 1;
    tx.bytes += 16;
    Ok(())
}

/// One purge batch over `op_k` in `[low, high]`: removes finished rows whose
/// finish is at or before `finished_before`, their outcomes, and records the
/// count in the ledger row. Three statements when it removes rows, one when
/// it removes none.
pub(crate) fn purge_batch(
    tx: &mut Tx<'_>,
    low: i64,
    high: i64,
    finished_before: i64,
) -> Result<i64> {
    let removed = tx
        .sql
        .prepare_cached("DELETE FROM durable_operations WHERE op_k BETWEEN ?1 AND ?2 AND state IN (3,4,5) AND (code IS NULL OR code<>1) AND finished_at<=?3")
        .map_err(storage)?
        .execute(params![low, high, finished_before])
        .map_err(storage)?;
    let removed = i64::try_from(removed).map_err(|_| Error::Storage)?;
    if removed == 0 {
        return Ok(0);
    }
    tx.sql
        .prepare_cached("DELETE FROM durable_operation_outcomes WHERE op_k BETWEEN ?1 AND ?2 AND op_k NOT IN (SELECT op_k FROM durable_operations WHERE op_k BETWEEN ?1 AND ?2)")
        .map_err(storage)?
        .execute(params![low, high])
        .map_err(storage)?;
    let total = tx.tally.removed_total + removed;
    tx.sql
        .prepare_cached("INSERT INTO durable_operation_purges(ledger,high_op_k,removed_total,purged_at) VALUES(1,?1,?2,?3) ON CONFLICT(ledger) DO UPDATE SET high_op_k=excluded.high_op_k,removed_total=excluded.removed_total,purged_at=excluded.purged_at")
        .map_err(storage)?
        .execute(params![tx.keys.op, total, now_ms()])
        .map_err(storage)?;
    tx.tally.removed_total = total;
    Ok(removed)
}

impl crate::Durable {
    /// Purge finished operations (Succeeded, Cancelled, Failed other than
    /// Interrupted) finished at or before `finished_before`, walking `op_k`
    /// in ranges of `batch` keys. Each batch is its own short transaction
    /// on the worker, never grouped with intents, and records its count in
    /// the ledger row so the live count stays exact.
    pub async fn purge_operations(
        &self,
        finished_before: i64,
        batch: usize,
    ) -> Result<PurgeReport> {
        let batch = i64::try_from(batch)
            .ok()
            .filter(|b| *b > 0)
            .ok_or(Error::Invalid("purge batch"))?;
        let high = self.write_solo(|tx| Ok(tx.keys.op)).await?.value;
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
        read(self.sql, owner.key, operation_id)
    }

    pub fn operation_by_key(&self, op: OpKey) -> Result<Option<OperationRecord>> {
        read_by_key(self.sql, op.0)
    }

    /// Rows restart recovery judges: Accepted, Committing and Unknown, every
    /// owner epoch included. Reads only the partial index.
    pub fn unfinished_operations(&self) -> Result<Vec<OperationRecord>> {
        self.sql
            .prepare_cached(&format!("SELECT {COLUMNS},NULL FROM durable_operations o WHERE o.state IN (1,2,6) ORDER BY o.op_k"))
            .map_err(storage)?
            .query_map([], with_outcome)
            .map_err(storage)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(storage)
    }
}
