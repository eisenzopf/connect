//! Writes operation results and their separate outcome payloads. Explicit
//! retirement preserves the original identity in the append-only journal.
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
//! and appends a private digest tombstone for each retired original in one
//! batch. Recovery restores the highest key and live counts from the unpurged
//! rows and those facts. The old aggregate purge tables are never updated.
use crate::check::{self, now_ms, storage};
use crate::codes::{CapacityKind, Command, FailureCode, OperationState};
use crate::keys::{Keys, OpKey, PrincipalKey, SessionKey};
use crate::worker::{Reads, Tally, Tx};
use crate::{Error, OperationSource, Result};
#[path = "operation_types.rs"]
mod types;
use rusqlite::{params, Connection, OptionalExtension, Row};
pub use types::{
    Accept, AcceptIntent, Accepted, Close, OperationLink, OperationRecord, Outcome, PurgeReport,
    Status,
};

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

#[path = "operation_rows.rs"]
mod rows;
use rows::{
    keyed_outcome, next_revision, terminal_record, with_outcome, ADMISSION, CORE, KEY, STATUS,
};

// A terminal row's update time is its finish. An open row has no
// result. Fetch only the one value relevant to the current state.
const OUTCOME: &str = "CASE WHEN finished_at IS NOT NULL THEN (SELECT outcome FROM durable_operation_outcomes x WHERE x.op_k=o.op_k) ELSE committing_at END";

/// A Store adapter that still reserves names in the shared transaction
/// must not reuse an existing Session offer. Never expose its owner.
pub fn offer_name_taken_in(c: &Connection, id: &str) -> Result<bool> {
    check::id(id, "connection_id")?;
    c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM durable_operations WHERE command<2 AND connection_id=?1)",
    )
    .map_err(storage)?
    .query_row([id], |row| row.get(0))
    .map_err(storage)
}

/// Visit the completed replacement receipts for one authorized Session
/// in an existing snapshot transaction. Only the operation writer knows
/// this schema. Stream one result at a time, and refuse overflow instead
/// of projecting a truncated chain as the current topology.
pub fn visit_published_replacements_in(
    c: &Connection,
    tenant: crate::TenantKey,
    conversation_key: i64,
    session: &str,
    limit: usize,
    mut visit: impl FnMut(OperationRecord) -> Result<()>,
) -> Result<()> {
    check::id(session, "session_id")?;
    if tenant.get() <= 0 || conversation_key <= 0 || limit == 0 {
        return Err(Error::Invalid("invalid replacement history scope"));
    }
    let mut statement = c
        .prepare_cached(&format!(
            "SELECT {CORE},{ADMISSION},op_k,revision,{STATUS},{OUTCOME},{KEY} FROM durable_operations o
         INDEXED BY durable_operations_published
         WHERE session_id IS NOT NULL AND state=3 AND command=2 AND journal_conversation_k=?1 AND session_id=?2 AND tenant_k=?3
         ORDER BY expected_revision"
        ))
        .map_err(storage)?;
    let mut rows = statement
        .query(params![conversation_key, session, tenant.get()])
        .map_err(storage)?;
    let mut found = crate::movement_ledger::published(c, tenant, conversation_key, session, limit)?;
    while let Some(row) = rows.next().map_err(storage)? {
        if found.len() == limit {
            return Err(Error::Invalid(
                "replacement history exceeds snapshot budget",
            ));
        }
        let record = keyed_outcome(row).map_err(storage)?;
        if record.command != Command::ConnectionReplace
            || record.status()? != Status::Succeeded
            || record.finished_at.is_none()
            || record.outcome.is_none()
        {
            return Err(Error::Invalid("malformed replacement history"));
        }
        found.push(record);
    }
    found.sort_unstable_by_key(|row| {
        (
            row.source.as_ref().and_then(|s| s.expected_revision),
            row.op,
        )
    });
    found.into_iter().try_for_each(&mut visit)
}

// The schema and the typed keys are both non-null. IS preserves index
// equality here and avoids two redundant NULL branches on every replay.
fn read(c: &Connection, owner: i64, operation_id: &[u8]) -> Result<Option<OperationRecord>> {
    c.prepare_cached(&format!(
        "SELECT {CORE},{ADMISSION},op_k,revision,{STATUS},{OUTCOME} FROM durable_operations o WHERE o.owner_k IS ?1 AND o.operation_id IS ?2"
    ))
    .map_err(storage)?
    .query_row(params![owner, operation_id], |row|with_outcome(row,(owner,operation_id.to_vec())))
    .optional()
    .map_err(storage)
}

pub(crate) fn read_by_key(c: &Connection, op: i64) -> Result<Option<OperationRecord>> {
    c.prepare_cached(&format!(
        "SELECT {CORE},{ADMISSION},op_k,revision,{STATUS},{OUTCOME},{KEY} FROM durable_operations o WHERE o.op_k=?1"
    ))
    .map_err(storage)?
    .query_row([op], keyed_outcome)
    .optional()
    .map_err(storage)
}

pub(crate) fn seed(c: &Connection, keys: &mut Keys, tally: &mut Tally) -> Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static WRITER: AtomicU64 = AtomicU64::new(1);
    keys.writer = WRITER
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .map_err(|_| Error::Storage)?;
    let (max, shared) = c
        .query_row(
            "SELECT coalesce(max(op_k),0),
                    EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='operations')
               FROM durable_operations",
            [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?)),
        )
        .map_err(storage)?;
    keys.shared_operations = shared;
    keys.op = max;
    keys.legacy_high = max;
    keys.operation_tail_removed = false;
    tally.purged_total = 0;
    Ok(())
}

pub(crate) fn restore_names(
    c: &Connection,
    names: &mut crate::originals::Originals,
    closed: i64,
    shared: bool,
) -> Result<std::collections::HashMap<i64, i64>> {
    let mut current = std::collections::HashMap::new();
    let receipts = if shared {
        concat!(
            "SELECT b.tenant_k,b.owner_k,b.operation_id,b.op_k,EXISTS (SELECT 1 FROM ",
            crate::provisioning::public_owner!("b.tenant_k", "b.owner_k"),
            " p LEFT JOIN main.operations o ON o.tenant_id=p.tenant_id AND o.owner_id=p.owner_id
                 AND o.operation_id=CAST(b.operation_id AS TEXT)
             WHERE p.tenant_k=b.tenant_k AND o.operation_id IS NULL) FROM durable_operations b"
        )
    } else {
        "SELECT tenant_k,owner_k,operation_id,op_k,1 FROM durable_operations"
    };
    let mut query = c
        .prepare(&format!(
            "{receipts}{}",
            crate::provisioning::OWNER_DIRECTORY
        ))
        .map_err(storage)?;
    let mut rows = query.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        if row.get_ref(3).map_err(storage)?.data_type() == rusqlite::types::Type::Null {
            names
                .principals
                .insert(row.get(1).map_err(storage)?, row.get(0).map_err(storage)?);
            continue;
        }
        let name = crate::originals::Name::new(
            row.get(0).map_err(storage)?,
            row.get(1).map_err(storage)?,
            row.get_ref(2)
                .map_err(storage)?
                .as_blob()
                .map_err(|_| Error::Storage)?,
        );
        if !row.get::<_, bool>(4).map_err(storage)? {
            return Err(Error::Conflict("ambiguous legacy operation owner"));
        }
        if row.get::<_, i64>(3).map_err(storage)? > closed {
            *current
                .entry(row.get::<_, i64>(0).map_err(storage)?)
                .or_default() += 1;
        }
        names.restore(name, crate::originals::Owner::Operation)?;
    }
    Ok(current)
}

pub(crate) fn check_reserve(command: Command, reserve: Option<u16>) -> Result<()> {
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

// Only the physical movement writer can run outside the ordered worker.
// It cannot consult a provisional in-memory name before the Store commits.
macro_rules! external_movement_available {
    () => {
        "NOT EXISTS (SELECT 1 FROM durable_operations n
         WHERE n.owner_k=b.actor_k AND n.tenant_k=b.tenant_k
         AND n.operation_id=CAST(b.mutation_id AS BLOB))"
    };
}
pub(crate) use external_movement_available;

// The Store still owns unswitched commands. Its unique key uses public
// tenant and principal names and a TEXT operation ID. Resolve the bound
// numeric keys in the same INSERT, never the caller's asserted source.
// The standalone writer keeps its original single VALUES append.
macro_rules! append {
    ($column:literal,$value:literal,$shared:expr) => {
        if $shared {
            append!($column, $value, "SELECT ", concat!(
                " WHERE EXISTS(SELECT 1 FROM ",
                crate::provisioning::public_owner!("?1","?2"),
                " p LEFT JOIN main.operations o ON o.tenant_id=p.tenant_id AND o.owner_id=p.owner_id
                  AND o.operation_id=CAST(?3 AS TEXT) WHERE p.tenant_k=?1 AND o.operation_id IS NULL)"
            ))
        } else {
            append!($column, $value, "VALUES(", ")")
        }
    };
    ($column:literal,$value:literal,$begin:literal,$end:expr) => {
        concat!(
            "INSERT INTO durable_operations(tenant_k,owner_k,operation_id,command,digest,session_k,",
            "state,revision,owner_epoch,terminal_reserve,expires_at,accepted_at,journal_conversation_k,",
            "conversation_id,session_id,connection_id,expected_revision,actor_participant_id,actor_epoch,",
            "initiator_identity,retained_identity,retained_connection_id,candidate_connection_id,",
            "media_reservation,replacement_transport",$column,") ",
            $begin, "?1,?2,?3,?4,?5,?6,1,1,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23",
            $value, $end, " ON CONFLICT(operation_id,owner_k) DO NOTHING ",
            "ON CONFLICT(connection_id) WHERE command<2 AND connection_id IS NOT NULL DO NOTHING"
        )
    };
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
    /// Only a fresh internal stream reconciliation also reads the public
    /// selection by key. Replaying a known result never needs its parent.
    pub fn accept_with_source(
        &mut self,
        intent: AcceptIntent<'_>,
        source: Option<&OperationSource>,
    ) -> Result<Accept> {
        let reconcile = intent.command == Command::StreamReconcile;
        if intent.command == Command::SessionEnd
            && (source.is_none()
                || intent.journal.is_none()
                || intent.expires_at.is_none()
                || intent.terminal_reserve.is_some())
        {
            return Err(Error::Invalid("unscoped Session end"));
        }
        if reconcile
            && (source.is_none() || intent.expires_at.is_none() || intent.journal.is_none())
        {
            return Err(Error::Invalid("unscoped stream reconciliation"));
        }
        let source_bytes = source
            .map(|s| s.bound_bytes(intent.command))
            .transpose()?
            .unwrap_or_default();
        let subjects = source.and_then(OperationSource::subjects);
        let authority = source.and_then(OperationSource::replacement);
        let transport = authority
            .map(|a| {
                a.transport
                    .ok_or(Error::Invalid("missing replacement transport"))
            })
            .transpose()?;
        let video = authority
            .and_then(|a| a.video.as_deref())
            .map(crate::VideoReservation::encode)
            .transpose()?;
        let source_bytes = source_bytes + video.as_ref().map_or(0, Vec::len);
        // SQLite's BLOB affinity preserves the native type. No video bytes
        // are decoded as a numeric operation key, or vice versa.
        let reservation = match (video, source.and_then(OperationSource::subscription)) {
            (Some(bytes), None) => rusqlite::types::Value::Blob(bytes),
            (None, Some(parent)) => rusqlite::types::Value::Integer(parent.get()),
            (None, None) => rusqlite::types::Value::Null,
            _ => return Err(Error::Invalid("ambiguous media reservation")),
        };
        check::key_bytes(intent.operation_id, "operation_id")?;
        check::assigned(intent.owner.key, self.keys.principal, "owner key")?;
        check_reserve(intent.command, intent.terminal_reserve)?;
        if source.is_none()
            && intent.journal.is_none()
            && crate::movement_ledger::standalone(intent.command)
            && self.live.originals.principals.get(&intent.owner.key) != Some(&intent.owner.tenant)
        {
            return Err(Error::Invalid("owner key"));
        }
        let name =
            crate::originals::Name::new(intent.owner.tenant, intent.owner.key, intent.operation_id);
        self.live
            .originals
            .check_operation(name, intent.command, intent.digest)?;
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
        // Previously stored rows retain their exact owner through retry.
        // A journal original can never be mistaken for a legacy one.
        if source.is_none()
            && intent.journal.is_none()
            && crate::movement_ledger::standalone(intent.command)
            && (!self.live.originals.holds_operation(name)
                || self.live.moves.lookup(name).is_some())
        {
            return self.accept_receipt(intent, name);
        }
        if intent.command == Command::ConnectionReplace
            && self.transition.is_some_and(|j| j.movement)
            && transport == Some(crate::ReplacementTransport::Native)
        {
            if intent.session.is_some() {
                return Err(Error::Invalid(
                    "native replacement must name the installed Session",
                ));
            }
            return self.accept_move(
                intent,
                source.ok_or(Error::Invalid("missing movement scope"))?,
            );
        }
        if authority.is_some_and(|scope| scope.private_consultation.is_some()) {
            return Err(Error::Invalid(
                "private replacement requires the movement journal",
            ));
        }
        if self.live.moves.lookup(name).is_some() {
            return Err(Error::Conflict("operation ID already in use"));
        }
        self.check_store_owner(intent.owner.tenant, intent.owner.key, intent.operation_id)?;
        let mixed = self.keys.shared_operations && self.live.originals.store.is_none();
        let now = now_ms();
        let op = self.keys.op.checked_add(1).ok_or(Error::Storage)?;
        // Ordinary appends let SQLite fill its integer primary key and
        // verify it below. If a purge removed the tail, pin the next key
        // explicitly until that gap has been crossed by a committed insert.
        let explicit = self.keys.operation_tail_removed;
        let values = params![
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
            subjects.map(|s| s.0),
            subjects.map(|s| s.1),
            subjects.map(|s| s.2),
            authority.map(|a| a.retained_identity.as_str()),
            authority.map(|a| a.retained_connection_id.as_str()),
            authority.and_then(|a| a.candidate_connection_id.as_deref()),
            reservation,
            transport,
            op,
        ];
        let (sql, args) = if explicit {
            (append!(",op_k", ",?24", mixed), values)
        } else {
            (append!("", "", mixed), &values[..values.len() - 1])
        };
        let inserted = self
            .sql
            .prepare_cached(sql)
            .map_err(storage)?
            .execute(args)
            .map_err(storage)?;
        if inserted == 1 {
            if self.sql.last_insert_rowid() != op {
                return self.poison(Error::Storage);
            }
            if reconcile {
                if let Err(e) = self.require_selection(intent, source, op) {
                    return self.poison(e);
                }
            }
            self.claim_original(name, crate::originals::Owner::Operation)?;
            self.stage_physical(name);
            self.keys.legacy_high = op;
            self.keys.operation_tail_removed = false;
            self.keys.op = op;
            self.tenant_add(intent.owner.tenant, 1, 0);
            self.bytes += 80 + intent.operation_id.len() + source_bytes;
            self.reserve_terminal(intent, op, 1, source)?;
            return Ok(Accept::New(Accepted {
                issuance: self.issue(),
                device: crate::offer_dispatch::Original::capture(intent, source),
                device_signal: None,
                op,
                revision: 1,
                epoch: self.epoch,
                writer: self.keys.writer,
                operation_id: intent.operation_id.to_vec(),
                committing: false,
                accepted_at: now,
            }));
        }
        // Only an exact owner + operation can replay. A different caller's
        // reservation must not reveal that caller's receipt or issue a signal.
        let existing = read(self.sql, intent.owner.key, intent.operation_id)?.ok_or_else(|| {
            if intent.command == Command::ConnectionOffer && source.is_some() {
                Error::Conflict("public connection name already in use")
            } else if self.keys.shared_operations {
                Error::Conflict("operation ID already in use")
            } else {
                Error::Storage
            }
        })?;
        if existing.owner != intent.owner
            || existing.digest != *intent.digest
            || existing.command != intent.command
            || existing.journal != intent.journal
            || ((reconcile || intent.command == Command::SessionEnd)
                && existing.session != intent.session)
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
        if reconcile {
            self.require_selection(intent, source, existing.op.get())?;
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
        self.reserve_terminal(intent, existing.op.0, revision, source)?;
        Ok(Accept::New(Accepted {
            issuance: self.issue(),
            device: crate::offer_dispatch::Original::capture(intent, source),
            device_signal: None,
            op: existing.op.0,
            revision,
            epoch: self.epoch,
            writer: self.keys.writer,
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
        if code.is_some_and(FailureCode::selection_refusal)
            && !matches!(
                accepted.control().map(|control| control.command),
                Some(Command::StreamSubscribe | Command::StreamUnsubscribe)
            )
        {
            return Err(Error::Invalid(
                "selection refusal requires a signed selection",
            ));
        }
        self.require_issuance(accepted)?;
        if accepted.epoch != self.epoch || accepted.writer != self.keys.writer {
            return Err(Error::Conflict("operation attempt is no longer open"));
        }
        let publication = state == OperationState::Succeeded
            && accepted
                .control()
                .is_some_and(crate::DeviceAcceptance::requires_publication);
        if publication && (accepted.device_signal.is_none() || payload.is_none()) {
            return Err(Error::Conflict("missing control device signal or result"));
        }
        check::payload(payload, check::MAX_OUTCOME, "outcome")?;
        if self.live.moves.receipt(accepted.op()) {
            let from = if accepted.committing {
                OperationState::Committing
            } else {
                OperationState::Accepted
            };
            return self.answer_receipt(
                accepted.op(),
                accepted.revision,
                from,
                state,
                code,
                payload,
                Some(accepted),
            );
        }
        if self.live.moves.record(accepted.op()).is_some() {
            self.live.moves.require_current(accepted)?;
            let from = if accepted.committing {
                OperationState::Committing
            } else {
                OperationState::Accepted
            };
            let row =
                self.finish_move(accepted.op(), accepted.revision, from, state, code, payload)?;
            if publication {
                self.pending_control_publications += 1
            }
            return Ok(row);
        }
        let finished_at = now_ms();
        let result = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?3,code=?4,finished_at=?5,revision=?6 WHERE op_k=?1 AND revision=?2 RETURNING {CORE},{KEY}"))
            .map_err(storage)?
            .query_row(
                params![accepted.op, check::to_i64(accepted.revision, "revision")?, state, code, finished_at, next_revision(accepted.revision)?],
                |row| terminal_record(row,Some(accepted),accepted.op(),accepted.revision,state,code,finished_at),
            )
            .optional();
        let mut finished = match result {
            Ok(Some(record)) => record,
            Ok(None) => return Err(Error::Conflict("operation attempt is no longer open")),
            // A malformed row or a leaked rolled-back handle can fail
            // after the conditional UPDATE. No caller may commit that job.
            Err(error) => return self.poison(storage(error)),
        };
        self.bytes += 24;
        self.store_outcome(accepted.op, payload)?;
        finished.outcome = payload.map(<[u8]>::to_vec);
        if publication {
            self.pending_control_publications += 1;
        }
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
            (OperationState::Accepted, Close::Unknown)
                if self.reads().movement_setup_pending(op) =>
            {
                (OperationState::Unknown, None)
            }
            (OperationState::Accepted, Close::Interrupted) => {
                (OperationState::Failed, Some(FailureCode::Interrupted))
            }
            (OperationState::Accepted, Close::Expired) => {
                (OperationState::Failed, Some(FailureCode::Expired))
            }
            (OperationState::Committing, Close::Unknown) => (OperationState::Unknown, None),
            _ => return Err(Error::Invalid("close-out does not apply to that state")),
        };
        if self.live.moves.receipt(op) {
            return self.answer_receipt(op, from_revision, from, state, code, None, None);
        }
        if self.live.moves.record(op).is_some() {
            return self.finish_move(op, from_revision, from, state, code, None);
        }
        let finished_at = now_ms();
        // from is a closed Rust enum checked above; these are the only
        // two valid predecessor codes. Reuse SQLite's typed state constants.
        let predecessor = from.code();
        let closed = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?3,code=?4,finished_at=?5,revision=?6 WHERE op_k=?1 AND state={predecessor} AND revision=?2 RETURNING {CORE},{KEY},{ADMISSION}"))
            .map_err(storage)?
            .query_row(
                params![op.0, check::to_i64(from_revision, "revision")?, state, code, finished_at, next_revision(from_revision)?],
                |row| terminal_record(row,None,op,from_revision,state,code,finished_at),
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
        // An uncertain external effect cannot retroactively become a
        // pre-dispatch refusal or a retryable never-dispatched operation.
        if code.is_some_and(|c| c.selection_refusal() || c == FailureCode::Interrupted) {
            return Err(Error::Invalid(
                "pre-dispatch failure cannot resolve uncertainty",
            ));
        }
        check::payload(payload, check::MAX_OUTCOME, "outcome")?;
        let finished_at = now_ms();
        if self.live.moves.receipt(op) {
            return self.answer_receipt(
                op,
                from_revision,
                OperationState::Unknown,
                state,
                code,
                payload,
                None,
            );
        }
        if self.live.moves.record(op).is_some() {
            return Err(Error::Forbidden(
                "movement resolution requires attributed evidence",
            ));
        }
        let mut settled = self
            .sql
            .prepare_cached(&format!("UPDATE durable_operations SET state=?3,code=?4,finished_at=?5,revision=?6 WHERE op_k=?1 AND revision=?2 AND state=6 RETURNING {CORE},{KEY},{ADMISSION}"))
            .map_err(storage)?
            .query_row(
                params![op.0, check::to_i64(from_revision, "revision")?, state, code, finished_at, next_revision(from_revision)?],
                |row| terminal_record(row,None,op,from_revision,state,code,finished_at),
            )
            .optional()
            .map_err(storage)?
            .ok_or(Error::Conflict("operation changed since it was read"))?;
        self.bytes += 24;
        if matches!(
            settled.command,
            Command::SessionEnd | Command::StreamReconcile
        ) && state == OperationState::Succeeded
        {
            return self.poison(Error::Conflict(
                "uncertain reconciliation has no control publication",
            ));
        }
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
    if accepted.epoch != tx.epoch || accepted.writer != tx.keys.writer {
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

/// Explicit offline maintenance of legacy results, never an admission
/// path. Removing sensitive outcomes and reserving their names are atomic.
/// Binary IDs use a disjoint representation in the private fact.
pub(crate) fn purge_batch(
    tx: &mut Tx<'_>,
    low: i64,
    high: i64,
    finished_before: i64,
) -> Result<i64> {
    let mut removed = 0;
    if low <= tx.keys.legacy_high {
        removed = retire_legacy(tx, low, high.min(tx.keys.legacy_high), finished_before)?;
    }
    Ok(removed + tx.retire_journal_range(low, high, finished_before)?)
}

fn retire_legacy(tx: &mut Tx<'_>, low: i64, high: i64, finished_before: i64) -> Result<i64> {
    use crate::session_journal::{Fact, Phase, SUBJECT_EXPIRY};
    static DELETE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let delete = DELETE.get_or_init(|| {
        // SQLite buffers the entire RETURNING projection. Keep the nine
        // authorization fields out of that buffer for unbound operations.
        format!(
            "DELETE FROM durable_operations WHERE op_k BETWEEN ?1 AND ?2 AND state BETWEEN 3 AND 5
           AND code IS NOT 1 AND finished_at<=?3
           AND op_k NOT IN ({}) AND NOT EXISTS ({})
           RETURNING tenant_k,owner_k,operation_id,digest,command,op_k,
           op_k IN (SELECT op_k FROM durable_operation_outcomes),
           CASE WHEN actor_participant_id IS NOT NULL AND command={} THEN json_object(
             'conversation',conversation_id,'session',session_id,'source',connection_id,
             'participant',actor_participant_id,'epoch',actor_epoch,'initiator',initiator_identity,
             'retained_owner',retained_identity,'retained',retained_connection_id,
             'candidate',candidate_connection_id) END",
            crate::external_effects::OPEN_OPERATIONS,
            crate::session_journal::PINNED_OPERATIONS,
            Command::ConnectionReplace.code()
        )
    });
    let at = now_ms();
    let mut outcomes = false;
    let mut retired = Vec::new();
    {
        let mut statement = tx.sql.prepare_cached(delete).map_err(storage)?;
        let mut rows = statement
            .query(params![low, high, finished_before])
            .map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            let id: Vec<u8> = row.get(2).map_err(storage)?;
            let mutation_id = crate::session_journal::expiry_key(&id)?;
            let command: Command = row.get(4).map_err(storage)?;
            retired.push(Fact {
                tenant_k: row.get(0).map_err(storage)?,
                actor_k: row.get(1).map_err(storage)?,
                conversation_k: None,
                session_k: None,
                subject_kind: SUBJECT_EXPIRY,
                subject_k: row.get(5).map_err(storage)?,
                revision: None,
                occurred_ms: at,
                phase: Phase::Immediate {
                    mutation_id,
                    digest: row.get(3).map_err(storage)?,
                },
                body: tx.live.originals.retired.body(row, command, &id)?,
                deliveries: vec![],
            });
            outcomes |= row.get::<_, bool>(6).map_err(storage)?;
        }
    }
    let removed = i64::try_from(retired.len()).map_err(|_| Error::Storage)?;
    if tx.sql.changes() != retired.len() as u64 {
        return tx.poison(Error::Storage);
    }
    if removed == 0 {
        return Ok(0);
    }
    if outcomes {
        tx.sql.prepare_cached("DELETE FROM durable_operation_outcomes WHERE op_k BETWEEN ?1 AND ?2 AND op_k NOT IN (SELECT op_k FROM durable_operations WHERE op_k BETWEEN ?1 AND ?2)")
            .map_err(storage)?.execute(params![low,high]).map_err(storage)?;
    }
    tx.append_expiries(&retired)?;
    tx.keys.operation_tail_removed |= high >= tx.keys.op;
    tx.tally.purged_total += removed;
    for fact in retired {
        tx.tenant_purged(fact.tenant_k, 1);
    }
    Ok(removed)
}

impl crate::Durable {
    /// Purge finished operations (Succeeded, Cancelled, Failed other than
    /// Interrupted) finished at or before `finished_before`, walking `op_k`
    /// in ranges of `batch` keys. Only rows of closed journal periods are
    /// purged (see [`crate::Durable::close_period`]), so each closed
    /// period's per-tenant totals stay exact. Each batch is its own short
    /// transaction on the worker, never grouped with intents. Invitation
    /// originals and their resolutions remain while any target references them.
    pub async fn purge_operations(
        &self,
        finished_before: i64,
        batch: usize,
    ) -> Result<PurgeReport> {
        let batch = i64::try_from(batch)
            .ok()
            .filter(|b| *b > 0)
            .ok_or(Error::Invalid("purge batch"))?;
        let width = batch.min(crate::session_journal::MAX_FACTS as i64);
        let mut report = PurgeReport::default();
        let mut low = 1_i64;
        let mut cutoff = None;
        loop {
            // Capture the committed horizon in the first batch. A concurrent
            // period close must not extend this sweep, and a cutoff-only job
            // would add an unreported BEGIN IMMEDIATE and COMMIT.
            let done = self
                .write_solo(move |tx| {
                    let high = cutoff.unwrap_or_else(|| tx.keys.op.min(tx.tally.closed_op_k));
                    let top = low.saturating_add(width - 1).min(high);
                    let removed = if low <= top {
                        purge_batch(tx, low, top, finished_before)?
                    } else {
                        0
                    };
                    Ok((high, top, removed))
                })
                .await?;
            let (high, top, removed) = done.value;
            report.cost = report.cost + done.cost;
            report.removed += removed;
            report.batches += u64::from(low <= top);
            if top == high {
                break;
            }
            cutoff = Some(high);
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
    /// The original-name ledger rules out misses on the ordered owner.
    /// A match only selects the reader. It never authorizes a response.
    pub fn operation(
        &self,
        owner: PrincipalKey,
        operation_id: &[u8],
    ) -> Result<Option<OperationRecord>> {
        check::key_bytes(operation_id, "operation_id")?;
        if self.originals.is_some_and(|names| {
            !names.holds_operation(crate::originals::Name::new(
                owner.tenant,
                owner.key,
                operation_id,
            ))
        }) {
            return Ok(None);
        }
        let name = crate::originals::Name::new(owner.tenant, owner.key, operation_id);
        if let Some(row) = self.moves.ok_or(Error::Storage)?.lookup(name) {
            return Ok(Some(row.clone()));
        }
        Ok(read(self.sql, owner.key, operation_id)?.filter(|record| record.owner == owner))
    }

    pub fn operation_by_key(&self, op: OpKey) -> Result<Option<OperationRecord>> {
        let moves = self.moves.ok_or(Error::Storage)?;
        if moves.retention.expired.contains(&op) {
            return Ok(None);
        }
        if let Some(row) = moves.record(op) {
            return Ok(Some(row.clone()));
        }
        read_by_key(self.sql, op.0)
    }

    /// Rows restart recovery judges: Accepted, Committing and Unknown, every
    /// owner epoch included. Reads only the partial index.
    pub fn unfinished_operations(&self) -> Result<Vec<OperationRecord>> {
        let mut rows=self.sql
            .prepare_cached(&format!("SELECT {CORE},{ADMISSION},op_k,revision,{STATUS},CASE WHEN finished_at IS NULL THEN committing_at END,{KEY} FROM durable_operations o INDEXED BY durable_operations_open WHERE o.state=6 OR o.state<=2 ORDER BY o.op_k"))
            .map_err(storage)?
            .query_map([], keyed_outcome)
            .map_err(storage)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(storage)?;
        rows.extend(self.moves.ok_or(Error::Storage)?.unfinished());
        rows.sort_unstable_by_key(|r| r.op);
        Ok(rows)
    }
}

pub(crate) const MOVE_KEY_COLLISION: &str =
    "EXISTS (SELECT 1 FROM durable_operations o WHERE o.op_k=f.subject_k)";

/// Supply occupied names without retaining rows or outcome payloads.
pub(crate) fn visit_original_names(
    c: &Connection,
    mut visit: impl FnMut(crate::originals::Name) -> Result<()>,
) -> Result<()> {
    let mut physical = c
        .prepare("SELECT tenant_k,owner_k,operation_id FROM durable_operations")
        .map_err(storage)?;
    let mut rows = physical.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let id = row
            .get_ref(2)
            .map_err(storage)?
            .as_blob()
            .map_err(|_| Error::Storage)?;
        visit(crate::originals::Name::new(
            row.get(0).map_err(storage)?,
            row.get(1).map_err(storage)?,
            id,
        ))?;
    }
    Ok(())
}
