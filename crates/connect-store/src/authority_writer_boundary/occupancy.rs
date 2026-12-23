//! Charge each Store write for the change in its outstanding obligations.
//! The writer that changes a row states the change, in the same transaction.
//! Nothing watches the tables. The two savepoint users save the same mark as
//! operation notices.
use super::*;
use crate::session_control::ending::budget::occupancy::Delta;
use crate::transitions::native_command::imported;
use connect_protocol::transitions::OperationState;
use rusqlite::Params;

#[derive(Default)]
pub(super) struct Changes {
    pub(super) pending: Delta,
    proposed: bool,
    pub(super) physical: Vec<imported::Change>,
    physical_proposed: bool,
}

impl Slot {
    fn debit(&mut self, delta: Delta) -> Result<()> {
        let Some(owner) = self.owner.as_ref() else {
            return Ok(());
        };
        if !self.active || self.failed || !owner.current() {
            return Err(Error::forbidden());
        }
        let pending = self.occupancy.pending.add(delta)?;
        owner.facts().session_budget().adjust(delta)?;
        self.occupancy.pending = pending;
        self.occupancy.proposed = false;
        Ok(())
    }

    pub(super) fn restore_debit(&mut self, mark: Delta) -> Result<()> {
        let delta = mark.add(-self.occupancy.pending)?;
        if delta != Delta::default() {
            self.debit(delta)?;
        }
        Ok(())
    }

    fn physical_change(&mut self, change: imported::Change) -> Result<()> {
        let owner = self.owner.as_ref().ok_or_else(Error::forbidden)?;
        if !self.active || self.failed || !owner.current() {
            return Err(Error::forbidden());
        }
        change.apply(owner, false)?;
        self.occupancy.physical.push(change);
        self.occupancy.physical_proposed = false;
        Ok(())
    }

    pub(super) fn restore_physical(&mut self, mark: usize) -> Result<()> {
        if mark > self.occupancy.physical.len() {
            return Err(Error::storage());
        }
        for change in self.occupancy.physical.drain(mark..).rev() {
            change.apply(self.owner.as_ref().ok_or_else(Error::storage)?, true)?;
        }
        Ok(())
    }

    pub(super) fn propose_debit(&mut self) {
        self.occupancy.physical_proposed = !self.occupancy.physical.is_empty();
        self.occupancy.physical.clear();
        self.occupancy.proposed = self.occupancy.pending != Delta::default();
        self.occupancy.pending = Delta::default();
    }

    pub(super) fn invalidate_disputed_physical(&self) {
        if self.occupancy.physical_proposed || !self.occupancy.physical.is_empty() {
            if let Some(owner) = &self.owner {
                imported::invalidate(owner);
            }
        }
    }

    pub(super) fn rollback_debit(&mut self) {
        if self.occupancy.physical_proposed || self.restore_physical(0).is_err() {
            if let Some(owner) = &self.owner {
                imported::invalidate(owner);
            }
        }
        let change = std::mem::take(&mut self.occupancy);
        let Some(owner) = &self.owner else { return };
        let book = owner.facts().session_budget();
        // A rollback immediately after commit_hook can be a veto or a new
        // empty transaction. Never spend the disputed credit until rebuild.
        if change.proposed || book.adjust(-change.pending).is_err() {
            book.invalidate_occupancy();
        }
    }
}

/// The part of an operation row that decides what it still promises.
#[derive(Clone, Copy)]
struct Obligation {
    state: OperationState,
    ledger: bool,
    cancelled: bool,
    /// Terminal deliveries reserved by a native offer or replacement.
    reserve: u64,
    stream: bool,
}

impl Obligation {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let state: String = row.get(0)?;
        Ok(Self {
            state: serde_json::from_value(state.into())
                .map_err(|_| rusqlite::Error::InvalidQuery)?,
            ledger: row.get(1)?,
            cancelled: row.get(2)?,
            reserve: row.get(3)?,
            stream: row.get(4)?,
        })
    }

    // Mirror the *obligations* of a live native command, including the separate
    // cancellation receipt. Already addressed events cannot fund later cleanup.
    fn held(self) -> Delta {
        if self.state.terminal() {
            return Delta::default();
        }
        let base = i128::from(self.ledger);
        let open = i128::from(!self.cancelled);
        let mut result = Delta {
            events: base,
            receipts: base,
            bytes: 0,
        };
        if self.reserve != 0 {
            let reserve = i128::from(self.reserve);
            result.events += if self.state == OperationState::Unknown {
                reserve
            } else {
                2 * reserve + 1
            };
            result.events += open;
            result.receipts += open;
        }
        if self.stream {
            result.events += match self.state {
                OperationState::Accepted => 3,
                OperationState::Preparing => 2,
                _ => 1,
            };
            result.events += 2 * open;
            result.receipts += open;
        }
        result
    }
}

/// Charge the primary writer that borrowed this connection. Only the ordered
/// journal writer keeps its account elsewhere. Any other connection that
/// charges would go uncounted, so a debug build stops there.
fn charge(c: &Connection, delta: Delta) -> Result<()> {
    if delta == Delta::default() {
        return Ok(());
    }
    let Some(writer) = crate::authority_facts::active_writer(c) else {
        debug_assert!(
            crate::runtime_journal::ordered(),
            "{delta:?} is charged on a connection that names no writer"
        );
        return Ok(());
    };
    let mut slot = writer.slot.lock().map_err(|_| Error::storage())?;
    slot.debit(delta)
}

/// `written` ordinary journal rows, or a negative number of deleted ones.
pub(crate) fn journal(c: &Connection, written: i64) -> Result<()> {
    promised(c, written)
}

/// Events promised to a native data writer or a live native connection.
pub(crate) fn promised(c: &Connection, events: i64) -> Result<()> {
    charge(
        c,
        Delta {
            events: events.into(),
            ..Delta::default()
        },
    )
}

/// Run the one INSERT of an operation, from `operations::namespace`. The
/// operation owns one receipt for good, and the promises of its opening state.
/// No native source can precede it, so the statement returns none. `None`
/// means that no row was inserted.
pub(crate) fn insert_operation(
    c: &Connection,
    sql: &str,
    values: impl Params,
) -> rusqlite::Result<Option<Result<()>>> {
    use rusqlite::OptionalExtension;
    let opened = c
        .prepare_cached(sql)?
        .query_row(values, Obligation::read)
        .optional()?;
    Ok(opened.map(|row| {
        let mut delta = row.held();
        delta.receipts += 1;
        charge(c, delta)
    }))
}

/// A native source moves its operation's promises to the live ledger. Call it
/// right after the source row is inserted, while its operation is `accepted`.
pub(crate) fn offer_opened(c: &Connection, reserve: u64) -> Result<()> {
    source_opened(c, reserve, false)
}
pub(crate) fn stream_opened(c: &Connection) -> Result<()> {
    source_opened(c, 0, true)
}
fn source_opened(c: &Connection, reserve: u64, stream: bool) -> Result<()> {
    charge(
        c,
        Obligation {
            state: OperationState::Accepted,
            ledger: false,
            cancelled: false,
            reserve,
            stream,
        }
        .held(),
    )
}

/// The terminal deliveries reserved by the operation that `column` names.
fn reserved_by(column: &str) -> String {
    format!(
        "COALESCE((SELECT terminal_reserve FROM native_offer_operations WHERE operation_record_id={column}),
         (SELECT json_array_length(resources_json)+1 FROM native_replacement_lifetimes WHERE operation_record_id={column}),0)"
    )
}

/// What an operation row held before its UPDATE, in the columns that the
/// UPDATE sets. `None` says that the statement leaves that column alone.
#[derive(Clone, Copy)]
pub(crate) struct Prior {
    state: Option<OperationState>,
    cancelled: Option<bool>,
}
impl Prior {
    pub(crate) fn state(state: OperationState) -> Self {
        Self {
            state: Some(state),
            cancelled: None,
        }
    }
    pub(crate) fn cancelled(cancelled: bool) -> Self {
        Self {
            state: None,
            cancelled: Some(cancelled),
        }
    }
    pub(crate) fn both(state: OperationState, cancelled: bool) -> Self {
        Self {
            state: Some(state),
            cancelled: Some(cancelled),
        }
    }
}

/// Run one UPDATE of one operation's state or cancellation, and charge the
/// difference. The writer has already read the row, so it states what the row
/// held. The UPDATE itself returns what the row holds now. Returns the number
/// of rows changed.
pub(crate) fn update_operation(
    c: &Connection,
    prior: Prior,
    sql: &str,
    values: impl Params,
) -> Result<usize> {
    let reserve = reserved_by("operations.record_id");
    let sql = format!(
        "{sql} RETURNING state,ledger_version=1,cancel_requested,{reserve},
         EXISTS(SELECT 1 FROM native_stream_operations WHERE operation_record_id=operations.record_id)"
    );
    let mut update = c.prepare_cached(&sql).map_err(|_| Error::storage())?;
    let changed = update
        .query_map(values, Obligation::read)
        .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
        .map_err(|_error| {
            #[cfg(test)]
            eprintln!("operation update refused: {_error}");
            Error::storage()
        })?;
    drop(update);
    for now in &changed {
        let before = Obligation {
            state: prior.state.unwrap_or(now.state),
            cancelled: prior.cancelled.unwrap_or(now.cancelled),
            ..*now
        };
        charge(c, now.held().add(-before.held())?)?;
    }
    Ok(changed.len())
}

/// Open the lifetime of one native connection. While it lives it promises
/// the terminal deliveries that its operation reserved.
pub(crate) fn open_lifetime(
    c: &Connection,
    operation: &str,
    connection: &str,
    runtime: &str,
    generation: u64,
    retired: bool,
) -> Result<()> {
    let sql = format!(
        "INSERT INTO native_connection_lifetimes(operation_record_id,connection_id,runtime_epoch,generation,retired)
         VALUES(?1,?2,?3,?4,?5) RETURNING {}",
        reserved_by("native_connection_lifetimes.operation_record_id")
    );
    let events: i64 = c
        .prepare_cached(&sql)
        .and_then(|mut insert| {
            insert.query_row(
                rusqlite::params![operation, connection, runtime, generation, retired],
                |row| row.get(0),
            )
        })
        .map_err(|_| Error::storage())?;
    promised(c, if retired { 0 } else { events })
}

/// Retire native connection lifetimes. `matching` selects them; an already
/// retired one is left alone and releases nothing twice.
pub(crate) fn retire_lifetimes(
    c: &Connection,
    matching: &str,
    values: impl Params,
) -> Result<usize> {
    let reserve = reserved_by("native_connection_lifetimes.operation_record_id");
    let sql = format!(
        "UPDATE native_connection_lifetimes SET retired=1 WHERE retired=0 AND {matching} RETURNING {reserve}"
    );
    let mut update = c.prepare_cached(&sql).map_err(|_| Error::storage())?;
    let released = update
        .query_map(values, |row| row.get::<_, i64>(0))
        .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
        .map_err(|_| Error::storage())?;
    drop(update);
    for events in &released {
        promised(c, -events)?;
    }
    Ok(released.len())
}

impl State {
    pub(crate) fn task_obligation(&self, change: i128) -> Result<()> {
        self.slot
            .lock()
            .map_err(|_| Error::storage())?
            .debit(Delta {
                events: change,
                receipts: change,
                bytes: 0,
            })
    }

    /// Charge one body to the ordinary table, in the transaction that inserts
    /// it. No command writes that table now; tests use this to store history.
    /// Outside a writer the body would go uncounted, so it is refused.
    #[cfg(test)]
    pub(crate) fn message_body(&self, body: &str) -> Result<()> {
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if slot.owner.is_none() {
            return Err(Error::storage());
        }
        slot.debit(Delta {
            bytes: i128::try_from(body.len()).map_err(|_| Error::storage())?,
            ..Delta::default()
        })
    }

    pub(super) fn register_occupancy(self: &Arc<Self>, c: &Connection) -> Result<()> {
        let state = self.clone();
        c.create_scalar_function(
            "connect_prior_slot_v1",
            4,
            FunctionFlags::SQLITE_UTF8,
            move |args| {
                let change = imported::Change {
                    id: args.get(0)?,
                    session: args.get(1)?,
                    before: args.get(2)?,
                    after: args.get(3)?,
                };
                if !state
                    .slot
                    .lock()
                    .is_ok_and(|mut slot| slot.physical_change(change).is_ok())
                {
                    return Err(rusqlite::Error::UserFunctionError(Box::new(
                        std::io::Error::other("physical slot owner unavailable"),
                    )));
                }
                Ok(1_i64)
            },
        )
        .map_err(|_| Error::storage())?;
        Ok(())
    }
}

/// Enabled only on the primary Store connection with imported lifetimes.
/// The namespace seal forbids new rows. No reads, writes or notifications
/// are added to ordinary signed journal appends.
pub(crate) fn observe_imported(c: &Connection) -> Result<()> {
    c.execute_batch(
        "CREATE TEMP TRIGGER IF NOT EXISTS connect_prior_slot_state_v1
         AFTER UPDATE OF state ON main.connections WHEN OLD.state IS NOT NEW.state BEGIN
           SELECT connect_prior_slot_v1(OLD.id,OLD.session_id,OLD.state,NEW.state);
         END;
         CREATE TEMP TRIGGER IF NOT EXISTS connect_prior_slot_delete_v1
         AFTER DELETE ON main.connections BEGIN
           SELECT connect_prior_slot_v1(OLD.id,OLD.session_id,OLD.state,NULL);
         END;",
    )
    .map_err(|_| Error::storage())
}
