//! Exact history maintenance under the primary SQL Unit. The captured
//! historical row changes leave current authority and media snapshots intact.
use super::*;
mod runtime;
pub use runtime::RuntimeHistoryCursor;
use rusqlite::{params, types::ValueRef, DatabaseName, TransactionState};
use std::{collections::BTreeSet, marker::PhantomData};

mod artifact;

pub(super) const FUNCTION: &str = "connect_store_history_retention_v1";
pub(crate) const MINIMUM_AGE: i64 = 3600;
pub(crate) fn sql_error(error: rusqlite::Error) -> Error {
    use rusqlite::ErrorCode::{DatabaseBusy, DatabaseLocked};
    if matches!(
        error.sqlite_error_code(),
        Some(DatabaseBusy | DatabaseLocked)
    ) {
        Error::new("authority-busy", "Runtime history Store is busy")
    } else {
        Error::storage()
    }
}

pub(crate) const PURGEABLE_TRANSITION: &str = "o.ledger_version=1 AND o.tombstoned=0
     AND o.state IN ('completed','cancelled','failed') AND o.updated_at<=?2
     AND EXISTS(SELECT 1 FROM conversations v
                   WHERE v.id=o.conversation_id AND v.closed=1 AND v.closed_at<=?2)
     AND NOT EXISTS(SELECT 1 FROM unsettled_transition_operations pending
                       WHERE pending.operation_record_id=o.record_id)";
const MAX_ROWS: u32 = 1000;

pub(super) struct Batch {
    nonce: u64,
    rows: Rows,
}

enum Rows {
    Journal(BTreeSet<i64>),
    Operations(BTreeSet<String>),
    Artifacts(artifact::Batch),
}

pub(crate) struct Permit<'a> {
    state: Arc<State>,
    nonce: u64,
    _connection: PhantomData<&'a Connection>,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.state.slot.lock() {
            if slot
                .history
                .as_ref()
                .is_some_and(|batch| batch.nonce == self.nonce)
            {
                slot.history = None;
            }
        } else if let Some(registry) = self.state.registry.upgrade() {
            registry.invalidate_all();
        }
    }
}

impl State {
    pub(super) fn register_history_retention(self: &Arc<Self>, c: &Connection) -> Result<()> {
        let state = self.clone();
        c.create_scalar_function(FUNCTION, 2, FunctionFlags::SQLITE_UTF8, move |context| {
            let kind = context.get::<String>(0)?;
            let id = context.get_raw(1);
            let accepted = state.slot.lock().is_ok_and(|mut slot| {
                slot.active
                    && !slot.failed
                    && slot.history.as_mut().is_some_and(|batch| {
                        match (kind.as_str(), id, &mut batch.rows) {
                            ("journal", ValueRef::Integer(sequence), Rows::Journal(rows)) => {
                                rows.remove(&sequence)
                            }
                            ("operation", ValueRef::Text(record), Rows::Operations(rows)) => {
                                std::str::from_utf8(record).is_ok_and(|value| rows.remove(value))
                            }
                            (kind, ValueRef::Text(id), Rows::Artifacts(rows)) => {
                                rows.consume(kind, id)
                            }
                            _ => false,
                        }
                    })
            });
            Ok(i64::from(accepted))
        })
        .map_err(|_| Error::storage())
    }

    fn require_history_transaction(
        self: &Arc<Self>,
        store: &Store,
        c: &Connection,
        limit: u32,
    ) -> Result<()> {
        if !Arc::ptr_eq(self, &store.authority_writer_boundary)
            || !store.require_runtime_owner()?.current()
            || limit == 0
            || limit > MAX_ROWS
            || c.transaction_state(Some(DatabaseName::Main))
                .map_err(sql_error)?
                != TransactionState::Write
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn capture_journal_retention<'a>(
        self: &Arc<Self>,
        store: &Store,
        c: &'a Connection,
        cutoff: i64,
        limit: u32,
    ) -> Result<(Vec<i64>, Permit<'a>)> {
        self.require_history_transaction(store, c, limit)?;
        if cutoff > crate::now() - MINIMUM_AGE {
            return Err(Error::forbidden());
        }
        // Task origins and replies have live foreign-key dependents. Skip
        // protected events before LIMIT so one old task cannot stall the sweep.
        let protected = crate::tasks::journal::origin_count(c)?;
        let mut statement = c
            .prepare_cached(
                "SELECT j.sequence,j.id FROM journal j
                   WHERE j.observed_at<=?1
                     AND NOT EXISTS(SELECT 1 FROM tasks t WHERE t.initiating_event_id=j.id)
                     AND NOT EXISTS(SELECT 1 FROM task_replies r WHERE r.event_id=j.id)
                   ORDER BY j.observed_at,j.sequence LIMIT ?2",
            )
            .map_err(sql_error)?;
        let candidates = statement
            .query_map(
                params![cutoff, u64::from(limit).saturating_add(protected)],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
            )
            .map_err(sql_error)?;
        let mut rows = Vec::new();
        for candidate in candidates {
            let (seq, id) = candidate.map_err(sql_error)?;
            if !crate::tasks::journal::protects(c, &id)? {
                rows.push(seq);
            }
            if rows.len() == limit as usize {
                break;
            }
        }
        let permit =
            self.install_history_batch(c, Rows::Journal(rows.iter().copied().collect()))?;
        Ok((rows, permit))
    }

    fn install_history_batch<'a>(
        self: &Arc<Self>,
        c: &'a Connection,
        rows: Rows,
    ) -> Result<Permit<'a>> {
        let mut slot = self.slot.lock().map_err(|_| Error::storage())?;
        if !slot.active
            || slot.failed
            || slot.connection != c as *const Connection as usize
            || slot.birth.is_some()
            || slot.phase_ledger.is_some()
            || slot.history.is_some()
        {
            return Err(Error::forbidden());
        }
        let nonce = slot
            .next_birth_nonce
            .checked_add(1)
            .ok_or_else(Error::storage)?;
        slot.next_birth_nonce = nonce;
        slot.history = Some(Batch { nonce, rows });
        Ok(Permit {
            state: self.clone(),
            nonce,
            _connection: PhantomData,
        })
    }
}
