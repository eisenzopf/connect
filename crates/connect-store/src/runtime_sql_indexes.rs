//! Additive access paths for native route enrollment and recipient-visible operation history.
use crate::{Error, InstallationOwnership, Result};
use rusqlite::{Connection, Transaction, TransactionBehavior};
use std::sync::Arc;

pub(crate) const INSTALLED_CONNECTIONS: &str =
    include_str!("runtime_sql_indexes/installed_connections.sql");
pub(crate) const CAUSAL_PAGE: &str = include_str!("runtime_sql_indexes/causal_page.sql");
pub(crate) const LOST_SESSION_HANDOFFS: &str =
    include_str!("runtime_sql_indexes/lost_session_handoffs.sql");
const INDEXES: &str = include_str!("runtime_sql_indexes/indexes.sql");

pub(crate) fn install(connection: &Connection) -> Result<()> {
    connection
        .execute_batch(INDEXES)
        .map_err(|_| Error::storage())
}

/// Indexes change neither the stored records nor the writer-guard schema. An
/// existing installation adds them once, under its normal exclusive DDL owner.
pub(crate) fn ensure(
    connection: &Connection,
    acquire_owner: impl FnOnce() -> Result<Arc<InstallationOwnership>>,
) -> Result<()> {
    let present: bool = connection
        .query_row(
            "SELECT count(*)=16 FROM sqlite_schema WHERE type='index' AND name IN
         ('connections_session_runtime_state','journal_causal_record','journal_causal_decision',
          'journal_session_observations','journal_causal_operation','observations_causal_record','operation_effects_original_id','unreserved_session_handoffs','pending_transition_recovery','pending_record_finalization',
          'idle_conversation_start','idle_open_voice','idle_open_sip',
          'pending_retention_order','idle_open_sessions','idle_open_operations')",
            [],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    if present {
        return Ok(());
    }
    let owner = acquire_owner()?;
    if !owner.current() {
        return Err(Error::forbidden());
    }
    let _schema = crate::authority_facts::Change::schema(owner);
    let tx = Transaction::new_unchecked(connection, TransactionBehavior::Immediate)
        .map_err(|_| Error::storage())?;
    install(&tx)?;
    tx.commit().map_err(|_| Error::storage())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod schedule_tests;
