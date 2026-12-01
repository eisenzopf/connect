//! Payload retention only. Existing references and artifact metadata remain
//! resolvable; existing expiry checks already refuse use of the bytes.
use crate::authority_writer_boundary::history_retention::sql_error;
use crate::Store;
use connect_protocol::{Error, Result};
use rusqlite::TransactionBehavior;

pub(super) fn upload_deadline(
    store: &Store,
    created_at: i64,
    requested: Option<i64>,
) -> Option<i64> {
    if !store.is_ephemeral() {
        return requested;
    }
    let cap =
        created_at.saturating_add(crate::authority_writer_boundary::history_retention::MINIMUM_AGE);
    Some(requested.map_or(cap, |deadline| deadline.min(cap)))
}

impl Store {
    /// Release expired upload and finalized payload pages on the ephemeral
    /// backend. The transaction never acquires resource write authority, so it
    /// does not invalidate current packet admission snapshots.
    pub fn sweep_expired_artifact_payloads(&self, limit: u32) -> Result<u32> {
        if !self.is_ephemeral() {
            return Ok(0);
        }
        let mut connection = self.try_connection()?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        let (rows, permit) = self
            .authority_writer_boundary
            .capture_artifact_retention(self, &tx, limit)?;
        let mut count = 0;
        {
            let mut clear = tx
                .prepare_cached("UPDATE artifacts SET content=X'' WHERE id=?1")
                .map_err(sql_error)?;
            for id in rows {
                if clear.execute([id]).map_err(sql_error)? != 1 {
                    return Err(Error::storage());
                }
                count += 1;
            }
        }
        permit.artifact_rows_complete()?;
        drop(permit);
        tx.commit().map_err(sql_error)?;
        Ok(count)
    }
}

#[cfg(test)]
mod tests;
