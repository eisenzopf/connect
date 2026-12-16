//! An admitted Session-owned handoff cannot outlive its physical consultation's
//! runtime. A new exclusive owner settles the original before accepting traffic.
use super::*;

impl Store {
    pub(crate) fn recover_unreserved_session_handoffs(&self) -> Result<()> {
        let _owner = self.require_runtime_owner()?;
        let mut cursor = String::new();
        loop {
            let candidates = {
                let db = self.connection()?;
                // Seek among unreserved handoffs. Check each admission and its
                // exact consultation by key; the latter's boot epoch is immutable.
                let mut stmt = db
                    .prepare_cached(crate::runtime_sql_indexes::LOST_SESSION_HANDOFFS)
                    .map_err(|_| Error::storage())?;
                let rows = stmt
                    .query_map(
                        params![owned::OWNER_ADMISSION, &cursor, self.runtime_epoch()],
                        |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, String>(1)?,
                                r.get::<_, String>(2)?,
                            ))
                        },
                    )
                    .map_err(|_| Error::storage())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|_| Error::storage())?
            };
            let Some(last) = candidates.last() else {
                return Ok(());
            };
            cursor.clone_from(&last.0);
            let mut scopes = Vec::new();
            for (_, owner, conversation) in &candidates {
                scopes.extend(admission::scopes(owner, Some(conversation))?);
            }
            // At most 32 originals and 64 distinct writer scopes in this turn.
            let guard = self.acquire_authority(
                &crate::AuthorityScope::merged(&scopes)?,
                &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT).on_unlock(),
            )?;
            let mut db = self.connection_with_authority(&guard)?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| Error::storage())?;
            for (record, _, _) in &candidates {
                let row = rows::by_record(&tx, record)?;
                // Identity, intent and consultation epoch are immutable; recheck
                // mutable custody after acquiring the writer, so reserved or
                // started effects take their regular recovery path.
                if !row.unsupported_handoff_model && admission::untouched_handoff(&row) {
                    admission::require_row(self, &guard, &row)?;
                    tx.execute(
                        "UPDATE operations SET problem_json=?2 WHERE record_id=?1",
                        params![record,serde_json::json!({"source":"native-handoff","code":"runtime-interrupted"}).to_string()],
                    ).map_err(|_|Error::storage())?;
                    rows::change(&tx, &row, OperationState::Failed, None, self)?;
                }
            }
            tx.commit().map_err(|_| Error::storage())?;
        }
    }
}
