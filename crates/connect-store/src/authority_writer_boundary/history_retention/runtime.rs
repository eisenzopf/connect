use super::*;
use rusqlite::TransactionBehavior;

const PAGE_SIZE: u32 = 128;
/// The first row on each age index that this pass was too early for.
const YOUNGER: &str = "SELECT min(at) FROM (
    SELECT * FROM (SELECT observed_at AS at FROM journal
        WHERE observed_at>?1 ORDER BY observed_at,sequence LIMIT 1)
    UNION ALL
    SELECT * FROM (SELECT updated_at AS at FROM operations
        WHERE ledger_version=1 AND tombstoned=0
          AND state IN ('completed','cancelled','failed') AND updated_at>?1
        ORDER BY updated_at,record_id LIMIT 1))";

/// Resumes each retention scan after the last examined row, including rows
/// retained for a live dependency. The canonical worker owns a single cursor.
#[derive(Default)]
pub struct RuntimeHistoryCursor {
    journal: Option<(i64, i64)>,
    operation: Option<(i64, String)>,
}

impl RuntimeHistoryCursor {
    /// No row may leave earlier than this many seconds after its commit.
    pub const MINIMUM_AGE: i64 = MINIMUM_AGE;
}

impl Store {
    /// Returns the second of the next sweep: now after a full page, else when
    /// the oldest younger row reaches the minimum age. `None` means no younger
    /// row exists; one committed later cannot be due before that age.
    pub fn sweep_runtime_history(&self, cursor: &mut RuntimeHistoryCursor) -> Result<Option<i64>> {
        if !self.is_ephemeral() {
            return Err(Error::forbidden());
        }
        self.sweep_runtime_history_at(cursor, crate::now() - MINIMUM_AGE, PAGE_SIZE)
    }

    pub(crate) fn sweep_runtime_history_at(
        &self,
        cursor: &mut RuntimeHistoryCursor,
        cutoff: i64,
        limit: u32,
    ) -> Result<Option<i64>> {
        let mut connection = self.try_connection()?;
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        let boundary = &self.authority_writer_boundary;
        boundary.require_history_transaction(self, &tx, limit)?;
        if cutoff > crate::now() - MINIMUM_AGE {
            return Err(Error::forbidden());
        }

        let (journal_time, sequence) = cursor.journal.unwrap_or((i64::MIN, 0));
        // Apply LIMIT to the age-index scan before checking references. One
        // window remains bounded even when every aged event is protected.
        let journal = tx
            .prepare_cached(
                "WITH candidate AS MATERIALIZED (
                   SELECT id, observed_at, sequence FROM journal
                    WHERE (observed_at,sequence)>(?1,?2) AND observed_at<=?3
                    ORDER BY observed_at,sequence LIMIT ?4
                 )
                 SELECT j.observed_at,j.sequence,
                    NOT EXISTS(SELECT 1 FROM tasks t WHERE t.initiating_event_id=j.id)
                    AND NOT EXISTS(SELECT 1 FROM task_replies r WHERE r.event_id=j.id),j.id
                 FROM candidate j ORDER BY j.observed_at,j.sequence",
            )
            .map_err(sql_error)?
            .query_map(params![journal_time, sequence, cutoff, limit], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, bool>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
            .map_err(sql_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error)?;
        let mut journal_rows = BTreeSet::new();
        for (_, sequence, eligible, id) in &journal {
            if *eligible && !crate::tasks::journal::protects(&tx, id)? {
                journal_rows.insert(*sequence);
            }
        }
        if !journal_rows.is_empty() {
            let permit =
                boundary.install_history_batch(&tx, Rows::Journal(journal_rows.clone()))?;
            let mut delete = tx
                .prepare_cached("DELETE FROM journal WHERE sequence=?1")
                .map_err(sql_error)?;
            for sequence in &journal_rows {
                if delete.execute([sequence]).map_err(sql_error)? != 1 {
                    return Err(Error::storage());
                }
            }
            let highest = journal_rows.last().copied().unwrap_or_default();
            crate::events::order::pruned(&tx, journal_rows.len(), highest)?;
            drop(permit);
        }

        let (operation_time, record) = cursor
            .operation
            .as_ref()
            .map_or((i64::MIN, ""), |(time, record)| (*time, record.as_str()));
        let sql = format!(
            "WITH candidate AS MATERIALIZED (
               SELECT record_id,conversation_id,ledger_version,tombstoned,state,updated_at
                 FROM operations
                WHERE ledger_version=1 AND tombstoned=0
                  AND state IN ('completed','cancelled','failed')
                  AND (updated_at,record_id)>(?1,?3) AND updated_at<=?2
                ORDER BY updated_at,record_id LIMIT ?4
             )
             SELECT o.updated_at,o.record_id,({PURGEABLE_TRANSITION})
               FROM candidate o ORDER BY o.updated_at,o.record_id"
        );
        let operations = tx
            .prepare_cached(&sql)
            .map_err(sql_error)?
            .query_map(params![operation_time, cutoff, record, limit], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            })
            .map_err(sql_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error)?;
        let operation_rows: BTreeSet<_> = operations
            .iter()
            .filter_map(|(_, record, eligible)| eligible.then_some(record.clone()))
            .collect();
        if !operation_rows.is_empty() {
            let permit =
                boundary.install_history_batch(&tx, Rows::Operations(operation_rows.clone()))?;
            let mut update = tx
                .prepare_cached(
                    "UPDATE operations SET intent_json=NULL,result_json=NULL,problem_json=NULL,tombstoned=1
                     WHERE record_id=?1",
                )
                .map_err(sql_error)?;
            for record in operation_rows {
                if update.execute([record]).map_err(sql_error)? != 1 {
                    return Err(Error::storage());
                }
            }
            drop(permit);
        }

        let full = journal.len() == limit as usize || operations.len() == limit as usize;
        let next = if full {
            Some(crate::now())
        } else {
            tx.prepare_cached(YOUNGER)
                .map_err(sql_error)?
                .query_row([cutoff], |r| r.get::<_, Option<i64>>(0))
                .map_err(sql_error)?
                .map(|at| at.saturating_add(MINIMUM_AGE))
        };
        tx.commit().map_err(sql_error)?;
        cursor.journal = journal
            .last()
            .filter(|_| journal.len() == limit as usize)
            .map(|(time, sequence, _, _)| (*time, *sequence));
        cursor.operation = operations
            .last()
            .filter(|_| operations.len() == limit as usize)
            .map(|(time, record, _)| (*time, record.clone()));
        Ok(next)
    }
}
