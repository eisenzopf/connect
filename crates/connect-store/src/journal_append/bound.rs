//! Runtime operations and Connection deliveries already carry the exact
//! recipient, epoch, provenance and revision. Bind those facts directly.
//! The same append guard, BEFORE trigger and RETURNING checks still apply.
use super::*;
use rusqlite::{params_from_iter, ToSql};

pub(super) fn complete(row: &JournalRow<'_>) -> bool {
    row.recipient_participant_id.is_some()
        && row.recipient_epoch.is_some()
        && row.source_json.is_some()
        && row.resource_revision.is_some()
        && row.data_json.is_some()
        && row.message_id.is_none()
        && row.session_json.is_none()
        && row.artifact_json.is_none()
        && row.call_json.is_none()
        && row.operation_record_id.is_none()
        && row.observed_at.is_none()
}

pub(super) fn statement(rows: usize) -> Result<String> {
    // Use the identical destination column list and observation time as
    // APPEND_SQL. No user-provided text participates in assembling the SQL.
    let (destination, _) = APPEND_SQL.split_once('\n').ok_or_else(Error::storage)?;
    const VALUES: &str =
        "(?,?,?,?,NULL,NULL,NULL,NULL,NULL,?,?,CAST(strftime('%s','now') AS INTEGER),?,?,?)";
    let mut sql =
        String::with_capacity(destination.len() + ROWS_OVERHEAD + rows * (VALUES.len() + 1));
    sql.push_str(destination);
    sql.push_str("\n VALUES ");
    for i in 0..rows {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(VALUES);
    }
    sql.push_str(SKIP_PRESENT);
    sql.push_str(RETURNING);
    Ok(sql)
}

const ROWS_OVERHEAD: usize = 10 + SKIP_PRESENT.len() + RETURNING.len();

pub(super) fn append(c: &Connection, rows: &[JournalRow<'_>]) -> Result<usize> {
    let mut written = 0;
    for batch in rows.chunks(JOURNAL_WRITE_BATCH) {
        let sql = statement(batch.len())?;
        let mut insert = c.prepare_cached(&sql).map_err(|_| Error::storage())?;
        let values = batch.iter().flat_map(|row| -> [&dyn ToSql; 9] {
            [
                &row.id,
                &row.recipient,
                &row.conversation_id,
                &row.kind,
                &row.recipient_participant_id,
                &row.recipient_epoch,
                &row.resource_revision,
                &row.source_json,
                &row.data_json,
            ]
        });
        written += insert_batch(&mut insert, params_from_iter(values), batch.len(), true)?;
    }
    Ok(written)
}
