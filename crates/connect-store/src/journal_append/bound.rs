//! Runtime operations and Connection deliveries already carry the exact
//! recipient, epoch, provenance and revision. Bind those facts directly.
//! The same row checks, append guard and RETURNING checks still apply.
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
    const VALUES: &str = "(?,?,?,?,?,?,?,?,?)";
    let mut sql =
        String::with_capacity(destination.len() + ROWS_OVERHEAD + rows * (VALUES.len() + 1));
    sql.push_str(destination);
    sql.push_str(ROWS);
    for i in 0..rows {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(VALUES);
    }
    sql.push_str(SELECTED);
    sql.push_str(SKIP_PRESENT);
    sql.push_str(RETURNING);
    Ok(sql)
}

const ROWS: &str = "
 WITH v(id,recipient,conversation_id,kind,member,epoch,revision,source,data) AS MATERIALIZED (VALUES ";
const SELECTED: &str = concat!(
    "),
 ",
    row_columns!(),
    " AS (SELECT 0,id,recipient,conversation_id,kind,NULL,NULL,NULL,NULL,NULL,member,epoch,CAST(strftime('%s','now') AS INTEGER),revision,source,data FROM v)",
    checked_rows!()
);
const ROWS_OVERHEAD: usize = ROWS.len() + SELECTED.len() + SKIP_PRESENT.len() + RETURNING.len();

pub(super) fn append(c: &Connection, rows: &[JournalRow<'_>]) -> Result<usize> {
    // Normal deliveries use nine scalar parameters per row. Pack oversized
    // batches into a single parameter so the bundled SQLite variable limit
    // cannot force more writes. Keep the same guards, ordering and conflict
    // semantics as the scalar path.
    if rows.len() > 2048 {
        let (destination, _) = APPEND_SQL.split_once('\n').ok_or_else(Error::storage)?;
        let sql = format!(
            "{destination}
             WITH {} AS MATERIALIZED (SELECT key,value->>'id',value->>'recipient',value->>'conversation_id',value->>'kind',
                    NULL, NULL, NULL, NULL, NULL, value->>'recipient_participant_id',
                    value->>'recipient_epoch', CAST(strftime('%s','now') AS INTEGER),
                    value->>'resource_revision', value->>'source_json', value->>'data_json'
             FROM json_each(?1)){} ORDER BY position{SKIP_PRESENT}{RETURNING}",
            row_columns!(),
            checked_rows!()
        );
        let mut insert = c.prepare_cached(&sql).map_err(|_| Error::storage())?;
        let envelope = serde_json::to_string(rows).map_err(|_| Error::storage())?;
        return insert_batch(&mut insert, [envelope], rows.len(), true);
    }
    let batch = rows;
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
    insert_batch(&mut insert, params_from_iter(values), batch.len(), true)
}
