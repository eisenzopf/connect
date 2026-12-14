//! The one production writer of `journal` rows.
//!
//! An append derives, inside its single INSERT, what the former AFTER INSERT
//! triggers `freeze_journal_epoch`, `journal_observed_time` and
//! `journal_fact_metadata` wrote back with `UPDATE journal`: the recipient's
//! active membership and epoch, the observation time, the original resource
//! revision, the provenance and the operation correlation. Each of those
//! UPDATEs re-ran every journal UPDATE trigger. Migrations 139, 143 and 148 replaced
//! them with one BEFORE INSERT check that refuses a row missing or misstating
//! these values and any INSERT not run by this module. The append also reports
//! the operation names of its rows (the role of the operation-name trigger on
//! other tables), and AUTOINCREMENT orders it: one append is one statement.
use crate::events::JOURNAL_WRITE_BATCH;
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use serde::Serialize;
mod bound;

/// What the writer knows. Omitted values are derived exactly as the former
/// triggers derived them; a supplied membership, time or revision is kept
/// where they kept it.
#[derive(Default, Serialize)]
pub(crate) struct JournalRow<'a> {
    pub id: String,
    pub recipient: &'a str,
    pub conversation_id: &'a str,
    pub kind: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_json: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_json: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_json: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_json: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_json: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_record_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient_participant_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient_epoch: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<i64>,
}

impl<'a> JournalRow<'a> {
    pub(crate) fn new(
        id: impl Into<String>,
        recipient: &'a str,
        conversation_id: &'a str,
        kind: &'a str,
    ) -> Self {
        Self {
            id: id.into(),
            recipient,
            conversation_id,
            kind,
            ..Self::default()
        }
    }
}

/// `n` is the writer's row, `d` adds the derived values. The final SELECT
/// keeps a supplied provenance only when the derived revision and body equal
/// the supplied ones: the former triggers refused such a row as an attempt to
/// change immutable fact metadata, and a NULL revision is refused here too.
pub(crate) const APPEND_SQL: &str = "INSERT INTO journal(id,recipient,conversation_id,kind,message_id,session_json,artifact_json,call_json,operation_record_id,recipient_participant_id,recipient_epoch,observed_at,resource_revision,source_json,data_json)
 WITH n AS MATERIALIZED (SELECT key AS position,value->>'id' AS id,value->>'recipient' AS recipient,value->>'conversation_id' AS conversation_id,value->>'kind' AS kind,
  value->>'message_id' AS message_id,value->>'session_json' AS session_json,value->>'artifact_json' AS artifact_json,value->>'call_json' AS call_json,
  value->>'data_json' AS data_json,value->>'source_json' AS source_json,value->>'operation_record_id' AS operation_record_id,
  value->>'resource_revision' AS resource_revision,value->>'recipient_participant_id' AS recipient_participant_id,
  value->>'recipient_epoch' AS recipient_epoch,COALESCE(value->>'observed_at',0) AS observed_at FROM json_each(?1)),
 d AS MATERIALIZED (SELECT n.*,
  (SELECT p.participant_id FROM participants p WHERE p.conversation_id=n.conversation_id AND p.identity_id=n.recipient AND p.active=1) AS member,
  (SELECT p.membership_epoch FROM participants p WHERE p.conversation_id=n.conversation_id AND p.identity_id=n.recipient AND p.active=1) AS member_epoch,
  CASE
  WHEN json_extract(n.data_json,'$.receipt') IS NOT NULL THEN (SELECT COUNT(*) FROM message_receipts r WHERE r.message_id=json_extract(n.data_json,'$.receipt.message_id') AND r.participant_id=json_extract(n.data_json,'$.receipt.participant_id') AND r.membership_epoch=json_extract(n.data_json,'$.receipt.membership_epoch') AND r.channel=json_extract(n.data_json,'$.receipt.channel') AND r.delivery_id=json_extract(n.data_json,'$.receipt.delivery_id'))
  WHEN n.session_json IS NOT NULL THEN (SELECT state_revision FROM sessions WHERE id=json_extract(n.session_json,'$.id'))
  WHEN n.artifact_json IS NOT NULL THEN (SELECT state_revision FROM artifacts WHERE id=json_extract(n.artifact_json,'$.id'))
  WHEN n.call_json IS NOT NULL THEN (SELECT state_revision FROM voice_calls WHERE id=json_extract(n.call_json,'$.id'))
  WHEN n.message_id IS NOT NULL THEN 1
  WHEN n.kind IN ('connection_ready','connection_retired') AND n.operation_record_id IS NULL
   AND json_extract(n.source_json,'$.kind')='connect-native-runtime'
   AND json_extract(n.data_json,'$.source_kind')='session'
   THEN json_extract(n.data_json,'$.connection.revision')
  WHEN json_extract(n.data_json,'$.source_kind')='session' AND n.operation_record_id IS NULL THEN (SELECT state_revision FROM sessions WHERE id=json_extract(n.data_json,'$.source_id'))
  WHEN json_extract(n.data_json,'$.source_kind')='sip_leg' THEN (SELECT state_revision FROM sip_legs WHERE id=json_extract(n.data_json,'$.source_id'))
  WHEN json_extract(n.data_json,'$.source_kind')='context_delivery' THEN (SELECT state_revision FROM context_deliveries WHERE id=json_extract(n.data_json,'$.source_id'))
  ELSE COALESCE(n.resource_revision,(SELECT revision FROM conversations WHERE id=n.conversation_id)) END AS derived_revision,
  json_object('kind',CASE
  WHEN json_extract(n.data_json,'$.receipt') IS NOT NULL THEN json_extract(n.data_json,'$.receipt.provenance')
  WHEN n.kind LIKE 'operation_%' THEN 'operation-ledger'
  WHEN n.kind LIKE '%history_shared' OR n.kind='history_shared' THEN 'history-share'
  WHEN n.kind LIKE 'voice_%' THEN 'provider-observation'
  ELSE 'connect-journal' END,
  'correlation_id',COALESCE(json_extract(n.data_json,'$.receipt.delivery_id'),
  CASE WHEN n.kind LIKE 'operation_%' THEN json_extract(n.data_json,'$.operation_id') END,
  n.message_id,json_extract(n.session_json,'$.id'),json_extract(n.artifact_json,'$.id'),json_extract(n.call_json,'$.id'),json_extract(n.data_json,'$.source_id'),n.conversation_id)) AS derived_source,
  CASE WHEN json_extract(n.data_json,'$.operation_id') IS NOT NULL THEN n.data_json
  WHEN COALESCE((SELECT operation_id FROM operations WHERE record_id=n.operation_record_id AND owner_id=n.recipient),(SELECT operation_id FROM journal_context WHERE singleton=1 AND actor=n.recipient)) IS NOT NULL
  THEN json_set(COALESCE(n.data_json,'{}'),'$.operation_id',COALESCE((SELECT operation_id FROM operations WHERE record_id=n.operation_record_id AND owner_id=n.recipient),(SELECT operation_id FROM journal_context WHERE singleton=1 AND actor=n.recipient))) ELSE n.data_json END AS derived_data
  FROM n)
 SELECT id,recipient,conversation_id,kind,message_id,session_json,artifact_json,call_json,operation_record_id,
  COALESCE(recipient_participant_id,member),COALESCE(recipient_epoch,member_epoch),
  CASE WHEN observed_at=0 THEN CAST(strftime('%s','now') AS INTEGER) ELSE observed_at END,
  CASE WHEN source_json IS NULL OR (derived_revision IS resource_revision AND derived_data IS data_json) THEN derived_revision END,
  COALESCE(source_json,derived_source),derived_data
 FROM d ORDER BY position";

/// Append one journal row in one statement.
pub(crate) fn append(c: &Connection, row: JournalRow<'_>) -> Result<()> {
    append_all(c, std::slice::from_ref(&row))
}

/// Append rows in order, one statement for each batch.
pub(crate) fn append_all(c: &Connection, rows: &[JournalRow<'_>]) -> Result<()> {
    write(c, rows, false).map(|_| ())
}

/// [`append_all`] that skips rows whose ID is already in the journal, in
/// the same statement (no read first). Returns how many were written.
pub(crate) fn append_new(c: &Connection, rows: &[JournalRow<'_>]) -> Result<usize> {
    if rows.iter().all(bound::complete) {
        return bound::append(c, rows);
    }
    write(c, rows, true)
}

fn statement(skip_present: bool) -> String {
    if skip_present {
        format!(
            "{}{SKIP_PRESENT}{RETURNING}",
            APPEND_SQL.replace(
                " FROM d ORDER BY position",
                " FROM d WHERE true ORDER BY position"
            )
        )
    } else {
        format!("{APPEND_SQL}{RETURNING}")
    }
}

fn write(c: &Connection, rows: &[JournalRow<'_>], skip_present: bool) -> Result<usize> {
    let sql = statement(skip_present);
    let mut insert = c.prepare_cached(&sql).map_err(|_| Error::storage())?;
    let mut written = 0;
    for batch in rows.chunks(JOURNAL_WRITE_BATCH) {
        let envelope = serde_json::to_string(batch).map_err(|_| Error::storage())?;
        written += insert_batch(&mut insert, [envelope], batch.len(), skip_present)?;
    }
    Ok(written)
}

fn insert_batch(
    insert: &mut rusqlite::Statement<'_>,
    params: impl rusqlite::Params,
    count: usize,
    skip_present: bool,
) -> Result<usize> {
    let inserted = {
        let _appending = Appending::enter();
        insert
            .query_map(params, |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    [r.get::<_, Option<String>>(1)?, r.get(2)?, r.get(3)?],
                ))
            })
            .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
            .map_err(|_| Error::storage())?
    };
    // AUTOINCREMENT gave each row a sequence above every earlier one; the
    // statement named none. One distinct sequence for each row.
    let mut sequences: Vec<_> = inserted.iter().map(|row| row.0).collect();
    sequences.sort_unstable();
    sequences.dedup();
    let expected = if skip_present {
        inserted.len() <= count
    } else {
        inserted.len() == count
    };
    if !expected || sequences.len() != inserted.len() {
        return Err(Error::storage());
    }
    let written = inserted.len();
    // What the operation-name trigger reported for every other table.
    for (_, names) in inserted {
        let names = names.into_iter().flatten().map(String::into_boxed_str);
        if !crate::authority_facts::footprint::operation_row_written(names) {
            return Err(Error::storage());
        }
    }
    Ok(written)
}

/// Rows whose ID the journal already holds are left as they are.
const SKIP_PRESENT: &str = " ON CONFLICT(id) DO NOTHING";

/// The names an operation's events are found by, and the assigned sequence.
const RETURNING: &str = " RETURNING sequence,operation_record_id,json_extract(data_json,'$.decision_record_id'),json_extract(data_json,'$.operation_id')";

/// The insert check refuses any journal INSERT that runs without this.
pub(crate) const FUNCTION: &str = "connect_store_journal_append_v1";

thread_local! {
    static APPENDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Set while this thread runs the append statement, also when it unwinds.
struct Appending(bool);
impl Appending {
    fn enter() -> Self {
        Self(APPENDING.replace(true))
    }
}
impl Drop for Appending {
    fn drop(&mut self) {
        APPENDING.set(self.0);
    }
}

/// Whether this thread is running the append statement.
pub(crate) fn appending() -> bool {
    APPENDING.get()
}

/// Every writable Store connection answers whether the append is running.
pub(crate) fn register(connection: &Connection) -> Result<()> {
    connection
        .create_scalar_function(
            FUNCTION,
            0,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            |_| Ok(i64::from(APPENDING.get())),
        )
        .map_err(|_| Error::storage())
}

/// For a test fixture that must write a complete row itself.
#[cfg(test)]
pub(crate) fn as_append<T>(body: impl FnOnce() -> T) -> T {
    let _appending = Appending::enter();
    body()
}

/// A fixture's own complete journal INSERT, run and reported as an append.
#[cfg(test)]
pub(crate) fn insert_as_append(
    c: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> rusqlite::Result<usize> {
    let _appending = Appending::enter();
    let mut insert = c.prepare(&format!("{sql}{RETURNING}"))?;
    let names = insert
        .query_map(params, |r| {
            Ok([r.get::<_, Option<String>>(1)?, r.get(2)?, r.get(3)?])
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for row in &names {
        let row = row
            .iter()
            .flatten()
            .map(|name| name.clone().into_boxed_str());
        assert!(crate::authority_facts::footprint::operation_row_written(
            row
        ));
    }
    Ok(names.len())
}

#[cfg(test)]
mod tests;
