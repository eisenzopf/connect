//! The one production writer of `journal` rows.
//!
//! An append derives, inside its single INSERT, what the former AFTER INSERT
//! triggers `freeze_journal_epoch`, `journal_observed_time` and
//! `journal_fact_metadata` wrote back with `UPDATE journal`: the recipient's
//! active membership and epoch, the observation time, the original resource
//! revision, the provenance and the operation correlation. Each of those
//! UPDATEs re-ran every journal UPDATE trigger. The same INSERT refuses a row that
//! misses or misstates these values, and the whole audience with it. The table's
//! one remaining INSERT trigger refuses every statement but this module's (see
//! migration 163). Only the assigned sequence is returned to verify the number of distinct appends.
#[cfg(test)]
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

/// The complete rows `r`, each checked in the statement that inserts it. A row
/// that fails turns a NOT NULL column to NULL, so SQLite refuses the statement
/// and with it the whole audience. Nothing here was computed earlier: every
/// subquery and function reads the current rows and the owner's directory.
///
/// `recipient` is NULL for an identity that does not exist, and for a recipient
/// that the named participant and epoch do not describe. `conversation_id` is
/// NULL for a room that does not exist. A room or identity opened by the running
/// owner has no row, so no foreign key can state this. The functions answer from
/// the owner's directory, and NULL without one, where the rows decide.
///
/// `kind` is NULL for a row without its observation time, resource revision or
/// provenance, one that hides a current member, one whose revision is not the
/// resource's own, and one that omits the operation that caused it. `WHERE true`
/// keeps a following ON CONFLICT from reading as a join condition.
macro_rules! checked_rows {
    () => {
        "
 SELECT id,
  CASE WHEN COALESCE(connect_journal_identity_v1(recipient,NULL),EXISTS(SELECT 1 FROM identities WHERE id=recipient))
   AND (recipient_participant_id IS NULL OR (recipient_epoch IS NOT NULL
    AND COALESCE(connect_participant_binding_v161(recipient_participant_id,conversation_id,recipient,recipient_epoch,1),
     EXISTS(SELECT 1 FROM main.participants p WHERE p.participant_id=r.recipient_participant_id AND NOT connect_grant_covered(p.conversation_id,1,p.identity_id)
      AND p.conversation_id=r.conversation_id AND p.identity_id=r.recipient AND r.recipient_epoch BETWEEN 1 AND p.membership_epoch))))
   AND (recipient_epoch IS NULL OR recipient_participant_id IS NOT NULL) THEN recipient END,
  CASE WHEN COALESCE(connect_room_column_v1(conversation_id,1),(SELECT conversation_k FROM conversations WHERE id=conversation_id)) IS NOT NULL THEN conversation_id END,
  CASE WHEN observed_at<>0 AND resource_revision IS NOT NULL
   AND json_type(source_json,'$.kind') IS 'text' AND json_type(source_json,'$.correlation_id') IS 'text'
   AND (recipient_participant_id IS NOT NULL
    OR NOT EXISTS(SELECT 1 FROM connect_current_participants_v161 p WHERE p.conversation_id=r.conversation_id AND p.identity_id=r.recipient AND p.active=1))
   AND resource_revision IS CASE
    WHEN json_extract(data_json,'$.receipt') IS NOT NULL THEN (SELECT COUNT(*) FROM message_receipts m WHERE m.message_id=json_extract(r.data_json,'$.receipt.message_id') AND m.participant_id=json_extract(r.data_json,'$.receipt.participant_id') AND m.membership_epoch=json_extract(r.data_json,'$.receipt.membership_epoch') AND m.channel=json_extract(r.data_json,'$.receipt.channel') AND m.delivery_id=json_extract(r.data_json,'$.receipt.delivery_id'))
    WHEN session_json IS NOT NULL THEN COALESCE(json_extract(session_json,'$.revision'),resource_revision)
    WHEN artifact_json IS NOT NULL THEN (SELECT state_revision FROM artifacts WHERE id=json_extract(r.artifact_json,'$.id'))
    WHEN call_json IS NOT NULL THEN (SELECT state_revision FROM voice_calls WHERE id=json_extract(r.call_json,'$.id'))
    WHEN message_id IS NOT NULL THEN 1
    WHEN kind IN ('connection_ready','connection_retired') AND operation_record_id IS NULL
     AND json_extract(source_json,'$.kind')='connect-native-runtime'
     AND json_extract(data_json,'$.source_kind')='session'
     THEN json_extract(data_json,'$.connection.revision')
    WHEN json_extract(data_json,'$.source_kind')='session' AND operation_record_id IS NULL THEN COALESCE(json_extract(data_json,'$.session.revision'),resource_revision)
    WHEN json_extract(data_json,'$.source_kind')='sip_leg' THEN (SELECT state_revision FROM sip_legs WHERE id=json_extract(r.data_json,'$.source_id'))
    WHEN json_extract(data_json,'$.source_kind')='context_delivery' THEN (SELECT state_revision FROM context_deliveries WHERE id=json_extract(r.data_json,'$.source_id'))
    ELSE resource_revision END
   AND (json_extract(data_json,'$.operation_id') IS NOT NULL
    OR NOT (EXISTS(SELECT 1 FROM operations o WHERE o.record_id=r.operation_record_id AND o.owner_id=r.recipient)
     OR EXISTS(SELECT 1 FROM journal_context WHERE singleton=1 AND actor=r.recipient))) THEN kind END,
  message_id,session_json,artifact_json,call_json,operation_record_id,recipient_participant_id,recipient_epoch,observed_at,resource_revision,source_json,data_json
 FROM r WHERE true"
    };
}
use checked_rows;

/// The columns of `r`: the place in the batch, then those of the INSERT.
macro_rules! row_columns {
    () => {
        "r(position,id,recipient,conversation_id,kind,message_id,session_json,artifact_json,call_json,operation_record_id,recipient_participant_id,recipient_epoch,observed_at,resource_revision,source_json,data_json)"
    };
}
use row_columns;

/// `n` is the writer's row, `d` adds the derived values, `r` is the row to
/// store. `r` keeps a supplied provenance only when the derived revision and body equal
/// the supplied ones: the former triggers refused such a row as an attempt to
/// change immutable fact metadata, and a NULL revision is refused here too.
pub(crate) const APPEND_SQL: &str = concat!("INSERT INTO journal(id,recipient,conversation_id,kind,message_id,session_json,artifact_json,call_json,operation_record_id,recipient_participant_id,recipient_epoch,observed_at,resource_revision,source_json,data_json)
 WITH n AS MATERIALIZED (SELECT key AS position,value->>'id' AS id,value->>'recipient' AS recipient,value->>'conversation_id' AS conversation_id,value->>'kind' AS kind,
  value->>'message_id' AS message_id,value->>'session_json' AS session_json,value->>'artifact_json' AS artifact_json,value->>'call_json' AS call_json,
  value->>'data_json' AS data_json,value->>'source_json' AS source_json,value->>'operation_record_id' AS operation_record_id,
  value->>'resource_revision' AS resource_revision,value->>'room_revision' AS room_revision,value->>'recipient_participant_id' AS recipient_participant_id,
  value->>'recipient_epoch' AS recipient_epoch,COALESCE(value->>'observed_at',0) AS observed_at FROM json_each(?1)),
 d AS MATERIALIZED (SELECT n.*,
  (SELECT p.participant_id FROM participants p WHERE p.conversation_id=n.conversation_id AND p.identity_id=n.recipient AND p.active=1) AS member,
  (SELECT p.membership_epoch FROM participants p WHERE p.conversation_id=n.conversation_id AND p.identity_id=n.recipient AND p.active=1) AS member_epoch,
  CASE
  WHEN json_extract(n.data_json,'$.receipt') IS NOT NULL THEN (SELECT COUNT(*) FROM message_receipts r WHERE r.message_id=json_extract(n.data_json,'$.receipt.message_id') AND r.participant_id=json_extract(n.data_json,'$.receipt.participant_id') AND r.membership_epoch=json_extract(n.data_json,'$.receipt.membership_epoch') AND r.channel=json_extract(n.data_json,'$.receipt.channel') AND r.delivery_id=json_extract(n.data_json,'$.receipt.delivery_id'))
  WHEN n.session_json IS NOT NULL THEN COALESCE(json_extract(n.session_json,'$.revision'),n.resource_revision)
  WHEN n.artifact_json IS NOT NULL THEN (SELECT state_revision FROM artifacts WHERE id=json_extract(n.artifact_json,'$.id'))
  WHEN n.call_json IS NOT NULL THEN (SELECT state_revision FROM voice_calls WHERE id=json_extract(n.call_json,'$.id'))
  WHEN n.message_id IS NOT NULL THEN 1
  WHEN n.kind IN ('connection_ready','connection_retired') AND n.operation_record_id IS NULL
   AND json_extract(n.source_json,'$.kind')='connect-native-runtime'
   AND json_extract(n.data_json,'$.source_kind')='session'
   THEN json_extract(n.data_json,'$.connection.revision')
  WHEN json_extract(n.data_json,'$.source_kind')='session' AND n.operation_record_id IS NULL THEN COALESCE(json_extract(n.data_json,'$.session.revision'),n.resource_revision)
  WHEN json_extract(n.data_json,'$.source_kind')='sip_leg' THEN (SELECT state_revision FROM sip_legs WHERE id=json_extract(n.data_json,'$.source_id'))
  WHEN json_extract(n.data_json,'$.source_kind')='context_delivery' THEN (SELECT state_revision FROM context_deliveries WHERE id=json_extract(n.data_json,'$.source_id'))
  ELSE COALESCE(n.resource_revision,n.room_revision,(SELECT revision FROM conversations WHERE id=n.conversation_id)) END AS derived_revision,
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
  FROM n),
 ",row_columns!()," AS MATERIALIZED (SELECT position,id,recipient,conversation_id,kind,message_id,session_json,artifact_json,call_json,operation_record_id,
  COALESCE(recipient_participant_id,member),COALESCE(recipient_epoch,member_epoch),
  CASE WHEN observed_at=0 THEN CAST(strftime('%s','now') AS INTEGER) ELSE observed_at END,
  CASE WHEN source_json IS NULL OR (derived_revision IS resource_revision AND derived_data IS data_json) THEN derived_revision END,
  COALESCE(source_json,derived_source),derived_data
 FROM d)",checked_rows!()," ORDER BY position");

/// Append one journal row in one statement.
pub(crate) fn append(c: &Connection, row: JournalRow<'_>) -> Result<()> {
    append_all(c, std::slice::from_ref(&row))
}

/// Append the complete audience in one ordered statement.
pub(crate) fn append_all(c: &Connection, rows: &[JournalRow<'_>]) -> Result<()> {
    allocate(c, rows.len(), |tx| write(tx, rows, false)).map(|_| ())
}

/// [`append_all`] that skips rows whose ID is already in the journal, in
/// the same statement (no read first). Returns how many were written.
pub(crate) fn append_new(c: &Connection, rows: &[JournalRow<'_>]) -> Result<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    allocate(c, rows.len(), |tx| {
        if rows.iter().all(bound::complete) {
            refuse_owner_facts(rows)?;
            return bound::append(tx, rows);
        }
        write(tx, rows, true)
    })
}

// AUTOINCREMENT charges one slot per attempted row even for DO NOTHING.
// Stage only after the entire RETURNING statement has succeeded. The
// ordered worker owns its own allocations and has no Store interval.
fn allocate(
    c: &Connection,
    count: usize,
    apply: impl FnOnce(&Connection) -> Result<usize>,
) -> Result<usize> {
    // An empty batch allocates no sequence numbers. SQLite can complete
    // that transaction without a writer callback, so never stage a cut.
    if count == 0 {
        return Ok(0);
    }
    let Some(order) = crate::events::order::allocator(c) else {
        let written = apply(c)?;
        charge(c, written)?;
        return Ok(written);
    };
    if c.is_autocommit() {
        let tx = c.unchecked_transaction().map_err(|_| Error::storage())?;
        let written = apply(&tx)?;
        charge(&tx, written)?;
        order.stage(&tx, count, 0).map_err(|_| Error::storage())?;
        tx.commit().map_err(|_| Error::storage())?;
        order.finish(c, true);
        return Ok(written);
    }
    let written = apply(c)?;
    charge(c, written)?;
    order.stage(c, count, 0).map_err(|_| Error::storage())?;
    Ok(written)
}

fn charge(c: &Connection, written: usize) -> Result<()> {
    let written = i64::try_from(written).map_err(|_| Error::storage())?;
    crate::authority_writer_boundary::occupancy::journal(c, written)
}

fn statement(skip_present: bool) -> String {
    let skip = if skip_present { SKIP_PRESENT } else { "" };
    format!("{APPEND_SQL}{skip}{RETURNING}")
}

/// The owner journals these facts once, with their own frozen audience. The
/// events projection reads them there, so no path here may store a second one.
fn refuse_owner_facts(rows: &[JournalRow<'_>]) -> Result<()> {
    if rows.iter().any(|row| {
        matches!(
            row.kind,
            "session_ended" | "session_control" | "conversation_closed"
        )
    }) {
        return Err(Error::storage());
    }
    Ok(())
}

fn write(c: &Connection, rows: &[JournalRow<'_>], skip_present: bool) -> Result<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    refuse_owner_facts(rows)?;
    // Bind one envelope regardless of fanout. A late invalid recipient
    // aborts the entire audience even before the caller rolls back.
    let sql = statement(skip_present);
    let mut insert = c.prepare_cached(&sql).map_err(|_| Error::storage())?;
    let envelope = match addressed(c, rows)? {
        Some(rows) => serde_json::to_string(&rows),
        None => serde_json::to_string(rows),
    }
    .map_err(|_| Error::storage())?;
    insert_batch(&mut insert, [envelope], rows.len(), skip_present)
}

/// With an installed owner the directory is in memory and the parent tables
/// the statement would join are empty. Resolve an omitted current member or
/// Conversation revision there. A recipient with no active appearance stays
/// unaddressed, as the statement left it.
fn addressed(c: &Connection, rows: &[JournalRow<'_>]) -> Result<Option<Vec<serde_json::Value>>> {
    let open = |row: &JournalRow<'_>| {
        row.recipient_participant_id.is_none()
            || row.recipient_epoch.is_none()
            || row.resource_revision.is_none()
    };
    if !rows.iter().any(open) || crate::membership::journal::index(c).is_none() {
        return Ok(None);
    }
    rows.iter()
        .map(|row| {
            let mut value = serde_json::to_value(row).map_err(|_| Error::storage())?;
            if !open(row) {
                return Ok(value);
            }
            if row.recipient_participant_id.is_none() || row.recipient_epoch.is_none() {
                match crate::audience::member(c, row.recipient, row.conversation_id, true) {
                    Ok(member) => {
                        if row.recipient_participant_id.is_none() {
                            value["recipient_participant_id"] = member.participant_id.into();
                        }
                        if row.recipient_epoch.is_none() {
                            value["recipient_epoch"] = member.membership_epoch.into();
                        }
                    }
                    Err(error) if error.code == "forbidden" => {}
                    Err(error) => return Err(error),
                }
            }
            if row.resource_revision.is_none() {
                // Keep a room fallback separate from the writer's resource revision.
                // It must never stand in for an absent Session or its source proof.
                value["room_revision"] = crate::membership::journal::room(c, row.conversation_id)?
                    .revision
                    .into();
            }
            Ok(value)
        })
        .collect::<Result<Vec<_>>>()
        .map(Some)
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
            .query_map(params, |r| r.get::<_, i64>(0))
            .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
            .map_err(|error| {
                // Callers see one storage error. Name the refusing check here.
                #[cfg(test)]
                eprintln!("journal append refused: {error}");
                if error
                    .to_string()
                    .contains("NOT NULL constraint failed: journal.recipient")
                {
                    // The recipient does not exist, is not a member of the room
                    // the bound writer knows, or no writer is bound yet.
                    tracing::error!(
                        check = "journal-recipient-parent",
                        "Journal append refused: recipient has no bound room membership"
                    );
                }
                Error::storage()
            })?
    };
    // AUTOINCREMENT gave each row a sequence above every earlier one; the
    // statement named none. One distinct sequence for each row.
    let mut sequences = inserted;
    let written = sequences.len();
    sequences.sort_unstable();
    sequences.dedup();
    if written > count || (!skip_present && written != count) || sequences.len() != written {
        return Err(Error::storage());
    }
    Ok(written)
}

/// Rows whose ID the journal already holds are left as they are.
const SKIP_PRESENT: &str = " ON CONFLICT(id) DO NOTHING";

const RETURNING: &str = " RETURNING sequence";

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
    c.execute(sql, params)
}

#[cfg(test)]
mod tests;
