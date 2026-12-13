//! The only writer of `durable_journal`.
//!
//! Carries over connect-store's `journal_append` rules as Rust checks run
//! before one INSERT per batch: the recipient's participant and epoch, the
//! resource revision, the observation time, the provenance and the operation
//! correlation. The values the former SQL derived from live tables now arrive
//! with the intent: [`Basis`] is what the caller checked when it decided (the
//! recipient's current membership and the resource's current revision), and
//! the writer refuses an entry that misstates it. Entries are never updated.
use crate::check::{self, now_ms, storage, to_i64};
use crate::operations::OperationLink;
use crate::worker::{Reads, Tx};
use crate::{Error, Result};
use rusqlite::types::Value;
use rusqlite::{params, Row};

/// Rows in one INSERT. Longer appends use one statement per batch.
pub const BATCH: usize = 16;
/// Most rows one read returns.
pub const READ_LIMIT: usize = 1000;
const COLUMNS: usize = 15;

/// The recipient's active membership in the entry's conversation.
#[derive(Clone, Copy, Debug)]
pub struct Membership<'a> {
    pub participant_id: &'a str,
    pub epoch: u64,
}

/// What the caller checked when it decided to append.
#[derive(Clone, Copy, Debug)]
pub struct Basis<'a> {
    /// None when the recipient has no active membership in the conversation.
    pub membership: Option<Membership<'a>>,
    pub resource_revision: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct Resource<'a> {
    pub kind: &'a str,
    pub id: &'a str,
}

#[derive(Clone, Copy, Debug)]
pub struct Source<'a> {
    pub kind: &'a str,
    pub correlation_id: &'a str,
}

#[derive(Clone, Copy, Debug)]
pub struct JournalEntry<'a> {
    pub id: &'a str,
    pub recipient: &'a str,
    pub conversation_id: &'a str,
    pub kind: &'a str,
    pub resource: Resource<'a>,
    pub resource_revision: u64,
    /// The membership the entry is frozen at; both or neither.
    pub recipient_participant_id: Option<&'a str>,
    pub recipient_epoch: Option<u64>,
    pub operation: Option<&'a OperationLink>,
    /// Derived when absent, as the former append derived it.
    pub source: Option<Source<'a>>,
    pub body_json: Option<&'a str>,
    /// Set to the write time when absent.
    pub observed_at: Option<i64>,
    pub basis: Basis<'a>,
}

/// A stored entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalRecord {
    pub sequence: i64,
    pub id: String,
    pub recipient: String,
    pub conversation_id: String,
    pub kind: String,
    pub operation_record_id: Option<i64>,
    pub operation_id: Option<String>,
    pub recipient_participant_id: Option<String>,
    pub recipient_epoch: Option<i64>,
    pub resource_kind: String,
    pub resource_id: String,
    pub resource_revision: i64,
    pub source_kind: String,
    pub correlation_id: String,
    pub body_json: Option<String>,
    pub observed_at: Option<i64>,
}

fn text(value: &str) -> Value {
    Value::Text(value.to_owned())
}
fn opt_text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, text)
}

/// Rules J1 to J5 and J8. Returns the row's values in column order.
fn checked(entry: &JournalEntry<'_>, now: i64) -> Result<[Value; COLUMNS]> {
    check::id(entry.id, "journal id")?;
    check::id(entry.recipient, "recipient")?;
    check::id(entry.conversation_id, "conversation_id")?;
    check::token(entry.kind, "journal kind")?;
    check::token(entry.resource.kind, "resource kind")?;
    check::id(entry.resource.id, "resource id")?;
    check::json(entry.body_json, check::MAX_BODY, "body_json")?;
    // J2: the frozen membership is the recipient's current one.
    let (participant, epoch) = match (
        entry.basis.membership,
        entry.recipient_participant_id,
        entry.recipient_epoch,
    ) {
        (None, None, None) => (Value::Null, Value::Null),
        (None, _, _) => return Err(Error::Forbidden("recipient has no active membership")),
        (Some(_), None, _) | (Some(_), _, None) => {
            return Err(Error::Invalid("entry must name the recipient's membership"))
        }
        (Some(member), Some(participant), Some(epoch)) => {
            if participant != member.participant_id {
                return Err(Error::Forbidden(
                    "recipient participant is not the active one",
                ));
            }
            if epoch == 0 || epoch > member.epoch {
                return Err(Error::Forbidden(
                    "recipient epoch is outside the membership",
                ));
            }
            (
                text(participant),
                Value::Integer(to_i64(epoch, "recipient_epoch")?),
            )
        }
    };
    // J3: the revision is the resource's current one.
    if entry.resource_revision == 0 {
        return Err(Error::Invalid("resource revision is required"));
    }
    if entry.resource_revision != entry.basis.resource_revision {
        return Err(Error::Conflict("resource revision is not the current one"));
    }
    // J6: an observation time.
    let observed_at = entry.observed_at.unwrap_or(now);
    check::time(observed_at, "observed_at")?;
    // J8: provenance, derived as the former append derived it.
    let operation_id = entry.operation.map(|o| o.operation_id.as_str());
    let source = entry.source.unwrap_or(Source {
        kind: if entry.kind.starts_with("operation_") {
            "operation-ledger"
        } else {
            "connect-journal"
        },
        correlation_id: operation_id.unwrap_or(entry.resource.id),
    });
    check::token(source.kind, "source kind")?;
    check::id(source.correlation_id, "correlation_id")?;
    // J5: an operation entry names its operation; an operation_* entry must.
    if entry.kind.starts_with("operation_") && entry.operation.is_none() {
        return Err(Error::Invalid("operation entry must name its operation"));
    }
    Ok([
        text(entry.id),
        text(entry.recipient),
        text(entry.conversation_id),
        text(entry.kind),
        entry
            .operation
            .map_or(Value::Null, |o| Value::Integer(o.record_id)),
        opt_text(operation_id),
        participant,
        epoch,
        text(entry.resource.kind),
        text(entry.resource.id),
        Value::Integer(to_i64(entry.resource_revision, "resource_revision")?),
        text(source.kind),
        text(source.correlation_id),
        opt_text(entry.body_json),
        Value::Integer(observed_at),
    ])
}

fn insert_sql(rows: usize) -> String {
    let mut sql = String::from("INSERT INTO durable_journal(id,recipient,conversation_id,kind,operation_record_id,operation_id,recipient_participant_id,recipient_epoch,resource_kind,resource_id,resource_revision,source_kind,correlation_id,body_json,observed_at) VALUES ");
    for row in 0..rows {
        if row > 0 {
            sql.push(',');
        }
        sql.push('(');
        for column in 0..COLUMNS {
            if column > 0 {
                sql.push(',');
            }
            sql.push('?');
        }
        sql.push(')');
    }
    sql.push_str(" RETURNING sequence");
    sql
}

impl Tx<'_> {
    /// Append entries in order: every check first, then one INSERT for each
    /// batch of up to [`BATCH`] rows. Returns the assigned sequences.
    pub fn append(&mut self, entries: &[JournalEntry<'_>]) -> Result<Vec<i64>> {
        if entries.is_empty() {
            return Err(Error::Invalid("append needs at least one entry"));
        }
        let now = now_ms();
        let rows = entries
            .iter()
            .map(|e| checked(e, now))
            .collect::<Result<Vec<_>>>()?;
        let mut sequences = Vec::with_capacity(rows.len());
        for batch in rows.chunks(BATCH) {
            let inserted = {
                let mut statement = self
                    .sql
                    .prepare_cached(&insert_sql(batch.len()))
                    .map_err(storage)?;
                let rows = statement
                    .query_map(rusqlite::params_from_iter(batch.iter().flatten()), |r| {
                        r.get::<_, i64>(0)
                    })
                    .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>());
                rows
            };
            let inserted = match inserted {
                Ok(inserted) => inserted,
                Err(error) if check::is_unique_violation(&error) => {
                    return Err(Error::Conflict("journal entry ID already exists"))
                }
                Err(error) => return Err(storage(error)),
            };
            // J7: one new sequence per row, each above every earlier one.
            let increasing = inserted
                .iter()
                .zip(inserted.iter().skip(1))
                .all(|(a, b)| a < b);
            if inserted.len() != batch.len()
                || !increasing
                || sequences.last().is_some_and(|last| inserted[0] <= *last)
            {
                return self.poison(Error::Storage);
            }
            sequences.extend(inserted);
        }
        for entry in entries {
            self.appended.push(entry.recipient.to_owned());
        }
        Ok(sequences)
    }
}

fn record(r: &Row<'_>) -> rusqlite::Result<JournalRecord> {
    Ok(JournalRecord {
        sequence: r.get(0)?,
        id: r.get(1)?,
        recipient: r.get(2)?,
        conversation_id: r.get(3)?,
        kind: r.get(4)?,
        operation_record_id: r.get(5)?,
        operation_id: r.get(6)?,
        recipient_participant_id: r.get(7)?,
        recipient_epoch: r.get(8)?,
        resource_kind: r.get(9)?,
        resource_id: r.get(10)?,
        resource_revision: r.get(11)?,
        source_kind: r.get(12)?,
        correlation_id: r.get(13)?,
        body_json: r.get(14)?,
        observed_at: r.get(15)?,
    })
}

pub(crate) fn after(
    c: &rusqlite::Connection,
    recipient: &str,
    after: i64,
    limit: usize,
) -> Result<Vec<JournalRecord>> {
    let limit = i64::try_from(limit.min(READ_LIMIT)).map_err(|_| Error::Invalid("limit"))?;
    c.prepare_cached("SELECT sequence,id,recipient,conversation_id,kind,operation_record_id,operation_id,recipient_participant_id,recipient_epoch,resource_kind,resource_id,resource_revision,source_kind,correlation_id,body_json,observed_at FROM durable_journal WHERE recipient=?1 AND sequence>?2 ORDER BY sequence LIMIT ?3")
        .map_err(storage)?
        .query_map(params![recipient, after, limit], record)
        .map_err(storage)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(storage)
}

impl Reads<'_> {
    /// The recipient's entries after `after`, in sequence order.
    pub fn journal_after(
        &self,
        recipient: &str,
        after_sequence: i64,
        limit: usize,
    ) -> Result<Vec<JournalRecord>> {
        check::id(recipient, "recipient")?;
        after(self.sql, recipient, after_sequence, limit)
    }
}
