//! The only writer of `durable_journal_events`, `durable_journal_deliveries`
//! and `durable_journal_retention`.
//!
//! A fact is written once as an event row, then as one narrow delivery row
//! per recipient, in one multi-row INSERT (two statements for up to
//! [`DELIVERY_ROWS`] recipients). The body, resource and correlation are never
//! repeated per recipient. Recipient checks (membership epoch, resource
//! revision, provenance) run in Rust before the write, against the
//! [`Basis`] the caller decided on. Events and deliveries are never updated.
//!
//! # Budget unit: the delivery row
//!
//! Every event carries `delivery_total`, the cumulative number of deliveries
//! through and including that event, so the live delivery count is O(1):
//! the newest event's total minus the total at the newest removed event
//! (kept in the retention ledger), minus deliveries an unfinished retention
//! already removed. Event sequences are dense and retention removes only a
//! prefix, so the event count is `max(seq) - through_seq`.
//!
//! # Retention
//!
//! [`crate::Durable::retain_journal`] runs off the write path as separate,
//! small worker jobs, each its own transaction:
//! 1. record the target sequence in the ledger;
//! 2. sweep deliveries at or below it, one batch of recipient keys per job
//!    (`recipient_k IN (...) AND seq <= target`, a primary-key range per
//!    recipient), adding each batch's count to the ledger's `pending_removed`;
//! 3. delete events by `seq` range, one batch per job, moving `through_seq`
//!    and `through_total` up and taking that range's deliveries out of
//!    `pending_removed`.
//!
//! The counters are exact after every job, and a crash resumes from the
//! ledger.
use crate::check::{self, now_ms, storage, to_i64};
use crate::codes::{EventKind, ResourceKind, SourceKind};
use crate::keys::{ConversationKey, Keys, OpKey, PrincipalKey};
use crate::operations::OperationLink;
use crate::worker::{Reads, Tally, Tx};
use crate::{dictionaries, Error, Result};
use rusqlite::types::Value;
use rusqlite::{params, OptionalExtension, Row};

/// Delivery rows in one INSERT. A larger audience uses one more statement
/// per batch.
pub const DELIVERY_ROWS: usize = 256;
/// Most entries one read returns.
pub const READ_LIMIT: usize = 1000;
/// Most recipients one event may have.
pub const MAX_RECIPIENTS: usize = 4096;

/// The recipient's active membership in the event's conversation, as the
/// caller knew it when it decided.
#[derive(Clone, Copy, Debug)]
pub struct Membership {
    pub epoch: u64,
}

/// One recipient of an event.
#[derive(Clone, Copy, Debug)]
pub struct Recipient {
    pub recipient: PrincipalKey,
    /// The membership epoch the delivery is frozen at; None when the
    /// recipient has no membership.
    pub epoch: Option<u64>,
    /// The recipient's current membership; None when it has none.
    pub membership: Option<Membership>,
}

#[derive(Clone, Copy, Debug)]
pub struct Resource {
    pub kind: ResourceKind,
    pub key: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct Source<'a> {
    pub kind: SourceKind,
    /// 1 to 128 bytes.
    pub correlation: &'a [u8],
}

/// What the caller checked when it decided to append.
#[derive(Clone, Copy, Debug)]
pub struct Basis {
    pub resource_revision: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct JournalEvent<'a> {
    pub conversation: ConversationKey,
    pub kind: EventKind,
    pub resource: Resource,
    pub resource_revision: u64,
    pub operation: Option<&'a OperationLink>,
    /// Derived when absent: the operation ledger and the operation ID for an
    /// operation event, otherwise the journal and the resource key.
    pub source: Option<Source<'a>>,
    /// Compact encoding, not JSON.
    pub body: Option<&'a [u8]>,
    /// Set to the write time when absent.
    pub observed_at: Option<i64>,
    pub basis: Basis,
    pub recipients: &'a [Recipient],
}

/// A delivered entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalRecord {
    pub seq: i64,
    pub recipient_epoch: Option<u64>,
    pub conversation: ConversationKey,
    pub kind: EventKind,
    pub op: Option<OpKey>,
    pub resource_kind: ResourceKind,
    pub resource_key: i64,
    pub resource_revision: u64,
    pub source_kind: SourceKind,
    pub correlation: Vec<u8>,
    pub body: Option<Vec<u8>>,
    pub observed_at: i64,
}

impl JournalRecord {
    /// The external event ID, derived from the sequence.
    pub fn id(&self) -> String {
        crate::keys::event_id(self.seq)
    }
}

/// Retention result.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetentionReport {
    pub deliveries_removed: i64,
    pub events_removed: i64,
    pub jobs: u64,
    /// Summed cost of the jobs (metered configs only).
    pub cost: crate::Cost,
}

pub(crate) fn seed(c: &rusqlite::Connection, keys: &mut Keys, tally: &mut Tally) -> Result<()> {
    let newest: Option<(i64, i64)> = c
        .query_row(
            "SELECT seq,delivery_total FROM durable_journal_events ORDER BY seq DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(storage)?;
    type Ledger = (i64, i64, Option<i64>, i64, Option<i64>);
    let ledger: Option<Ledger> = c
        .query_row(
            "SELECT through_seq,through_total,pending_through,pending_removed,sweep_cursor FROM durable_journal_retention WHERE ledger=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()
        .map_err(storage)?;
    let (through_seq, through_total, pending_through, pending_removed, sweep_cursor) =
        ledger.unwrap_or((0, 0, None, 0, None));
    let (seq, total) = newest.unwrap_or((through_seq, through_total));
    keys.seq = seq.max(through_seq);
    tally.last_delivery_total = total.max(through_total);
    tally.through_seq = through_seq;
    tally.through_total = through_total;
    tally.pending_through = pending_through;
    tally.pending_removed = pending_removed;
    tally.sweep_cursor = sweep_cursor;
    Ok(())
}

/// Rules J1 to J6: every check before any statement. Returns the frozen
/// epoch per recipient (0 when it has no membership) and the correlation.
fn checked<'e>(event: &JournalEvent<'e>, keys: &Keys) -> Result<(Vec<i64>, &'e [u8], SourceKind)> {
    check::assigned(event.conversation.0, keys.conversation, "conversation key")?;
    check::payload(event.body, check::MAX_BODY, "body")?;
    if event.resource.key < 1 {
        return Err(Error::Invalid("resource key"));
    }
    if event.recipients.is_empty() || event.recipients.len() > MAX_RECIPIENTS {
        return Err(Error::Invalid("an event has 1 to 4096 recipients"));
    }
    // J2: each frozen epoch lies within the recipient's current membership.
    let mut epochs = Vec::with_capacity(event.recipients.len());
    for recipient in event.recipients {
        check::assigned(recipient.recipient.key, keys.principal, "recipient key")?;
        let epoch = match (recipient.membership, recipient.epoch) {
            (None, None) => 0,
            (None, Some(_)) => return Err(Error::Forbidden("recipient has no active membership")),
            (Some(_), None) => {
                return Err(Error::Invalid("entry must name the recipient's membership"))
            }
            (Some(member), Some(epoch)) => {
                if epoch == 0 || epoch > member.epoch {
                    return Err(Error::Forbidden(
                        "recipient epoch is outside the membership",
                    ));
                }
                to_i64(epoch, "recipient_epoch")?
            }
        };
        epochs.push(epoch);
    }
    // J4: no recipient twice.
    let mut seen: Vec<i64> = event.recipients.iter().map(|r| r.recipient.key).collect();
    seen.sort_unstable();
    if seen.windows(2).any(|w| w[0] == w[1]) {
        return Err(Error::Invalid("recipient named twice"));
    }
    // J3: the revision is the resource's current one.
    if event.resource_revision == 0 {
        return Err(Error::Invalid("resource revision is required"));
    }
    if event.resource_revision != event.basis.resource_revision {
        return Err(Error::Conflict("resource revision is not the current one"));
    }
    if let Some(at) = event.observed_at {
        check::time(at, "observed_at")?;
    }
    // J5: an operation event names its operation.
    if event.kind.is_operation() && event.operation.is_none() {
        return Err(Error::Invalid("operation entry must name its operation"));
    }
    // J6: provenance, derived as the former append derived it.
    let (kind, correlation) = match event.source {
        Some(source) => (source.kind, source.correlation),
        None => match event.operation {
            Some(link) if event.kind.is_operation() => {
                (SourceKind::OperationLedger, link.operation_id.as_slice())
            }
            Some(link) => (SourceKind::ConnectJournal, link.operation_id.as_slice()),
            None => (SourceKind::ConnectJournal, &[][..]),
        },
    };
    if !correlation.is_empty() {
        check::key_bytes(correlation, "correlation")?;
    }
    Ok((epochs, correlation, kind))
}

fn deliveries_sql(rows: usize) -> String {
    let mut sql = String::from(
        "INSERT INTO durable_journal_deliveries(recipient_k,seq,recipient_epoch) VALUES ",
    );
    for row in 0..rows {
        if row > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,?)");
    }
    sql
}

impl Tx<'_> {
    /// Append one fact: every check, then one event INSERT and one
    /// multi-row delivery INSERT. Returns the event's sequence.
    pub fn append(&mut self, event: &JournalEvent<'_>) -> Result<i64> {
        let (epochs, correlation, source_kind) = checked(event, self.keys)?;
        let resource_bytes;
        let correlation = if correlation.is_empty() {
            resource_bytes = event.resource.key.to_be_bytes();
            &resource_bytes[..]
        } else {
            correlation
        };
        let seq = self.keys.seq + 1;
        let fanout = i64::try_from(event.recipients.len()).map_err(|_| Error::Storage)?;
        let total = self.tally.last_delivery_total + fanout;
        self.sql
            .prepare_cached("INSERT INTO durable_journal_events(seq,conversation_k,kind,op_k,resource_kind,resource_k,resource_revision,source_kind,correlation,body,observed_at,delivery_total) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)")
            .map_err(storage)?
            .execute(params![
                seq,
                event.conversation.0,
                event.kind,
                event.operation.map(|o| o.op),
                event.resource.kind,
                event.resource.key,
                to_i64(event.resource_revision, "resource_revision")?,
                source_kind,
                correlation,
                event.body,
                event.observed_at.unwrap_or_else(now_ms),
                total
            ])
            .map_err(storage)?;
        let mut done = 0;
        for chunk in event.recipients.chunks(DELIVERY_ROWS) {
            let mut values = Vec::with_capacity(chunk.len() * 3);
            for (i, recipient) in chunk.iter().enumerate() {
                values.push(Value::Integer(recipient.recipient.key));
                values.push(Value::Integer(seq));
                values.push(Value::Integer(epochs[done + i]));
            }
            let inserted = self
                .sql
                .prepare_cached(&deliveries_sql(chunk.len()))
                .and_then(|mut s| s.execute(rusqlite::params_from_iter(values)));
            if !matches!(inserted, Ok(n) if n == chunk.len()) {
                // The event row is already written.
                return self.poison(Error::Storage);
            }
            done += chunk.len();
        }
        self.keys.seq = seq;
        self.tally.last_delivery_total = total;
        self.bytes += 64
            + correlation.len()
            + event.body.map_or(0, <[u8]>::len)
            + 24 * event.recipients.len();
        self.appended
            .extend(event.recipients.iter().map(|r| r.recipient.key));
        Ok(seq)
    }
}

fn record(r: &Row<'_>) -> rusqlite::Result<JournalRecord> {
    let epoch: i64 = r.get(1)?;
    Ok(JournalRecord {
        seq: r.get(0)?,
        recipient_epoch: u64::try_from(epoch).ok().filter(|e| *e > 0),
        conversation: ConversationKey(r.get(2)?),
        kind: r.get(3)?,
        op: r.get::<_, Option<i64>>(4)?.map(OpKey),
        resource_kind: r.get(5)?,
        resource_key: r.get(6)?,
        resource_revision: r.get(7)?,
        source_kind: r.get(8)?,
        correlation: r.get(9)?,
        body: r.get(10)?,
        observed_at: r.get(11)?,
    })
}

pub(crate) fn after(
    c: &rusqlite::Connection,
    recipient: i64,
    after: i64,
    limit: usize,
) -> Result<Vec<JournalRecord>> {
    let limit = i64::try_from(limit.min(READ_LIMIT)).map_err(|_| Error::Invalid("limit"))?;
    c.prepare_cached("SELECT d.seq,d.recipient_epoch,e.conversation_k,e.kind,e.op_k,e.resource_kind,e.resource_k,e.resource_revision,e.source_kind,e.correlation,e.body,e.observed_at FROM durable_journal_deliveries d JOIN durable_journal_events e ON e.seq=d.seq WHERE d.recipient_k=?1 AND d.seq>?2 ORDER BY d.seq LIMIT ?3")
        .map_err(storage)?
        .query_map(params![recipient, after, limit], record)
        .map_err(storage)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(storage)
}

fn write_ledger(tx: &Tx<'_>) -> Result<()> {
    let t = *tx.tally;
    tx.sql
        .prepare_cached("INSERT INTO durable_journal_retention(ledger,through_seq,through_total,pending_through,pending_removed,sweep_cursor) VALUES(1,?1,?2,?3,?4,?5) ON CONFLICT(ledger) DO UPDATE SET through_seq=excluded.through_seq,through_total=excluded.through_total,pending_through=excluded.pending_through,pending_removed=excluded.pending_removed,sweep_cursor=excluded.sweep_cursor")
        .map_err(storage)?
        .execute(params![t.through_seq, t.through_total, t.pending_through, t.pending_removed, t.sweep_cursor])
        .map_err(storage)?;
    Ok(())
}

/// Step 1: record the target. Resuming the same target is allowed.
fn retention_start(tx: &mut Tx<'_>, through: i64) -> Result<()> {
    match tx.tally.pending_through {
        Some(pending) if pending == through => return Ok(()),
        Some(_) => return Err(Error::Conflict("another retention is in progress")),
        None => {}
    }
    if through <= tx.tally.through_seq || through > tx.keys.seq {
        return Err(Error::Invalid("retention target"));
    }
    tx.tally.pending_through = Some(through);
    tx.tally.pending_removed = 0;
    tx.tally.sweep_cursor = Some(0);
    write_ledger(tx)
}

/// Step 2: one batch of the delivery sweep. Returns the deliveries removed,
/// or None when the sweep is complete.
fn retention_sweep(tx: &mut Tx<'_>, batch: usize) -> Result<Option<i64>> {
    let (Some(through), Some(cursor)) = (tx.tally.pending_through, tx.tally.sweep_cursor) else {
        return Ok(None);
    };
    let recipients = dictionaries::principal_keys_after(tx.sql, cursor, batch)?;
    let Some(last) = recipients.last().copied() else {
        tx.tally.sweep_cursor = None;
        write_ledger(tx)?;
        return Ok(None);
    };
    let mut sql =
        String::from("DELETE FROM durable_journal_deliveries WHERE seq<=? AND recipient_k IN (");
    for i in 0..recipients.len() {
        if i > 0 {
            sql.push(',');
        }
        sql.push('?');
    }
    sql.push(')');
    let mut values = vec![Value::Integer(through)];
    values.extend(recipients.into_iter().map(Value::Integer));
    let removed = tx
        .sql
        .prepare_cached(&sql)
        .map_err(storage)?
        .execute(rusqlite::params_from_iter(values))
        .map_err(storage)?;
    let removed = i64::try_from(removed).map_err(|_| Error::Storage)?;
    tx.tally.pending_removed += removed;
    tx.tally.sweep_cursor = Some(last);
    write_ledger(tx)?;
    Ok(Some(removed))
}

/// Step 3: delete one range of events. Returns the events removed, or None
/// when the target is reached.
fn retention_events(tx: &mut Tx<'_>, batch: i64) -> Result<Option<i64>> {
    let Some(through) = tx.tally.pending_through else {
        return Ok(None);
    };
    if tx.tally.sweep_cursor.is_some() {
        return Err(Error::Conflict("the delivery sweep is not complete"));
    }
    let low = tx.tally.through_seq + 1;
    let high = (tx.tally.through_seq + batch).min(through);
    let total: i64 = tx
        .sql
        .prepare_cached("SELECT delivery_total FROM durable_journal_events WHERE seq=?1")
        .map_err(storage)?
        .query_row([high], |r| r.get(0))
        .map_err(storage)?;
    let removed = tx
        .sql
        .prepare_cached("DELETE FROM durable_journal_events WHERE seq BETWEEN ?1 AND ?2")
        .map_err(storage)?
        .execute(params![low, high])
        .map_err(storage)?;
    let removed = i64::try_from(removed).map_err(|_| Error::Storage)?;
    if removed != high - low + 1 {
        return tx.poison(Error::Storage);
    }
    tx.tally.pending_removed -= total - tx.tally.through_total;
    tx.tally.through_seq = high;
    tx.tally.through_total = total;
    if high == through {
        tx.tally.pending_through = None;
        tx.tally.pending_removed = 0;
    }
    write_ledger(tx)?;
    Ok(Some(removed))
}

impl crate::Durable {
    /// Remove every event and delivery at or below `through_seq`, in small
    /// batches, each its own transaction on the worker and never grouped
    /// with intents. `batch` bounds the recipient keys swept, and the
    /// events deleted, per job.
    pub async fn retain_journal(&self, through_seq: i64, batch: usize) -> Result<RetentionReport> {
        if batch == 0 || batch > 4096 {
            return Err(Error::Invalid("retention batch"));
        }
        let span = i64::try_from(batch).map_err(|_| Error::Invalid("retention batch"))?;
        let start = self
            .write_solo(move |tx| retention_start(tx, through_seq))
            .await?;
        let mut report = RetentionReport {
            jobs: 1,
            cost: start.cost,
            ..RetentionReport::default()
        };
        loop {
            let done = self
                .write_solo(move |tx| retention_sweep(tx, batch))
                .await?;
            report.jobs += 1;
            report.cost = report.cost + done.cost;
            match done.value {
                Some(removed) => report.deliveries_removed += removed,
                None => break,
            }
        }
        loop {
            let done = self
                .write_solo(move |tx| retention_events(tx, span))
                .await?;
            report.jobs += 1;
            report.cost = report.cost + done.cost;
            match done.value {
                Some(removed) => report.events_removed += removed,
                None => break,
            }
        }
        Ok(report)
    }
}

impl Reads<'_> {
    /// The recipient's entries after `after_seq`, in sequence order: a
    /// primary-key range scan joined to the events.
    pub fn journal_after(
        &self,
        recipient: PrincipalKey,
        after_seq: i64,
        limit: usize,
    ) -> Result<Vec<JournalRecord>> {
        after(self.sql, recipient.key, after_seq, limit)
    }
}
