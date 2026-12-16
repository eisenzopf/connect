//! The only writer of the journal: `durable_journal_periods`,
//! `durable_tenant_period_totals`, and each period's
//! `durable_journal_events_p<N>` and `durable_journal_deliveries_p<N>`.
//!
//! # Layout: clustered by sequence
//!
//! A fact is one event row, keyed by `seq`, plus one index entry
//! `(conversation_k, seq)`, then one multi-row INSERT of its delivery rows
//! into `deliveries (seq, recipient_k, recipient_epoch)`, `WITHOUT ROWID`
//! with `PRIMARY KEY (seq, recipient_k)`. Sequences are dense and assigned
//! by this writer, so every insert is at the right edge of its b-tree: all
//! of a fact's delivery rows land together on the same page or pages, and
//! a fact costs page writes per event, not per recipient. The v2 layout
//! (`PRIMARY KEY (recipient_k, seq)`) wrote one leaf per recipient;
//! `tests/pages.rs` measures both.
//!
//! Recipient checks (membership epoch, resource revision, provenance) run in
//! Rust before the write, against the [`Basis`] the caller decided on.
//! Events and deliveries are never updated.
//!
//! # Reads
//!
//! Live delivery is pushed from memory and never reads this table. A
//! recipient catching up names its conversations (from the live owner, or
//! the activation load); for each, the read range-scans events by
//! `(conversation_k, seq > cursor)` and point-checks `(seq, recipient_k)`.
//!
//! # Retention: periods dropped whole
//!
//! Journal rows live in per-period tables. [`crate::Durable::close_period`]
//! closes the current period and opens the next: it records the period's
//! last sequence, delivery total and operation key, and writes each
//! tenant's totals for the period once (one row per tenant that had
//! operations or deliveries in it). There is no timer: the service calls it
//! on its retention schedule. [`crate::Durable::drop_period`] drops the
//! oldest closed period's two tables whole; nothing is deleted row by row.
//!
//! # Counters
//!
//! Every event carries `delivery_total`, the cumulative delivery count
//! through it. Sequences are dense and periods drop oldest first, so the
//! event count is `max(seq) - dropped_seq` and the delivery count is
//! `last delivery_total - dropped_total`: O(1), exact after every commit.
use crate::check::{self, now_ms, storage, to_i64};
use crate::codes::{EventKind, KeyKind, ResourceKind, SourceKind};
use crate::keys::{ConversationKey, Keys, OpKey, PrincipalKey, TenantKey};
use crate::operations::OperationLink;
use crate::worker::{Reads, State, Tally, Tx};
use crate::{blocks, Error, Result};
use rusqlite::types::Value;
use rusqlite::{params, Connection, OptionalExtension, Row};
use std::collections::HashMap;

/// Most entries one read returns.
pub const READ_LIMIT: usize = 1000;
/// Most recipients one event may have.
pub const MAX_RECIPIENTS: usize = 4096;
/// Most conversations one catch-up read names.
pub const MAX_READ_CONVERSATIONS: usize = 1024;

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
    /// The conversation's tenant, as the owner holds it (the owner loaded
    /// the conversation and is fenced by its revision). Not re-read here.
    pub tenant: TenantKey,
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
    /// The event's key, for [`crate::IdCodec::encode`].
    pub fn event(&self) -> crate::keys::EventKey {
        crate::keys::EventKey(self.seq)
    }
}

/// A journal period, as the catalog records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Period {
    pub period: i64,
    pub first_seq: i64,
    /// Set when the period closes.
    pub last_seq: Option<i64>,
    /// Highest `op_k` assigned when the period closed.
    pub last_op_k: Option<i64>,
    pub last_delivery_total: Option<i64>,
    pub dropped: bool,
}

/// What closing or dropping a period did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeriodReport {
    pub period: i64,
    pub events: i64,
    pub deliveries: i64,
    /// Per-tenant total rows written (close) or read (drop).
    pub tenant_rows: i64,
    pub cost: crate::Cost,
}

/// One tenant's live counts: the R5b per-tenant `consumed` terms.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TenantCounts {
    /// Rows in `durable_operations` for the tenant.
    pub operations: i64,
    /// Delivery rows of the tenant's events, in periods not dropped.
    pub deliveries: i64,
}

fn events_table(period: i64) -> String {
    format!("durable_journal_events_p{period}")
}

fn deliveries_table(period: i64) -> String {
    format!("durable_journal_deliveries_p{period}")
}

fn create_period_tables(c: &Connection, period: i64) -> Result<()> {
    let events = events_table(period);
    let deliveries = deliveries_table(period);
    // seq already uniquely identifies each row. Declaring the same range
    // index inline creates it in the table's schema pass. Old periods with
    // an explicit (conversation_k,seq) index remain readable unchanged.
    c.execute_batch(&format!(
        "CREATE TABLE {events} (
 seq INTEGER PRIMARY KEY,
 tenant_k INTEGER NOT NULL,
 conversation_k INTEGER NOT NULL,
 kind INTEGER NOT NULL,
 op_k INTEGER,
 resource_kind INTEGER NOT NULL,
 resource_k INTEGER NOT NULL,
 resource_revision INTEGER NOT NULL,
 source_kind INTEGER NOT NULL,
 correlation BLOB NOT NULL,
 body BLOB,
 observed_at INTEGER NOT NULL,
 delivery_total INTEGER NOT NULL,
 UNIQUE(conversation_k,seq)
);
CREATE TABLE {deliveries} (
 seq INTEGER NOT NULL,
 recipient_k INTEGER NOT NULL,
 recipient_epoch INTEGER NOT NULL,
 PRIMARY KEY(seq,recipient_k)
) WITHOUT ROWID;"
    ))
    .map_err(storage)
}

fn period_row(r: &Row<'_>) -> rusqlite::Result<Period> {
    Ok(Period {
        period: r.get(0)?,
        first_seq: r.get(1)?,
        last_seq: r.get(2)?,
        last_op_k: r.get(3)?,
        last_delivery_total: r.get(4)?,
        dropped: r.get::<_, Option<i64>>(5)?.is_some(),
    })
}

fn periods(c: &Connection) -> Result<Vec<Period>> {
    c.prepare_cached("SELECT period,first_seq,last_seq,last_op_k,last_delivery_total,dropped_at FROM durable_journal_periods ORDER BY period")
        .map_err(storage)?
        .query_map([], period_row)
        .map_err(storage)?
        .collect::<rusqlite::Result<_>>()
        .map_err(storage)
}

/// The catalog and counters at open: one read of the (small) period
/// catalog and one of the newest event. A fresh file gets period 1 here.
pub(crate) fn seed(
    c: &Connection,
    keys: &mut Keys,
    tally: &mut Tally,
    out: &mut Vec<Period>,
    transition: Option<&crate::TransitionJournal>,
) -> Result<()> {
    let mut found = periods(c)?;
    if found.iter().all(|p| p.last_seq.is_some()) {
        // No open period (fresh file): open period 1 in its own transaction.
        let next = found.last().map_or(1, |p| p.period + 1);
        let first = found.last().and_then(|p| p.last_seq).unwrap_or(0) + 1;
        c.execute_batch("BEGIN IMMEDIATE").map_err(storage)?;
        let opened = create_period_tables(c, next).and_then(|()| {
            c.execute(
                "INSERT INTO durable_journal_periods(period,first_seq,opened_at) VALUES(?1,?2,?3)",
                params![next, first, now_ms()],
            )
            .map(|_| ())
            .map_err(storage)
        });
        match opened.and_then(|()| crate::transition_capacity::installation_lease(transition, None))
        {
            Ok(_installation) => c.execute_batch("COMMIT").map_err(storage)?,
            Err(error) => {
                let _ = c.execute_batch("ROLLBACK");
                return Err(error);
            }
        }
        found = periods(c)?;
    }
    let current = *found.last().ok_or(Error::Storage)?;
    if current.last_seq.is_some() {
        return Err(Error::Storage);
    }
    let closed = found.iter().rev().find(|p| p.last_seq.is_some()).copied();
    let dropped = found.iter().rev().find(|p| p.dropped).copied();
    let newest: Option<(i64, i64)> = c
        .query_row(
            &format!(
                "SELECT seq,delivery_total FROM {} ORDER BY seq DESC LIMIT 1",
                events_table(current.period)
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(storage)?;
    let before = closed.map_or((0, 0), |p| {
        (p.last_seq.unwrap_or(0), p.last_delivery_total.unwrap_or(0))
    });
    let (seq, total) = newest.unwrap_or(before);
    keys.seq = seq.max(current.first_seq - 1);
    tally.last_delivery_total = total;
    tally.period = current.period;
    tally.closed_op_k = closed.and_then(|p| p.last_op_k).unwrap_or(0);
    tally.dropped_seq = dropped.and_then(|p| p.last_seq).unwrap_or(0);
    tally.dropped_total = dropped.and_then(|p| p.last_delivery_total).unwrap_or(0);
    *out = found;
    Ok(())
}

/// Per-tenant counts at open: the closed periods' totals rows (operations
/// for every closed period, deliveries for those not dropped), plus a scan
/// of the current period only, minus each tenant's purged operations.
pub(crate) fn rebuild_tenants(
    c: &Connection,
    tally: &Tally,
    accepts: HashMap<i64, i64>,
    expired: HashMap<i64, i64>,
    periods: &[Period],
) -> Result<(HashMap<i64, TenantCounts>, HashMap<i64, TenantCounts>)> {
    let mut counts: HashMap<i64, TenantCounts> = HashMap::new();
    let mut current: HashMap<i64, TenantCounts> = HashMap::new();
    let dropped: Vec<i64> = periods
        .iter()
        .filter(|p| p.dropped)
        .map(|p| p.period)
        .collect();
    let mut statement = c
        .prepare("SELECT period,tenant_k,operations,deliveries FROM durable_tenant_period_totals")
        .map_err(storage)?;
    let rows = statement
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
            ))
        })
        .map_err(storage)?;
    for row in rows {
        let (period, tenant, operations, deliveries) = row.map_err(storage)?;
        let entry = counts.entry(tenant).or_default();
        entry.operations += operations;
        if !dropped.contains(&period) {
            entry.deliveries += deliveries;
        }
    }
    for (tenant, accepted) in accepts {
        counts.entry(tenant).or_default().operations += accepted;
        current.entry(tenant).or_default().operations += accepted;
    }
    for (tenant, deliveries) in tenant_deliveries(c, tally.period)? {
        counts.entry(tenant).or_default().deliveries += deliveries;
        current.entry(tenant).or_default().deliveries += deliveries;
    }
    for (tenant, purged) in expired {
        counts.entry(tenant).or_default().operations -= purged;
    }
    counts.retain(|_, v| *v != TenantCounts::default());
    current.retain(|_, v| *v != TenantCounts::default());
    Ok((counts, current))
}

/// Delivery rows per tenant in one period: a scan of that period.
fn tenant_deliveries(c: &Connection, period: i64) -> Result<Vec<(i64, i64)>> {
    c.prepare(&format!(
        "SELECT e.tenant_k,count(*) FROM {} d JOIN {} e ON e.seq=d.seq GROUP BY e.tenant_k",
        deliveries_table(period),
        events_table(period)
    ))
    .map_err(storage)?
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
    .map_err(storage)?
    .collect::<rusqlite::Result<_>>()
    .map_err(storage)
}

/// Rules J1 to J6: every check before any statement. Returns the frozen
/// epoch per recipient (0 when it has no membership) and the correlation.
fn checked<'e>(event: &JournalEvent<'e>, keys: &Keys) -> Result<(Vec<i64>, &'e [u8], SourceKind)> {
    check::assigned(event.tenant.0, keys.tenant, "tenant key")?;
    blocks::reserved(
        keys,
        KeyKind::Conversation,
        event.conversation.0,
        "conversation key",
    )?;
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

fn deliveries_sql(period: i64, rows: usize) -> String {
    let mut sql = format!(
        "INSERT INTO {}(seq,recipient_k,recipient_epoch) VALUES ",
        deliveries_table(period)
    );
    for row in 0..rows {
        if row > 0 {
            sql.push(',');
        }
        sql.push_str("(?1,?,?)");
    }
    sql
}

impl Tx<'_> {
    /// Append one fact: every check, then one event INSERT and one
    /// multi-row delivery INSERT for the full audience, both at the right
    /// edge of their b-trees. Returns the event's sequence.
    pub fn append(&mut self, event: &JournalEvent<'_>) -> Result<i64> {
        let (epochs, correlation, source_kind) = checked(event, self.keys)?;
        let resource_bytes;
        let correlation = if correlation.is_empty() {
            resource_bytes = event.resource.key.to_be_bytes();
            &resource_bytes[..]
        } else {
            correlation
        };
        #[cfg(feature = "test-support")]
        let _journal_scope = crate::statement_probe::JournalScope::on(self.sql);
        let period = self.tally.period;
        let seq = self.keys.seq + 1;
        let fanout = i64::try_from(event.recipients.len()).map_err(|_| Error::Storage)?;
        let total = self.tally.last_delivery_total + fanout;
        self.sql
            .prepare_cached(&format!("INSERT INTO {}(seq,tenant_k,conversation_k,kind,op_k,resource_kind,resource_k,resource_revision,source_kind,correlation,body,observed_at,delivery_total) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)", events_table(period)))
            .map_err(storage)?
            .execute(params![
                seq,
                event.tenant.0,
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
        // Every delivery shares ?1. Even at MAX_RECIPIENTS this needs just
        // 8193 parameters, within the bundled SQLite variable limit.
        let mut values = Vec::with_capacity(1 + 2 * event.recipients.len());
        values.push(Value::Integer(seq));
        for (recipient, epoch) in event.recipients.iter().zip(epochs) {
            values.push(Value::Integer(recipient.recipient.key));
            values.push(Value::Integer(epoch));
        }
        let inserted = self
            .sql
            .prepare_cached(&deliveries_sql(period, event.recipients.len()))
            .and_then(|mut s| s.execute(rusqlite::params_from_iter(values)));
        if !matches!(inserted, Ok(n) if n == event.recipients.len()) {
            // The event row is already written. Roll the entire job back.
            return self.poison(Error::Storage);
        }
        self.keys.seq = seq;
        self.tally.last_delivery_total = total;
        self.tenant_add(event.tenant.0, 0, fanout);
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

/// The recipient's entries after `after` in the named conversations, in
/// sequence order: per live period whose range reaches past the cursor, per
/// conversation, one index range scan joined by a point check on the
/// delivery primary key.
pub(crate) fn after(
    invitations: &crate::session_invitees::Book,
    c: &Connection,
    periods: &[Period],
    recipient: i64,
    conversations: &[ConversationKey],
    after: i64,
    limit: usize,
) -> Result<Vec<JournalRecord>> {
    if conversations.len() > MAX_READ_CONVERSATIONS {
        return Err(Error::Invalid("too many conversations in one read"));
    }
    let limit = limit.min(READ_LIMIT);
    let bound = i64::try_from(limit).map_err(|_| Error::Invalid("limit"))?;
    let mut found: Vec<JournalRecord> = Vec::new();
    for period in periods.iter().filter(|p| !p.dropped) {
        if period.last_seq.is_some_and(|last| last <= after) {
            continue;
        }
        let sql = format!("SELECT e.seq,d.recipient_epoch,e.conversation_k,e.kind,e.op_k,e.resource_kind,e.resource_k,e.resource_revision,e.source_kind,e.correlation,e.body,e.observed_at FROM {} e JOIN {} d ON d.seq=e.seq AND d.recipient_k=?1 WHERE e.conversation_k=?2 AND e.seq>?3 ORDER BY e.seq LIMIT ?4", events_table(period.period), deliveries_table(period.period));
        let mut statement = c.prepare_cached(&sql).map_err(storage)?;
        for conversation in conversations {
            let rows = statement
                .query_map(params![recipient, conversation.0, after, bound], record)
                .map_err(storage)?;
            for row in rows {
                found.push(row.map_err(storage)?);
            }
        }
        if found.len() >= limit {
            break;
        }
    }
    let floor = periods
        .iter()
        .filter(|p| p.dropped)
        .filter_map(|p| p.last_seq)
        .max()
        .unwrap_or(0);
    for conversation in conversations {
        invitations.after(
            recipient,
            *conversation,
            after.max(floor),
            limit,
            &mut found,
        )?;
    }
    found.sort_unstable_by_key(|r| r.seq);
    found.truncate(limit);
    Ok(found)
}

impl State {
    fn period_transaction<R>(
        &mut self,
        body: impl FnOnce(&Connection, &Tally, &Keys) -> Result<R>,
    ) -> Result<R> {
        let c = &self.connection;
        c.execute_batch("BEGIN IMMEDIATE").map_err(storage)?;
        let result = body(c, &self.tally, &self.keys)
            .and_then(|value| self.installation_lease().map(|lease| (value, lease)));
        match result {
            Ok((value, _installation)) => match c.execute_batch("COMMIT") {
                Ok(()) => Ok(value),
                Err(_) => {
                    self.fenced |= !Self::rollback_proven(c, true);
                    Err(Error::Storage)
                }
            },
            Err(error) => {
                if !Self::rollback_proven(c, false) {
                    self.fenced = true;
                    return Err(Error::Storage);
                }
                Err(error)
            }
        }
    }

    /// Close the current period: record its bounds, write each tenant's
    /// totals for it once from the in-memory period counts (no scan, so
    /// the cost does not grow with the period), and open the next period's
    /// tables.
    pub(crate) fn close_period(&mut self) -> Result<PeriodReport> {
        let before = crate::meter::snapshot();
        let period = self.tally.period;
        let first = self
            .periods
            .last()
            .map(|p| p.first_seq)
            .ok_or(Error::Storage)?;
        let mut rows: Vec<(i64, (i64, i64))> = self
            .live
            .period
            .iter()
            .map(|(t, c)| (*t, (c.operations, c.deliveries)))
            .collect();
        rows.sort_unstable();
        let report = self.period_transaction(|c, tally, keys| {
            for (tenant, (operations, deliveries)) in &rows {
                c.prepare_cached("INSERT INTO durable_tenant_period_totals(period,tenant_k,operations,deliveries) VALUES(?1,?2,?3,?4)")
                    .map_err(storage)?
                    .execute(params![period, tenant, operations, deliveries])
                    .map_err(storage)?;
            }
            let changed = c
                .prepare_cached("UPDATE durable_journal_periods SET last_seq=?2,last_op_k=?3,last_delivery_total=?4,closed_at=?5 WHERE period=?1 AND last_seq IS NULL")
                .map_err(storage)?
                .execute(params![period, keys.seq, keys.op, tally.last_delivery_total, now_ms()])
                .map_err(storage)?;
            if changed != 1 {
                return Err(Error::Storage);
            }
            create_period_tables(c, period + 1)?;
            c.prepare_cached(
                "INSERT INTO durable_journal_periods(period,first_seq,opened_at) VALUES(?1,?2,?3)",
            )
            .map_err(storage)?
            .execute(params![period + 1, keys.seq + 1, now_ms()])
            .map_err(storage)?;
            Ok(PeriodReport {
                period,
                events: keys.seq - (first - 1),
                deliveries: rows.iter().map(|(_, (_, d))| d).sum(),
                tenant_rows: i64::try_from(rows.len()).map_err(|_| Error::Storage)?,
                cost: crate::Cost::default(),
            })
        })?;
        self.tally.period = period + 1;
        self.tally.closed_op_k = self.keys.op;
        self.live.period.clear();
        // The catalog in memory follows the two catalog writes; no re-read.
        if let Some(closed) = self.periods.last_mut() {
            closed.last_seq = Some(self.keys.seq);
            closed.last_op_k = Some(self.keys.op);
            closed.last_delivery_total = Some(self.tally.last_delivery_total);
        }
        self.periods.push(Period {
            period: period + 1,
            first_seq: self.keys.seq + 1,
            last_seq: None,
            last_op_k: None,
            last_delivery_total: None,
            dropped: false,
        });
        self.publish();
        Ok(PeriodReport {
            cost: crate::meter::since(before),
            ..report
        })
    }

    /// Drop the oldest closed period that is not dropped yet: its two
    /// tables go whole. The counters and the tenants' delivery counts move
    /// by the period's recorded totals.
    pub(crate) fn drop_period(&mut self, period: i64) -> Result<PeriodReport> {
        let before = crate::meter::snapshot();
        let index = self
            .periods
            .iter()
            .position(|p| !p.dropped)
            .ok_or(Error::NotFound)?;
        let oldest = self.periods[index];
        if oldest.period != period {
            return Err(Error::Conflict("periods are dropped oldest first"));
        }
        let (Some(last_seq), Some(last_total)) = (oldest.last_seq, oldest.last_delivery_total)
        else {
            return Err(Error::Conflict("the current period cannot be dropped"));
        };
        let previous_total = self.tally.dropped_total;
        let previous_seq = self.tally.dropped_seq;
        let tenants = self.period_transaction(|c, _, _| {
            let tenants: Vec<(i64, i64)> = c
                .prepare_cached(
                    "SELECT tenant_k,deliveries FROM durable_tenant_period_totals WHERE period=?1",
                )
                .map_err(storage)?
                .query_map([period], |r| Ok((r.get(0)?, r.get(1)?)))
                .map_err(storage)?
                .collect::<rusqlite::Result<_>>()
                .map_err(storage)?;
            c.execute_batch(&format!(
                "DROP TABLE {}; DROP TABLE {};",
                deliveries_table(period),
                events_table(period)
            ))
            .map_err(storage)?;
            let changed = c.prepare_cached("UPDATE durable_journal_periods SET dropped_at=?2 WHERE period=?1 AND dropped_at IS NULL")
                .map_err(storage)?
                .execute(params![period, now_ms()])
                .map_err(storage)?;
            if changed != 1 { return Err(Error::Storage); }
            Ok(tenants)
        })?;
        for (tenant, deliveries) in &tenants {
            let entry = self.live.tenants.entry(*tenant).or_default();
            entry.deliveries -= deliveries;
            if *entry == TenantCounts::default() {
                self.live.tenants.remove(tenant);
            }
        }
        self.tally.dropped_seq = last_seq;
        self.tally.dropped_total = last_total;
        // As at close, reflect the single committed catalog write.
        self.periods[index].dropped = true;
        self.publish();
        Ok(PeriodReport {
            period,
            events: last_seq - previous_seq,
            deliveries: last_total - previous_total,
            tenant_rows: i64::try_from(tenants.len()).map_err(|_| Error::Storage)?,
            cost: crate::meter::since(before),
        })
    }
}

impl crate::Durable {
    /// Close the current journal period and open the next. Writes each
    /// tenant's totals for the closed period once. Its own transaction on
    /// the worker, never grouped with intents. A coarse retention-schedule
    /// call (for example daily), never per-request work: it scans the
    /// period's rows once. No timer calls it; the service does, or the
    /// writer itself at [`crate::Config::period_rows`].
    pub async fn close_period(&self) -> Result<PeriodReport> {
        self.other(|state| state.close_period()).await
    }

    /// Drop the oldest closed period's tables whole.
    pub async fn drop_period(&self, period: i64) -> Result<PeriodReport> {
        self.other(move |state| state.drop_period(period)).await
    }

    /// The period catalog.
    pub async fn periods(&self) -> Result<Vec<Period>> {
        self.other(|state| Ok(state.periods.clone())).await
    }
}

impl Reads<'_> {
    /// The recipient's entries after `after_seq` in the named conversations
    /// (from the live owner or the activation load), in sequence order.
    pub fn journal_after(
        &self,
        recipient: PrincipalKey,
        conversations: &[ConversationKey],
        after_seq: i64,
        limit: usize,
    ) -> Result<Vec<JournalRecord>> {
        after(
            &self.moves.ok_or(Error::Storage)?.invitations,
            self.sql,
            self.periods,
            recipient.key,
            conversations,
            after_seq,
            limit,
        )
    }
}
