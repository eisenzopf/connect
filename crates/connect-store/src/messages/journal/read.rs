use super::*;
use connect_protocol::events::{EventSource, JournalData, JournalEvent};

/// Cursors count all messages. Only the requested room's sealed prefix
/// can contribute old rows to a page, even if other rooms have later rows.
pub(crate) struct HistoryBounds {
    pub maximum: i64,
    pub prefix_after: Option<i64>,
}

impl State {
    pub(super) fn history_bounds(&self, cid: &str, after: i64) -> Result<HistoryBounds> {
        let maximum = self
            .historical_high
            .checked_add(self.anchors.len() as i64)
            .ok_or_else(Error::storage)?;
        let prefix_after = self.historical_rooms.get(cid).and_then(|rows| {
            let (&high, _) = rows.last_key_value()?;
            // Undo the interleaving of local sends at each external anchor.
            let mut lo = 0;
            let mut hi = self.anchors.len();
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if self.anchors[mid] + (mid as i64) < after {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let external = after - lo as i64;
            (external < high).then_some(external)
        });
        Ok(HistoryBounds {
            maximum,
            prefix_after,
        })
    }
}

pub(crate) fn history_bounds(c: &Connection, cid: &str, after: i64) -> Result<HistoryBounds> {
    if let Some(index) = index(c) {
        return index.0.read().map_err(storage)?.history_bounds(cid, after);
    }
    let maximum = c
        .query_row("SELECT COALESCE(MAX(sequence),0) FROM messages", [], |r| {
            r.get(0)
        })
        .map_err(storage)?;
    Ok(HistoryBounds {
        maximum,
        prefix_after: Some(after),
    })
}

/// The caller has checked the current audience. Never pass a new name miss
/// through to the retired table, or materialize a body to obtain its rank.
pub(crate) fn since_rank(c: &Connection, cid: &str, id: &str) -> Result<i64> {
    if let Some(index) = index(c) {
        let s = index.0.read().map_err(storage)?;
        if let Some((rank, change)) = s.messages.get(id) {
            if change.cid()? != cid {
                return Err(Error::forbidden());
            }
            return Ok(*rank);
        }
        let item = s
            .historical
            .get(id)
            .filter(|item| item.value.conversation_id == cid)
            .ok_or_else(Error::forbidden)?;
        return s.legacy_rank(item.sequence);
    }
    let external = c
        .query_row(
            "SELECT sequence FROM messages WHERE id=?1 AND conversation_id=?2",
            [id, cid],
            |r| r.get(0),
        )
        .map_err(|_| Error::forbidden())?;
    Ok(external)
}

pub(crate) fn legacy_rank(c: &Connection, rank: i64) -> Result<i64> {
    let Some(index) = index(c) else {
        return Ok(rank);
    };
    let s = index.0.read().map_err(storage)?;
    s.legacy_rank(rank)
}

impl State {
    fn legacy_rank(&self, sequence: i64) -> Result<i64> {
        sequence
            .checked_add(self.anchors.partition_point(|a| *a < sequence) as i64)
            .ok_or_else(Error::storage)
    }
}

/// Return None only for the standalone SQL reader. The mounted reader
/// merges both ordered sources before applying the page limit. A stale
/// epoch or a revoked share must never consume a slot or advance a cursor.
pub(crate) fn history(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    q: &HistoryQuery,
    after: i64,
    prefix_after: Option<i64>,
    limit: usize,
) -> Result<Option<Vec<(i64, String)>>> {
    use std::ops::Bound::{Excluded, Unbounded};
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let member = audience::member(c, &actor.identity_id, cid, true)?;
    let s = index.0.read().map_err(storage)?;
    let mut current = s
        .history
        .get(cid)
        .into_iter()
        .flat_map(|rows| rows.range((Excluded(after), Unbounded)))
        .peekable();
    let mut imported = prefix_after
        .zip(s.historical_rooms.get(cid))
        .into_iter()
        .flat_map(|(start, rows)| rows.range((Excluded(start), Unbounded)));
    let mut next_import = || {
        imported
            .next()
            .map(|(&sequence, id)| s.legacy_rank(sequence).map(|rank| (rank, id)))
            .transpose()
    };
    let mut next = next_import()?;
    let mut result = Vec::new();
    while result.len() < limit {
        let (rank, id, sender, at, original) = if let Some((rank, id)) =
            next.filter(|(rank, _)| current.peek().is_none_or(|(local, _)| rank < *local))
        {
            let prior = s.historical.get(id).ok_or_else(Error::storage)?;
            next = next_import()?;
            (
                rank,
                id,
                &prior.value.sender,
                prior.value.accepted_at,
                prior.matches(&member),
            )
        } else if let Some((&rank, v)) = current.next() {
            (
                rank,
                v.message.as_ref().ok_or_else(Error::storage)?,
                &v.actor.identity,
                Some(v.at),
                v.recipients.iter().any(|m| m.matches(&member)),
            )
        } else {
            break;
        };
        if q.since.is_some_and(|t| at.is_none_or(|a| a < t))
            || q.until.is_some_and(|t| at.is_none_or(|a| a > t))
            || !actor.permits_recipient(sender)
            || (!original
                && !crate::membership::journal::shared(c, &member, ContentKind::Message, id)?)
        {
            continue;
        }
        result.push((rank, id.clone()));
    }
    Ok(Some(result))
}
pub(crate) fn preference(c: &Connection, member: &MemberView) -> Result<Option<(bool, bool)>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let flags = index.0.read().map_err(storage)?.flags(&appearance(member));
    Ok(Some(flags))
}

pub(crate) fn receipt_page(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    message: &str,
    after: i64,
    limit: u32,
    resource: &str,
) -> Result<Option<ReceiptPage>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let mut receipts = Vec::new();
    let mut last = None;
    let mut bytes = 0;
    let source = {
        let s = index.0.read().map_err(storage)?;
        let Some((_, source)) = s.messages.get(message) else {
            return Ok(None);
        };
        source.clone()
    };
    if source.cid()? != cid {
        return Err(Error::forbidden());
    }
    let roster = crate::membership::journal::active(c, cid)?.ok_or_else(Error::storage)?;
    let live: HashMap<_, _> = roster.into_iter().map(|(m, p)| (p, m)).collect();
    let ranks = index.0.read().map_err(storage)?;
    let mut full = false;
    for (i, m) in source.recipients.iter().enumerate() {
        let pos = (i + 1) as i64;
        if pos <= after
            || m.identity == source.actor.identity
            || (source.actor.identity != actor.identity_id && actor.identity_id != m.identity)
            || !actor.permits_recipient(&m.identity)
            || !live.get(&m.principal).is_some_and(|a| m.matches(a))
        {
            continue;
        }
        let Some(item) = ranks.visible_native(RecipientReceipt {
            conversation_id: cid.into(),
            message_id: message.into(),
            participant_id: m.participant.clone(),
            membership_epoch: m.epoch,
            channel: "native".into(),
            delivery_id: m.participant.clone(),
            state: DeliveryState::Queued,
            provenance: "journal".into(),
            observed_at: source.at,
        }) else {
            continue;
        };
        bytes += serde_json::to_vec(&item).map_err(storage)?.len();
        if bytes > connect_protocol::MAX_PAGE_BYTES {
            full = true;
            break;
        }
        receipts.push(item);
        last = Some(pos);
        if receipts.len() >= limit as usize {
            break;
        }
    }
    if !full && receipts.len() < limit as usize {
        for (i, intent) in source.jobs.iter().enumerate() {
            let pos = (source.recipients.len() + i + 1) as i64;
            if pos <= after {
                continue;
            }
            let job = ranks
                .routes
                .jobs
                .get(&intent.id)
                .ok_or_else(Error::storage)?;
            let m = &job.target;
            if (source.actor.identity != actor.identity_id && actor.identity_id != m.identity)
                || !actor.permits_recipient(&m.identity)
                || !live.get(&m.principal).is_some_and(|a| m.matches(a))
            {
                continue;
            }
            let Some(value) = ranks.visible_channel(job.receipt()) else {
                continue;
            };
            bytes += serde_json::to_vec(&value).map_err(storage)?.len();
            if bytes > connect_protocol::MAX_PAGE_BYTES {
                break;
            }
            receipts.push(value);
            last = Some(pos);
            if receipts.len() >= limit as usize {
                break;
            }
        }
    }
    drop(ranks);
    let next = last
        .map(|position| crate::cursor::encode(c, &actor.identity_id, resource, position))
        .transpose()?;
    Ok(Some(ReceiptPage { receipts, next }))
}

pub(crate) fn event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
    subject: i64,
) -> Result<Option<JournalEvent>> {
    if !actor.permits("history") || actor.identity_id != member.identity_id || !member.active {
        return Ok(None);
    }
    let v = published(c, seq)?;
    project_event(c, actor, member, seq, subject, &v)
}

fn published(c: &Connection, seq: i64) -> Result<Arc<Change>> {
    let index = index(c).ok_or_else(Error::storage)?;
    let state = index.0.read().map_err(storage)?;
    state.public.get(&seq).cloned().ok_or_else(Error::storage)
}

/// Receipts the reader may not see take no page slot, so one read passes over
/// at most this many of them from each stream before it returns.
pub(crate) const HIDDEN_RECEIPT_SCAN: usize = 256;

#[derive(Default)]
pub(crate) struct InboxPositions {
    /// Each position in order, and whether it is a receipt hidden from the reader.
    pub positions: Vec<(i64, bool)>,
    /// The scan bound ended the read; later positions were not looked at.
    pub stopped: bool,
}

/// Merge positions before materializing bodies. Never scan other principals'
/// deliveries, including for a principal with no messages.
pub(crate) fn inbox_positions(
    c: &Connection,
    actor: &Actor,
    after: i64,
    limit: usize,
) -> Result<InboxPositions> {
    actor.require("inbox")?;
    let candidates: Vec<i64> = {
        let index = index(c).ok_or_else(Error::storage)?;
        let state = index.0.read().map_err(storage)?;
        let Some(positions) = state.addressed.get(&actor.identity_id) else {
            return Ok(InboxPositions::default());
        };
        let start = positions.partition_point(|&seq| seq <= after);
        positions[start..]
            .iter()
            .take(limit + HIDDEN_RECEIPT_SCAN)
            .copied()
            .collect()
    };
    let mut found = InboxPositions::default();
    let (mut slots, mut hidden) = (0, 0);
    for seq in candidates {
        let receipt = matches!(
            published(c, seq)?.operation,
            Operation::MessageReceipt { .. }
        );
        let skip = receipt && inbox_event(c, actor, seq)?.is_none();
        found.positions.push((seq, skip));
        if skip {
            hidden += 1;
        } else {
            slots += 1;
        }
        if slots == limit {
            break;
        }
        if hidden == HIDDEN_RECEIPT_SCAN {
            found.stopped = true;
            break;
        }
    }
    Ok(found)
}

pub(crate) fn inbox_event(
    c: &Connection,
    actor: &Actor,
    seq: i64,
) -> Result<Option<connect_protocol::Event>> {
    actor.require("inbox")?;
    let v = published(c, seq)?;
    let member = match audience::member(c, &actor.identity_id, v.cid()?, true) {
        Ok(member) => member,
        Err(e) if e.code == "forbidden" => return Ok(None),
        Err(e) => return Err(e),
    };
    let Some(event) = project_event(c, actor, &member, seq, v.kind(), &v)? else {
        return Ok(None);
    };
    let (message, receipt) = match event.data {
        JournalData::Message(m) => (Some(m), None),
        JournalData::Receipt(r) => (None, Some(r)),
        _ => return Err(Error::storage()),
    };
    Ok(Some(connect_protocol::Event {
        id: event.event_id,
        kind: event.kind,
        conversation_id: event.conversation_id,
        message,
        receipt,
        cursor: String::new(),
        call: None,
        session: None,
        artifact: None,
    }))
}

fn project_event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
    subject: i64,
    v: &Change,
) -> Result<Option<JournalEvent>> {
    let cid = v.cid()?;
    if subject != v.kind()
        || cid != member.conversation_id
        || !v.recipients.iter().any(|r| r.matches(member))
        || !actor.permits_recipient(&v.actor.identity)
    {
        return Ok(None);
    }
    let (kind, data, revision) = match &v.operation {
        Operation::Send { .. } => {
            let id = v.message.as_deref().ok_or_else(Error::storage)?;
            if !audience::visible(c, actor, cid, ContentKind::Message, id)? {
                return Ok(None);
            }
            (
                match &v.operation {
                    _ if v.transcript.is_some() => "voice_transcript",
                    Operation::Send { message, .. } if v.observation.is_some() => &message.label,
                    _ => "message",
                },
                JournalData::Message(super::super::project(c, actor, cid, id, None, None)?),
                1,
            )
        }
        Operation::MessageReceipt { message_id, .. } => {
            if reports::current(c, cid, &v.actor)?.is_none()
                || !audience::visible(c, actor, cid, ContentKind::Message, message_id)?
            {
                return Ok(None);
            }
            let (delivery, read) = index(c)
                .ok_or_else(Error::storage)?
                .0
                .read()
                .map_err(storage)?
                .flags(&(v.actor.participant.clone(), v.actor.epoch));
            let fact = v.acknowledgement()?;
            let is_read = fact.state == DeliveryState::Read;
            if !(if is_read { read } else { delivery }) {
                return Ok(None);
            }
            (
                "message_receipt",
                JournalData::Receipt(fact),
                if is_read { 5 } else { 4 },
            )
        }
        _ => return Err(Error::storage()),
    };
    let name = serde_json::to_vec(&(
        "message-journal/v1",
        cid,
        seq,
        &member.participant_id,
        member.membership_epoch,
    ))
    .map_err(storage)?;
    let event_id = match v.message.as_deref() {
        Some(id) => event_name(cid, id, &member.participant_id, member.membership_epoch)?,
        None => format!("evt_{}", hex::encode(Sha256::digest(name))),
    };
    Ok(Some(JournalEvent {
        source: EventSource {
            kind: "connect-message".into(),
            correlation_id: event_id.clone(),
        },
        event_id,
        cursor: String::new(),
        conversation_id: cid.into(),
        session_id: v
            .transcript
            .as_ref()
            .map(|t| t.session.clone())
            .or_else(|| v.observation.as_ref().map(|o| o.session.clone())),
        connection_id: v.transcript.as_ref().map(|t| t.candidate.clone()),
        participant_id: Some(v.actor.participant.clone()),
        operation_id: if actor.identity_id == v.actor.identity
            && v.task.is_none()
            && v.reply.is_none()
            && v.settlement.is_none()
            && v.incoming.is_none()
            && v.transcript.is_none()
            && v.observation.is_none()
            && v.native_record.is_none()
        {
            Some(v.id()?.to_owned())
        } else {
            None
        },
        kind: kind.into(),
        revision,
        observed_at: v.at,
        audience: vec![MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        }],
        data,
    }))
}
