use super::*;
use connect_protocol::events::{EventSource, JournalData, JournalEvent};

/// A local append captures the last external message number. Its rank in
/// the combined stream is independent of timestamps and future appends.
pub(crate) fn maximum(c: &Connection, old: i64) -> Result<i64> {
    let Some(index) = index(c) else {
        return Ok(old);
    };
    let s = index.0.read().map_err(storage)?;
    old.checked_add(s.anchors.len() as i64)
        .ok_or_else(Error::storage)
}
pub(crate) fn legacy_cursor(c: &Connection, rank: i64, encode: bool) -> Result<i64> {
    let Some(index) = index(c) else {
        return Ok(rank);
    };
    let s = index.0.read().map_err(storage)?;
    if encode {
        return rank
            .checked_add(s.anchors.partition_point(|a| *a < rank) as i64)
            .ok_or_else(Error::storage);
    }
    let mut lo = 0;
    let mut hi = s.anchors.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if s.anchors[mid] + (mid as i64) < rank {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(rank - lo as i64)
}

pub(crate) fn history(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    q: &HistoryQuery,
    after: i64,
    limit: usize,
) -> Result<Vec<(i64, String)>> {
    use std::ops::Bound::{Excluded, Unbounded};
    let Some(index) = index(c) else {
        return Ok(Vec::new());
    };
    let member = audience::member(c, &actor.identity_id, cid, true)?;
    let s = index.0.read().map_err(storage)?;
    let Some(rows) = s.history.get(cid) else {
        return Ok(Vec::new());
    };
    let mut result = Vec::new();
    for (&rank, v) in rows.range((Excluded(after), Unbounded)) {
        if q.since.is_some_and(|t| v.at < t)
            || q.until.is_some_and(|t| v.at > t)
            || (!v.recipients.iter().any(|m| m.matches(&member))
                && !crate::membership::journal::shared(
                    c,
                    &member,
                    ContentKind::Message,
                    v.message.as_deref().ok_or_else(Error::storage)?,
                )?)
            || !actor.permits_recipient(&v.actor.identity)
        {
            continue;
        }
        result.push((rank, v.message.clone().ok_or_else(Error::storage)?));
        if result.len() == limit {
            break;
        }
    }
    Ok(result)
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
    let index = index(c).ok_or_else(Error::storage)?;
    let v = index
        .0
        .read()
        .map_err(storage)?
        .public
        .get(&seq)
        .cloned()
        .ok_or_else(Error::storage)?;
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
            let (delivery, read) = index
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
