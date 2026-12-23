use super::*;
use connect_protocol::{
    events::{EventSource, JournalData, JournalEvent},
    membership::MemberView,
    ContextDelivery, ContextDeliveryDestination, ContextDeliveryLifecycle, ContextDeliveryPhase,
    ContextDeliveryProblem, ContextDeliveryPurpose,
};

impl Rows {
    fn view(&self, id: &str) -> Result<ContextDelivery> {
        if let Some(receipt) = self.sessions.get(id) {
            return Ok(receipt.view.clone());
        }
        let r = self.by_id.get(id).ok_or_else(Error::storage)?;
        let t = &r.seed.target;
        let p = self
            .by_id
            .get(r.seed.parent.as_deref().unwrap_or(id))
            .ok_or_else(Error::storage)?;
        let phase = if r.seed.parent.is_some() {
            ContextDeliveryPhase::Update
        } else if t.initialization {
            ContextDeliveryPhase::Initialization
        } else {
            ContextDeliveryPhase::PostCreation
        };
        let problem = match r.problem.as_deref() {
            None => None,
            Some("rejected") => Some(ContextDeliveryProblem::Rejected),
            Some("incomplete") => Some(ContextDeliveryProblem::Incomplete),
            Some("unknown") => Some(ContextDeliveryProblem::Unknown),
            Some("truncated") => Some(ContextDeliveryProblem::Truncated),
            _ => return Err(Error::storage()),
        };
        Ok(ContextDelivery {
            id: id.into(),
            session_id: Some(t.session.clone()),
            provider: "vapi".into(),
            watermark: r.seed.watermark,
            state: r.state().into(),
            provider_ref: r.reference.clone(),
            created_at: r.at,
            updated_at: r.updated,
            destination: Some(ContextDeliveryDestination {
                connection_id: t.connection.clone(),
                generation: t.generation,
                purpose: ContextDeliveryPurpose::PublicSession,
            }),
            problem,
            lifecycle: Some(ContextDeliveryLifecycle {
                phase,
                parent_delivery_id: r.seed.parent.clone(),
                creation_admitted: r.creating.is_some(),
                creation_confirmed: p.created.is_some(),
                export_admitted: r.exporting.is_some() || t.initialization && r.creating.is_some(),
                delivery_confirmed: r.delivered,
                cleanup_admitted: Some(p.ending.is_some()),
                cleanup_uncertain: Some(p.end_unknown),
                closed: p.closed,
            }),
        })
    }
}
// Rank the legacy and message context streams first. New preparations
// remember only their position relative to that merged stream.
pub(crate) fn contexts(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    before: i64,
    limit: u32,
) -> Result<(u64, i64, Vec<(i64, ContextDelivery)>)> {
    let Some(index) = installed(c) else {
        return Ok((0, before, vec![]));
    };
    let member = crate::audience::member(c, &actor.identity_id, cid, true)?;
    let rows = index.0.read().map_err(err)?;
    let boundary = before - rows.anchors.before(before);
    let mut total = 0;
    let mut list = Vec::new();
    let key = (
        cid.to_string(),
        member.participant_id,
        member.membership_epoch,
    );
    for (owner, entries) in rows.contexts.get(&key).into_iter().flatten() {
        if !actor.permits_recipient(owner) {
            continue;
        }
        total += entries.len() as u64;
        let cutoff = if before == 0 { i64::MAX } else { before };
        for (rank, id) in entries.range(..cutoff).rev().take(limit as usize) {
            list.push((*rank, rows.view(id)?));
        }
    }
    list.sort_by_key(|v| std::cmp::Reverse(v.0));
    list.truncate(limit as usize);
    Ok((total, boundary, list))
}
pub(crate) fn merge(
    c: &Connection,
    base: &mut Vec<(i64, ContextDelivery)>,
    other: Vec<(i64, ContextDelivery)>,
) -> Result<()> {
    let Some(index) = installed(c) else {
        return Ok(());
    };
    let rows = index.0.read().map_err(err)?;
    for (rank, _) in base.iter_mut() {
        *rank = rows.anchors.lift(*rank).ok_or_else(Error::storage)?;
    }
    base.extend(other);
    base.sort_by_key(|v| std::cmp::Reverse(v.0));
    Ok(())
}
/// How many ranked receipts existed when this journal entry was written.
/// Commit order fixes the answer, live and after every recovery.
pub(crate) fn ranked_before(c: &Connection, sequence: i64) -> Result<i64> {
    let index = installed(c).ok_or_else(Error::storage)?;
    let own = {
        let rows = index.0.read().map_err(err)?;
        rows.anchors.before_entry(sequence)
    };
    super::prior_context_end(c)?
        .checked_add(crate::messages::journal::providers::contexts_before(
            c, sequence,
        )?)
        .and_then(|n| n.checked_add(own))
        .ok_or_else(Error::storage)
}
/// The journal entry that created the receipt at this merged rank. Imported
/// receipts precede the journal.
pub(crate) fn ranked_entry(c: &Connection, rank: i64) -> Result<i64> {
    let Some(index) = installed(c) else {
        return Ok(0);
    };
    let below = {
        let rows = index.0.read().map_err(err)?;
        if let Some(entry) = rows.anchors.entry(rank) {
            return Ok(entry);
        }
        rank - rows.anchors.before(rank)
    };
    if let Some(entry) = crate::messages::journal::providers::context_entry(c, below)? {
        return Ok(entry);
    }
    Ok(if below <= super::prior_context_end(c)? {
        0
    } else {
        i64::MAX
    })
}

pub(crate) fn event(
    c: &Connection,
    actor: &Actor,
    member: &MemberView,
    seq: i64,
) -> Result<Option<JournalEvent>> {
    if !actor.permits("context_view") || !member.active || member.identity_id != actor.identity_id {
        return Ok(None);
    }
    let index = installed(c).ok_or_else(Error::storage)?;
    let rows = index.0.read().map_err(err)?;
    let (id, version, at) = rows.notices.get(&seq).ok_or_else(Error::storage)?;
    let r = rows.by_id.get(id).ok_or_else(Error::storage)?;
    let t = &r.seed.target;
    if t.conversation != member.conversation_id
        || !actor.permits_recipient(&t.owner)
        || !t.audience.iter().any(|(i, p, e)| {
            i == &member.identity_id && p == &member.participant_id && *e == member.membership_epoch
        })
    {
        return Ok(None);
    }
    let bytes = serde_json::to_vec(&(
        "assistant-context/v1",
        seq,
        id,
        &member.participant_id,
        member.membership_epoch,
    ))
    .map_err(err)?;
    Ok(Some(JournalEvent {
        event_id: format!("evt_{}", hex::encode(Sha256::digest(bytes))),
        cursor: String::new(),
        source: EventSource {
            kind: "connect-assistant-context".into(),
            correlation_id: id.clone(),
        },
        conversation_id: t.conversation.clone(),
        session_id: Some(t.session.clone()),
        connection_id: None,
        participant_id: None,
        operation_id: None,
        kind: "context_delivery".into(),
        revision: *version,
        observed_at: *at,
        audience: vec![connect_protocol::messages::MessageRecipient {
            participant_id: member.participant_id.clone(),
            membership_epoch: member.membership_epoch,
        }],
        data: JournalData::Changed {
            resource_kind: Some("context_delivery".into()),
            resource_id: Some(id.clone()),
        },
    }))
}
