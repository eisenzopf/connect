//! Rebuild a frozen provider selection at one installation cursor. Every
//! offered message must still address both the caller and the route epoch.
use super::*;
use connect_protocol::{ContextDelivery, ContextView};
pub(crate) fn selection(
    store: &Store,
    c: &Connection,
    actor: &Actor,
    cid: &str,
    delegate: &Actor,
    through: Option<u64>,
) -> Result<ContextView> {
    crate::context::view_for_scope_at(
        store,
        c,
        actor,
        cid,
        1000,
        Some(&delegate.identity_id),
        Some(delegate),
        through,
    )
}

/// Which private transcripts one context may read beside the public messages.
#[derive(Clone, Copy)]
pub(crate) enum PrivateSource {
    /// A provider or task view, or a reader that is not a person.
    Excluded,
    /// The provider context of a private consultation. The listeners are its
    /// two people. It reads this consultation and every earlier one of exactly
    /// these two, while each of them may still read it.
    Consultation,
    /// A person reads what was addressed to their own current appearance.
    Own,
}

// Return only source IDs while holding the message index. Projecting
// attachments or checking a grant may itself need the same index.
pub(crate) fn context_messages(
    c: &Connection,
    actor: &Actor,
    delegate: Option<&Actor>,
    owner: &MemberView,
    listeners: &[MemberView],
    private: PrivateSource,
    first: i64,
    last: i64,
    limit: usize,
) -> Result<(u64, Vec<(u64, String, String)>)> {
    let i = index(c).ok_or_else(Error::storage)?;
    let grants = crate::membership::journal::index(c)
        .ok_or_else(Error::storage)?
        .message_grants(&owner.conversation_id, listeners)?;
    let s = i.0.read().map_err(storage)?;
    let (mut total, mut seqs) = s
        .positions
        .context(actor, delegate, owner, listeners, first, last, limit)?;
    let voice = match private {
        PrivateSource::Excluded => None,
        // An entry is addressed to its original two appearances only, so one
        // that both listeners share names no third person.
        PrivateSource::Consultation if listeners.len() == 2 => Some(&s.private_positions),
        PrivateSource::Own if delegate.is_none() && listeners.is_empty() => {
            Some(&s.private_positions)
        }
        PrivateSource::Consultation | PrivateSource::Own => return Err(Error::forbidden()),
    };
    if let Some(index) = voice {
        let (count, voice) =
            index.context(actor, delegate, owner, listeners, first, last, limit)?;
        total = total.checked_add(count).ok_or_else(Error::storage)?;
        seqs.extend(voice);
        seqs.sort_unstable_by(|a, b| b.cmp(a));
        seqs.truncate(limit);
    }
    // The actor already received the original. A listener may instead
    // receive a later explicit history grant, which has no notice addressed
    // to the actor. Re-evaluate that grant on every memory read so a revoke
    // invalidates derived model content without retiring the live source.
    let mut candidates = Vec::with_capacity(seqs.len());
    for (id, viewers) in grants {
        let Some((_, source)) = s.messages.get(&id) else {
            continue;
        };
        if source.cid()? != owner.conversation_id
            || source.transcript.as_ref().is_some_and(|t| {
                !(matches!(private, PrivateSource::Consultation) && t.same_people(listeners))
            })
            || source.observation.is_some()
            || !source.recipients.iter().any(|a| a.matches(owner))
            || !actor.permits_recipient(&source.actor.identity)
            || delegate.is_some_and(|d| !d.permits_recipient(&source.actor.identity))
        {
            continue;
        }
        let mut needed = false;
        let all_visible = listeners.iter().all(|listener| {
            if source.recipients.iter().any(|a| a.matches(listener)) {
                return true;
            }
            needed = true;
            viewers.contains(&appearance(listener))
        });
        if !needed || !all_visible {
            continue;
        }
        let rank = *s.context.get(&id).ok_or_else(Error::storage)?;
        let seq = rank
            .checked_sub(source.ordinary_anchor.unwrap_or(0))
            .ok_or_else(Error::storage)?;
        if (first..=last).contains(&seq) {
            total = total.checked_add(1).ok_or_else(Error::storage)?;
            candidates.push((rank as u64, id, source.event_kind().to_owned()));
        }
    }
    for seq in seqs {
        let v = s.public.get(&seq).ok_or_else(Error::storage)?;
        let id = v.message.clone().ok_or_else(Error::storage)?;
        let rank = *s.context.get(&id).ok_or_else(Error::storage)?;
        candidates.push((rank as u64, id, v.event_kind().to_owned()));
    }
    candidates.sort_unstable_by_key(|v| std::cmp::Reverse(v.0));
    candidates.truncate(limit);
    Ok((total, candidates))
}

pub(crate) fn task_message_rank(
    c: &Connection,
    member: &MemberView,
    event: &str,
    id: &str,
) -> Result<Option<u64>> {
    if event_name(
        &member.conversation_id,
        id,
        &member.participant_id,
        member.membership_epoch,
    )? != event
    {
        return Ok(None);
    }
    let i = index(c).ok_or_else(Error::storage)?;
    let s = i.0.read().map_err(storage)?;
    let Some((_, v)) = s.messages.get(id) else {
        return Err(Error::forbidden());
    };
    if v.transcript.is_some()
        || v.cid()? != member.conversation_id
        || !v.recipients.iter().any(|a| a.matches(member))
    {
        return Err(Error::forbidden());
    }
    Ok(Some(*s.context.get(id).ok_or_else(Error::storage)? as u64))
}

pub(crate) fn contexts(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    before: i64,
    limit: u32,
) -> Result<(u64, i64, Vec<(i64, ContextDelivery)>)> {
    let Some(i) = index(c) else {
        return Ok((0, before, vec![]));
    };
    let owner = audience::member(c, &actor.identity_id, cid, true)?;
    let s = i.0.read().map_err(storage)?;
    let scope = (cid.to_owned(), owner.participant_id, owner.membership_epoch);
    let mut list = Vec::new();
    let boundary = before - s.routes.anchors.before(before);
    let Some(entries) = s.routes.contexts.get(&scope) else {
        return Ok((0, boundary, list));
    };
    for (rank, id) in entries
        .iter()
        .rev()
        .filter(|(r, _)| before == 0 || *r < before)
        .take(limit as usize)
    {
        let j = s.routes.jobs.get(id).ok_or_else(Error::storage)?;
        let claim = j.claim.as_ref().ok_or_else(Error::storage)?;
        list.push((
            *rank,
            ContextDelivery {
                id: format!("provider-job:{id}"),
                session_id: None,
                provider: j.connector.clone(),
                watermark: claim.watermark,
                state: match j.state.as_str() {
                    "sending" => "pending",
                    "completed" | "delivered" => "delivered",
                    "cancelled" | "failed" => "failed",
                    _ => "uncertain",
                }
                .into(),
                provider_ref: j.external.clone(),
                created_at: claim.at,
                updated_at: j.updated,
                destination: None,
                problem: None,
                lifecycle: None,
            },
        ));
    }
    Ok((entries.len() as u64, boundary, list))
}
pub(crate) fn merge_contexts(
    c: &Connection,
    rows: &mut Vec<(i64, ContextDelivery)>,
    new: Vec<(i64, ContextDelivery)>,
) -> Result<()> {
    let Some(i) = index(c) else { return Ok(()) };
    let s = i.0.read().map_err(storage)?;
    for (rank, _) in rows.iter_mut() {
        *rank = s.routes.anchors.lift(*rank).ok_or_else(Error::storage)?;
    }
    rows.extend(new);
    rows.sort_by_key(|item| std::cmp::Reverse(item.0));
    Ok(())
}

pub(crate) fn context_count(c: &Connection) -> Result<i64> {
    let Some(i) = index(c) else { return Ok(0) };
    let s = i.0.read().map_err(storage)?;
    Ok(s.routes.anchors.len())
}
/// How many provider contexts one journal entry follows.
pub(crate) fn contexts_before(c: &Connection, sequence: i64) -> Result<i64> {
    let i = index(c).ok_or_else(Error::storage)?;
    let s = i.0.read().map_err(storage)?;
    Ok(s.routes.anchors.before_entry(sequence))
}
/// The journal entry that claimed the provider context at this rank.
pub(crate) fn context_entry(c: &Connection, rank: i64) -> Result<Option<i64>> {
    let i = index(c).ok_or_else(Error::storage)?;
    let s = i.0.read().map_err(storage)?;
    Ok(s.routes.anchors.entry(rank))
}
