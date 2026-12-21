//! ORCH-MEMBER history grants. The request emits one journal effect. Only
//! the correlated commit of that group may publish the captured epochs.
use super::*;
use connect_orchestration::{
    typed::{
        participant_history_share::{
            self as chart, Event, GuardValues, ParticipantHistoryShare as Status,
        },
        Refusal,
    },
    Effect,
};

#[derive(Clone, Copy)]
enum Intent {
    Grant,
    Revoke,
}

pub(super) fn matches_grant(active: &Share, withdrawn: &Share) -> bool {
    active.revoked.is_none()
        && withdrawn
            .revoked
            .as_ref()
            .is_some_and(|actor| !actor.is_empty())
        && active.id == withdrawn.id
        && active.owner == withdrawn.owner
        && active.created == withdrawn.created
        && active.provenance == withdrawn.provenance
        && active.targets == withdrawn.targets
        && active.sources == withdrawn.sources
        && active.versions == withdrawn.versions
}

fn route(d: &Decision) -> Result<Option<Intent>> {
    if d.result.is_err() {
        return Ok(None);
    }
    let kind = match &d.request.change {
        MembershipAction::ShareHistory { .. } => Intent::Grant,
        MembershipAction::RevokeHistoryShare { .. } => Intent::Revoke,
        _ if d.delta.share.is_none() => return Ok(None),
        _ => return Err(Error::storage()),
    };
    let share = d.delta.share.as_ref().ok_or_else(Error::storage)?;
    let Ok(MembershipOutcome::Sharing {
        sharing_id,
        conversation_id,
        revision,
        active,
        ..
    }) = &d.result
    else {
        return Err(Error::storage());
    };
    if sharing_id.is_empty()
        || *sharing_id != share.id
        || *conversation_id != d.request.conversation_id
        || d.request.expected_revision.checked_add(1) != Some(*revision)
        || *active != matches!(kind, Intent::Grant)
        || d.delta.member.is_some()
        || !d.delta.invites.is_empty()
    {
        return Err(Error::storage());
    }
    Ok(Some(kind))
}

fn exact_scope(d: &Decision, room: &Room, share: &Share, prior: Option<&Share>) -> bool {
    if d.addresses.iter().any(|a| {
        a.principal <= 0
            || !room
                .members
                .get(&a.identity)
                .is_some_and(|m| a.matches(&m.member))
    }) || d
        .addresses
        .windows(2)
        .any(|w| w[0].principal >= w[1].principal)
    {
        return false;
    }
    let issuer = match &d.origin {
        Some((pid, epoch)) => {
            d.authority == "member"
                && d.addresses.iter().any(|a| {
                    a.identity == d.issuer
                        && a.participant == *pid
                        && a.epoch == *epoch
                        && a.principal == d.principal
                })
        }
        None => {
            d.authority == "administrator"
                && matches!(
                    d.request.change,
                    MembershipAction::RevokeHistoryShare { .. }
                )
        }
    };
    if !issuer {
        return false;
    }
    match &d.request.change {
        MembershipAction::ShareHistory {
            resources,
            participants,
            provenance,
        } => {
            share.owner == d.issuer
                && share.revoked.is_none()
                && share.created == d.at
                && share.provenance == *provenance
                && !participants.is_empty()
                && !resources.is_empty()
                && share.targets.len() == participants.len()
                && share
                    .targets
                    .iter()
                    .zip(participants)
                    .all(|(a, p)| a.participant == *p && d.addresses.contains(a))
                && valid_versions(share)
                && share.sources.starts_with(resources)
                && share.sources[resources.len()..]
                    .iter()
                    .all(|s| s.kind == ContentKind::Record)
                && share.sources.len()
                    <= resources.len()
                        + resources
                            .iter()
                            .filter(|r| r.kind == ContentKind::Session)
                            .count()
                            * if room.parent.as_ref().is_some_and(|p| p.journal) {
                                1
                            } else {
                                64
                            }
                && share
                    .sources
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    == share.sources.len()
        }
        MembershipAction::RevokeHistoryShare { sharing_id } => {
            *sharing_id == share.id
                && share.revoked.as_ref() == Some(&d.issuer)
                && prior.is_some_and(|old| matches_grant(old, share))
        }
        _ => false,
    }
}

fn select(
    intent: Intent,
    prior: Status,
    expected: u64,
    current_revision: u64,
    authorized: bool,
    scope: bool,
) -> Result<chart::State> {
    let state = chart::State {
        participant_history_share: prior,
    };
    let guards = GuardValues {
        fact_current_authority: authorized,
        event_revision: Some(expected),
        fact_revision: Some(current_revision),
        fact_share_scope: scope,
        ..Default::default()
    };
    let (event, effect) = match intent {
        Intent::Grant => (
            Event::MembershipShareHistory,
            Effect::JournalGrantExactHistoryShare,
        ),
        Intent::Revoke => (
            Event::MembershipRevokeHistoryShare,
            Effect::JournalRevokeExactHistoryShare,
        ),
    };
    let (next, row) = chart::step(state, event, &guards).map_err(|e| match e {
        Refusal::GuardRejected("currentAuthority" | "shareScope") => Error::forbidden(),
        Refusal::GuardRejected("currentRevision") | Refusal::OutOfState => conflict(),
        _ => Error::storage(),
    })?;
    if row.effects != [effect] || next.participant_history_share != prior {
        return Err(Error::storage());
    }
    Ok(next)
}

fn applied(state: chart::State, intent: Intent, correlated: bool, seq: i64) -> Result<()> {
    let (event, expected) = match intent {
        Intent::Grant => (Event::MembershipHistoryGranted, Status::Active),
        Intent::Revoke => (Event::MembershipHistoryRevoked, Status::Revoked),
    };
    let guards = GuardValues {
        event_custody_matches_fact_custody: correlated,
        event_applied_witness: seq > 0,
        ..Default::default()
    };
    let (next, row) = chart::step(state, event, &guards).map_err(storage)?;
    if next.participant_history_share != expected || !row.effects.is_empty() {
        return Err(Error::storage());
    }
    Ok(())
}

pub(super) struct Admission {
    state: chart::State,
    intent: Intent,
    seal: [u8; 32],
    operation: String,
}
impl Admission {
    pub(super) fn commit(self, env: &Envelope, seq: i64) -> Result<()> {
        applied(
            self.state,
            self.intent,
            self.seal == env.seal && self.operation == env.decision.request.operation_id,
            seq,
        )
    }
}
fn prepare(
    state: &State,
    env: &Envelope,
    fact: &Fact,
    intent: Intent,
    current: bool,
    closed: Option<u64>,
) -> Result<Admission> {
    let d = &env.decision;
    let share = d.delta.share.as_ref().ok_or_else(Error::storage)?;
    let room = state
        .rooms
        .get(&d.request.conversation_id)
        .ok_or_else(Error::storage)?;
    let info = room.parent.as_ref().ok_or_else(Error::storage)?;
    if info.key != d.conversation
        || info.tenant != d.tenant_id
        || !member_rule::correlated(d, fact)
        || ((info.closed || closed.is_some()) && matches!(intent, Intent::Grant))
    {
        return Err(Error::storage());
    }
    let mut revision = info
        .revision
        .checked_add(room.advances)
        .ok_or_else(Error::storage)?;
    if let Some(at) = closed {
        revision = crate::session_media::closed_revision(revision, at)?;
    }
    let prior = room.share_record(&share.id).ok();
    let status = match prior {
        None => Status::Absent,
        Some(s) if s.revoked.is_none() => Status::Active,
        Some(_) => Status::Revoked,
    };
    let state = select(
        intent,
        status,
        d.request.expected_revision,
        revision,
        current,
        exact_scope(d, room, share, prior),
    )?;
    Ok(Admission {
        state,
        intent,
        seal: env.seal,
        operation: d.request.operation_id.clone(),
    })
}
pub(super) fn admit(
    c: &Connection,
    index: &Index,
    actor: &Actor,
    env: &Envelope,
    fact: &Fact,
    current: bool,
) -> Result<Option<Admission>> {
    let d = &env.decision;
    let Some(intent) = route(d)? else {
        return Ok(None);
    };
    let closed = match crate::session_media::conversation_close(c, &d.request.conversation_id)? {
        Some(crate::RuntimeConversationClose::Closed { revision, .. }) => Some(revision),
        _ => None,
    };
    let current = current
        && actor.identity_id == d.issuer
        && actor.permits(d.request.required_scope())
        && d.resources.iter().all(|id| actor.permits_recipient(id))
        && (matches!(intent, Intent::Grant)
            || d.delta
                .share
                .as_ref()
                .is_some_and(|s| s.owner == actor.identity_id || actor.permits("admin")));
    let state = index.0.read().map_err(storage)?;
    prepare(&state, env, fact, intent, current, closed).map(Some)
}

pub(super) fn restore(
    entry: &Entry,
    env: &Envelope,
    state: &State,
    writer: &Durable,
    identities: &crate::identity::directory::Directory,
    closed: Option<u64>,
) -> Result<()> {
    // member_rule::restore has already verified the installation seal. The
    // preceding room, target epochs and actor binding must also match.
    let d = &env.decision;
    let Some(intent) = route(d)? else {
        return Ok(());
    };
    let issuer = identities.get(&d.issuer).map_err(storage)?;
    let bound = issuer.keys == Some((d.tenant, d.principal)) && issuer.tenant_id == d.tenant_id;
    let admission = prepare(state, env, &entry.fact, intent, bound, closed).map_err(storage)?;
    for binding in &d.addresses {
        let person = identities.get(&binding.identity).map_err(storage)?;
        if person.keys != Some((d.tenant, binding.principal)) || person.tenant_id != d.tenant_id {
            return Err(Error::storage());
        }
    }
    let room = state
        .rooms
        .get(&d.request.conversation_id)
        .ok_or_else(Error::storage)?;
    let addressed: std::collections::HashSet<_> =
        d.addresses.iter().map(|a| a.identity.as_str()).collect();
    if addressed.len() != d.addresses.len() {
        return Err(Error::storage());
    }
    for m in room.members.values().filter(|m| m.member.active) {
        if !addressed.contains(m.member.identity_id.as_str())
            && !identities
                .get(&m.member.identity_id)
                .map_err(storage)?
                .revoked
        {
            return Err(Error::storage());
        }
    }
    if let MembershipAction::ShareHistory { resources, .. } = &d.request.change {
        // An expanded Record must belong to an explicitly shared Session.
        // The current Record generation may already have been erased.
        let share = d.delta.share.as_ref().ok_or_else(Error::storage)?;
        if share.sources.len() > resources.len() && room.parent.as_ref().is_some_and(|v| v.journal)
        {
            let mut records = std::collections::BTreeSet::new();
            for s in resources.iter().filter(|s| s.kind == ContentKind::Session) {
                records.insert(crate::records::objects::terminal_uuid(
                    writer,
                    &crate::records::RecordScope {
                        tenant_id: d.tenant_id.clone(),
                        conversation_id: d.request.conversation_id.clone(),
                        session_id: s.id.clone(),
                    },
                )?);
            }
            if share.sources[resources.len()..]
                .iter()
                .any(|s| !records.contains(&s.id))
            {
                return Err(Error::storage());
            }
        }
    }
    admission.commit(env, entry.seq)
}

#[cfg(test)]
mod tests;
