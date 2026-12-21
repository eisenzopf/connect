//! TX-013 / YAML-006..011. The group writer reserves the receipt and all
//! addressed deliveries before admission. Only a correlated committed first
//! fact permits publication of the proposed appearance and its notifications.
use super::{
    conflict, index, storage, Decision, Entry, Fact, MembershipAction, MembershipOutcome, Phase,
    State as Grants, SUBJECT_MEMBERSHIP,
};
use connect_orchestration::{
    typed::{
        participant_membership::{
            self as chart, Event, GuardValues, ParticipantMembership as Membership, State,
        },
        Refusal,
    },
    Effect,
};
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use sha2::{Digest, Sha256};

/// Bind each public command to its own completion. Sharing the intermediate
/// "changing" state does not let an add receipt settle a removal.
#[derive(Clone, Copy)]
struct Route {
    request: Event,
    applied: Event,
    active: bool,
}

fn route(d: &Decision) -> Result<Option<Route>> {
    // A durable refusal is an idempotency receipt, never an applied mutation.
    if d.result.is_err() {
        if d.delta.member.is_some()
            || !d.addresses.is_empty()
            || d.delta.share.is_some()
            || !d.delta.invites.is_empty()
        {
            return Err(Error::storage());
        }
        return Ok(None);
    }
    if !matches!(
        d.request.change,
        MembershipAction::Add { .. }
            | MembershipAction::UpdateRole { .. }
            | MembershipAction::Remove { .. }
    ) {
        return Ok(None);
    }
    let Ok(MembershipOutcome::Participant {
        participant: m,
        revision,
        ..
    }) = &d.result
    else {
        return Err(Error::storage());
    };
    let change = d.delta.member.as_ref().ok_or_else(Error::storage)?;
    let (request, applied) = match &d.request.change {
        MembershipAction::Add {
            identity_id,
            kind,
            role,
        } if m.active
            && m.identity_id == *identity_id
            && m.kind == *kind
            && m.role == *role
            && change.joined == d.at =>
        {
            (
                Event::ConversationParticipantAdd,
                Event::MembershipAddApplied,
            )
        }
        MembershipAction::UpdateRole {
            participant_id,
            role,
        } if m.active && m.participant_id == *participant_id && m.role == *role => (
            Event::ConversationParticipantUpdate,
            Event::MembershipUpdateApplied,
        ),
        MembershipAction::Remove {
            participant_id,
            reason,
        } if !m.active && m.participant_id == *participant_id && m.removal_reason == *reason => (
            Event::ConversationParticipantRemove,
            Event::MembershipRemoveApplied,
        ),
        _ => return Err(Error::storage()),
    };
    if d.delta.share.is_some()
        || m != &change.member
        || m.conversation_id != d.request.conversation_id
        || m.membership_epoch == 0
        || m.participant_id.is_empty()
        || d.request.expected_revision.checked_add(1) != Some(*revision)
        || change.removed != (!m.active).then_some(d.at)
        || (m.active && m.removal_reason.is_some())
        || d.addresses
            .iter()
            .any(|a| a.identity == m.identity_id && !a.matches(m))
        || d.addresses.iter().any(|a| a.matches(m)) != m.active
    {
        return Err(Error::storage());
    }
    Ok(Some(Route {
        request,
        applied,
        active: m.active,
    }))
}

fn snapshot(state: &Grants, d: &Decision) -> Result<(Membership, u64)> {
    let room = state
        .rooms
        .get(&d.request.conversation_id)
        .ok_or_else(Error::storage)?;
    let info = room.parent.as_ref().ok_or_else(Error::storage)?;
    if info.key != d.conversation
        || info.tenant != d.tenant_id
        || (info.closed && !matches!(d.request.change, MembershipAction::Remove { .. }))
    {
        return Err(Error::storage());
    }
    let next = d.delta.member.as_ref().ok_or_else(Error::storage)?;
    let m = &next.member;
    let prior = match room.members.get(&m.identity_id) {
        None if m.membership_epoch == 1 && !state.participants.contains_key(&m.participant_id) => {
            Membership::Absent
        }
        Some(old) if old.member.participant_id == m.participant_id && old.member.kind == m.kind => {
            if old.member.active {
                if old.member.membership_epoch != m.membership_epoch
                    || old.joined != next.joined
                    || (!m.active && old.member.role != m.role)
                {
                    return Err(Error::storage());
                }
                Membership::Active
            } else if old.member.membership_epoch.checked_add(1) == Some(m.membership_epoch) {
                Membership::Removed
            } else {
                return Err(Error::storage());
            }
        }
        _ => return Err(Error::storage()),
    };
    Ok((
        prior,
        info.revision
            .checked_add(room.advances)
            .ok_or_else(Error::storage)?,
    ))
}

fn select(
    route: Route,
    prior: Membership,
    expected: u64,
    revision: u64,
    current: bool,
    reserved: bool,
) -> Result<State> {
    let state = State {
        participant_membership: prior,
        ..Default::default()
    };
    let guards = GuardValues {
        fact_current_authority: current,
        event_revision: Some(expected),
        fact_revision: Some(revision),
        fact_reserved_capacity: reserved,
        ..Default::default()
    };
    let (state, row) = chart::step(state, route.request, &guards).map_err(|why| match why {
        Refusal::GuardRejected("currentAuthority") => Error::forbidden(),
        Refusal::GuardRejected("finiteCapacity") => {
            Error::new("capacity-exceeded", "No reserved membership capacity")
        }
        Refusal::GuardRejected("currentRevision") | Refusal::OutOfState => conflict(),
        _ => Error::storage(),
    })?;
    if state.participant_membership != Membership::Changing
        || row.effects != [Effect::JournalChangeMembership]
    {
        return Err(Error::storage());
    }
    Ok(state)
}

fn settle(state: State, route: Route, correlated: bool, seq: i64) -> Result<()> {
    let guards = GuardValues {
        event_custody_matches_fact_custody: correlated,
        event_applied_witness: seq > 0,
        ..Default::default()
    };
    let (next, row) = chart::step(state, route.applied, &guards).map_err(storage)?;
    let expected = if route.active {
        Membership::Active
    } else {
        Membership::Removed
    };
    if next.participant_membership != expected || row.effects != [Effect::NotifyMembershipFact] {
        return Err(Error::storage());
    }
    Ok(())
}

/// The original signed body covers the participant, epoch, role, request,
/// issuer, recipients and result. No second decode or database read is needed.
pub(crate) struct Proposal {
    decision: Box<Decision>,
    route: Route,
    body: [u8; 32],
}

pub(super) fn correlated(d: &Decision, f: &Fact) -> bool {
    let Phase::Immediate {
        mutation_id,
        digest,
    } = &f.phase
    else {
        return false;
    };
    let mut expected = [0; 32];
    f.subject_kind == SUBJECT_MEMBERSHIP
        && f.session_k.is_none()
        && f.tenant_k == d.tenant
        && d.tenant > 0
        && f.actor_k == d.principal
        && d.principal > 0
        && f.conversation_k == Some(d.conversation)
        && d.conversation > 0
        && !mutation_id.is_empty()
        && mutation_id == &d.request.operation_id
        && f.subject_k == super::session_address(d.tenant, d.principal, mutation_id)
        && d.at.checked_mul(1000) == Some(f.occurred_ms)
        && hex::decode_to_slice(&d.digest, &mut expected).is_ok()
        && expected == *digest
        && f.revision.is_some()
        && f.revision
            == i64::try_from(d.request.expected_revision)
                .ok()
                .and_then(|r| r.checked_add(1))
        && d.addresses
            .iter()
            .map(super::Address::delivery)
            .eq(f.deliveries.iter().cloned())
}

pub(super) fn prepare(fact: &Fact, decision: Decision) -> Result<Option<Proposal>> {
    let Some(route) = route(&decision)? else {
        return Ok(None);
    };
    if !correlated(&decision, fact) {
        return Err(Error::storage());
    }
    Ok(Some(Proposal {
        decision: Box::new(decision),
        route,
        body: Sha256::digest(&fact.body).into(),
    }))
}

pub(crate) struct Changing {
    proposal: Proposal,
    state: State,
}

pub(crate) fn admit(
    proposal: Option<Proposal>,
    c: &Connection,
    current: bool,
    reserved: bool,
) -> Result<Option<Changing>> {
    let Some(proposal) = proposal else {
        return Ok(None);
    };
    let d = &proposal.decision;
    let grants = index(c).ok_or_else(Error::storage)?;
    let (prior, mut revision) = {
        let state = grants.0.read().map_err(storage)?;
        snapshot(&state, d)?
    };
    // Explicit close has a separate owner. It advances the public revision
    // once and permits withdrawals, while idle closure is in the room index.
    if let Some(close) = crate::session_media::conversation_close(c, &d.request.conversation_id)? {
        if proposal.route.request != Event::ConversationParticipantRemove {
            return Err(conflict());
        }
        if let crate::RuntimeConversationClose::Closed { revision: at, .. } = close {
            revision = crate::session_media::closed_revision(revision, at)?;
        }
    }
    let state = select(
        proposal.route,
        prior,
        d.request.expected_revision,
        revision,
        current,
        reserved,
    )?;
    Ok(Some(Changing { proposal, state }))
}

impl Changing {
    pub(crate) fn commit(self, group: &[Fact], seq: i64) -> Result<()> {
        let original = self.proposal;
        let same = group.first().is_some_and(|fact| {
            correlated(&original.decision, fact)
                && <[u8; 32]>::from(Sha256::digest(&fact.body)) == original.body
        });
        settle(self.state, original.route, same, seq)
    }
}

/// Replay the admission against the preceding appearance and revision.
/// A valid seal proves the issuer's historical authority, never that this
/// command was legal in the reconstructed state. A committed addressed
/// append is the original reservation evidence, independent of today's limits.
pub(super) fn restore(
    entry: &Entry,
    env: &super::Envelope,
    grants: &Grants,
    writer: &super::Durable,
    identities: &crate::identity::directory::Directory,
    closed_at: Option<u64>,
) -> Result<()> {
    let decision = &env.decision;
    if env.seal != decision.seal(writer)? {
        return Err(Error::storage());
    }
    let Some(route) = route(decision)? else {
        return Ok(());
    };
    let (prior, mut revision) = snapshot(grants, decision)?;
    if let Some(at) = closed_at {
        if route.request != Event::ConversationParticipantRemove {
            return Err(Error::storage());
        }
        revision = crate::session_media::closed_revision(revision, at)?;
    }
    let issuer = identities.get(&decision.issuer).map_err(storage)?;
    let bound = issuer.keys == Some((decision.tenant, decision.principal))
        && issuer.tenant_id == decision.tenant_id;
    // A removal reserves an application receipt even when nobody remains
    // to receive a delivery. Reconstruct survivors at this journal position.
    // Revocations are folded as appearance withdrawals in the same ordering,
    // so today's credential state must not erase an earlier recipient.
    if route.request == Event::ConversationParticipantRemove {
        let room = grants
            .rooms
            .get(&decision.request.conversation_id)
            .ok_or_else(Error::storage)?;
        let withdrawn = &decision
            .delta
            .member
            .as_ref()
            .ok_or_else(Error::storage)?
            .member;
        let remaining = room
            .members
            .values()
            .filter(|a| a.member.active && a.member.identity_id != withdrawn.identity_id)
            .count();
        if decision.addresses.len() != remaining
            || decision
                .addresses
                .windows(2)
                .any(|a| a[0].principal >= a[1].principal)
        {
            return Err(Error::storage());
        }
        for address in &decision.addresses {
            let member = room
                .members
                .get(&address.identity)
                .ok_or_else(Error::storage)?;
            let person = identities.get(&address.identity).map_err(storage)?;
            if address.identity == withdrawn.identity_id
                || !address.matches(&member.member)
                || person.keys != Some((decision.tenant, address.principal))
                || person.tenant_id != decision.tenant_id
            {
                return Err(Error::storage());
            }
        }
    }
    let reserved = entry.seq > 0
        && (route.request == Event::ConversationParticipantRemove
            || !entry.fact.deliveries.is_empty())
        && entry.fact.deliveries.len() <= connect_durable::session_journal::MAX_DELIVERIES;
    let changing = select(
        route,
        prior,
        decision.request.expected_revision,
        revision,
        bound,
        reserved,
    )
    .map_err(storage)?;
    settle(
        changing,
        route,
        correlated(decision, &entry.fact),
        entry.seq,
    )
}

#[cfg(test)]
mod tests;
