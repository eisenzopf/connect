//! TX-013 / YAML-006..011 and YAML-140. The group writer reserves the receipt and all
//! addressed deliveries before admission. Only a correlated committed first
//! fact permits publication of the proposed appearance and its notifications.
//! Every invitation the same decision moves is in [`invitation_rule`].
use super::{
    conflict, index, invitation_rule, storage, Decision, Entry, Fact, MembershipAction,
    MembershipOutcome, Phase, Room, State as Grants, SUBJECT_MEMBERSHIP,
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
    effect: Effect,
    applied: Event,
    active: bool,
}

/// Departures stay available after the conversation closed.
fn departs(change: &MembershipAction) -> bool {
    matches!(
        change,
        MembershipAction::Remove { .. } | MembershipAction::Leave {}
    )
}

/// The appearance this decision changes. A join is returned here for its
/// appearance checks, but the invitation row moves both regions in one step.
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
            | MembershipAction::Leave {}
            | MembershipAction::Join { .. }
    ) {
        if d.delta.member.is_some() {
            return Err(Error::storage());
        }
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
    let (request, effect, applied) = match &d.request.change {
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
                Effect::JournalChangeMembership,
                Event::MembershipAddApplied,
            )
        }
        MembershipAction::Join { .. }
            if m.active && m.identity_id == d.issuer && change.joined == d.at =>
        {
            (
                Event::MembershipJoin,
                Effect::JournalJoinMembershipInvitation,
                Event::MembershipJoinApplied,
            )
        }
        MembershipAction::Leave {}
            if !m.active && m.identity_id == d.issuer && m.removal_reason.is_none() =>
        {
            (
                Event::MembershipLeave,
                Effect::JournalLeaveMembership,
                Event::MembershipRemoveApplied,
            )
        }
        MembershipAction::UpdateRole {
            participant_id,
            role,
        } if m.active && m.participant_id == *participant_id && m.role == *role => (
            Event::ConversationParticipantUpdate,
            Effect::JournalChangeMembership,
            Event::MembershipUpdateApplied,
        ),
        MembershipAction::Remove {
            participant_id,
            reason,
        } if !m.active && m.participant_id == *participant_id && m.removal_reason == *reason => (
            Event::ConversationParticipantRemove,
            Effect::JournalChangeMembership,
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
        effect,
        applied,
        active: m.active,
    }))
}

/// The exact room this decision names and its revision before the decision.
fn parent<'a>(state: &'a Grants, d: &Decision) -> Result<(&'a Room, u64)> {
    let room = state
        .rooms
        .get(&d.request.conversation_id)
        .ok_or_else(Error::storage)?;
    let info = room.parent.as_ref().ok_or_else(Error::storage)?;
    if info.key != d.conversation
        || info.tenant != d.tenant_id
        || (info.closed && !departs(&d.request.change))
    {
        return Err(Error::storage());
    }
    let revision = info
        .revision
        .checked_add(room.advances)
        .ok_or_else(Error::storage)?;
    Ok((room, revision))
}

/// The changed appearance's state before the decision.
fn prior(state: &Grants, room: &Room, d: &Decision) -> Result<Membership> {
    let next = d.delta.member.as_ref().ok_or_else(Error::storage)?;
    let m = &next.member;
    Ok(match room.members.get(&m.identity_id) {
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
    })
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
    if state.participant_membership != Membership::Changing || row.effects != [route.effect] {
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
    route: Option<Route>,
    invitations: Vec<invitation_rule::Move>,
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
    let route = route(&decision)?;
    let invitations = invitation_rule::route(&decision)?;
    if route.is_none() && invitations.is_empty() {
        return Ok(None);
    }
    if !correlated(&decision, fact) {
        return Err(Error::storage());
    }
    Ok(Some(Proposal {
        decision: Box::new(decision),
        route,
        invitations,
        body: Sha256::digest(&fact.body).into(),
    }))
}

pub(crate) struct Changing {
    proposal: Proposal,
    /// The exact preimage is required only if this writer rolls back.
    member: Option<MemberChange>,
    invitations: Vec<invitation_rule::Moving>,
}

struct MemberChange {
    prior: Membership,
    state: State,
}

impl MemberChange {
    fn dispose(&self, correlated: bool, not_applied: bool) -> Result<()> {
        let event = match self.prior {
            Membership::Absent => Event::MembershipRollbackAbsent,
            Membership::Active => Event::MembershipRollbackActive,
            Membership::Removed => Event::MembershipRollbackRemoved,
            _ => return Err(Error::storage()),
        };
        let guards = GuardValues {
            event_custody_matches_fact_custody: correlated,
            event_definitely_not_applied: not_applied,
            ..Default::default()
        };
        let (next, row) = chart::step(self.state, event, &guards).map_err(storage)?;
        if next.participant_membership != self.prior
            || row.effects != [Effect::ExecutorDisposeOriginal]
        {
            return Err(Error::storage());
        }
        #[cfg(test)]
        tests::DISPOSED.set(Some(row.id));
        // The live roster never left this state. Consuming the proposal
        // discards its own draft only, without a fact or notification.
        Ok(())
    }
}

/// Facts the admitting turn resolved for every row of one decision.
#[derive(Clone, Copy)]
pub(super) struct Facts {
    pub(super) revision: u64,
    pub(super) current: bool,
    pub(super) reserved: bool,
    pub(super) now: i64,
}

fn begin(
    state: &Grants,
    d: &Decision,
    route: Option<Route>,
    moves: &[invitation_rule::Move],
    facts: Facts,
) -> Result<(Option<MemberChange>, Vec<invitation_rule::Moving>)> {
    let (room, _) = parent(state, d)?;
    let membership = route.map(|_| prior(state, room, d)).transpose()?;
    let invitations = invitation_rule::begin(state, room, d, moves, membership, facts)?;
    let member = match (route, membership) {
        (Some(route), Some(prior)) if route.request != Event::MembershipJoin => {
            Some(MemberChange {
                prior,
                state: select(
                    route,
                    prior,
                    d.request.expected_revision,
                    facts.revision,
                    facts.current,
                    facts.reserved,
                )?,
            })
        }
        _ => None,
    };
    Ok((member, invitations))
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
    // Explicit close has a separate owner. It advances the public revision
    // once and permits withdrawals, while idle closure is in the room index.
    let close = crate::session_media::conversation_close(c, &d.request.conversation_id)?;
    let grants = index(c).ok_or_else(Error::storage)?;
    let state = grants.0.read().map_err(storage)?;
    let (_, mut revision) = parent(&state, d)?;
    if let Some(close) = close {
        if !departs(&d.request.change) {
            return Err(conflict());
        }
        if let crate::RuntimeConversationClose::Closed { revision: at, .. } = close {
            revision = crate::session_media::closed_revision(revision, at)?;
        }
    }
    let facts = Facts {
        revision,
        current,
        reserved,
        // The decision may have waited for the writer. Never move its clock
        // back, or an invitation it already found expired could reappear.
        now: crate::now().max(d.at),
    };
    let (member, invitations) = begin(&state, d, proposal.route, &proposal.invitations, facts)?;
    drop(state);
    Ok(Some(Changing {
        proposal,
        member,
        invitations,
    }))
}

impl Changing {
    fn matches(&self, group: &[Fact]) -> bool {
        group.first().is_some_and(|fact| {
            correlated(&self.proposal.decision, fact)
                && <[u8; 32]>::from(Sha256::digest(&fact.body)) == self.proposal.body
        })
    }

    pub(crate) fn commit(self, group: &[Fact], seq: i64) -> Result<()> {
        let same = self.matches(group);
        finish(
            self.proposal.route,
            self.member,
            self.invitations,
            same,
            seq,
        )
    }

    pub(crate) fn rollback(
        self,
        tx: connect_durable::MovementTransaction<'_>,
        group: &[Fact],
    ) -> Result<()> {
        let Some(change) = self.member.as_ref() else {
            // Invitation-only commands never entered membership.changing.
            return Ok(());
        };
        tx.rollback().map_err(storage)?;
        change.dispose(self.matches(group), true)
    }
}

fn finish(
    route: Option<Route>,
    member: Option<MemberChange>,
    invitations: Vec<invitation_rule::Moving>,
    correlated: bool,
    seq: i64,
) -> Result<()> {
    if let (Some(route), Some(change)) = (route, member) {
        settle(change.state, route, correlated, seq)?;
    }
    for moving in invitations {
        moving.commit(correlated, seq)?;
    }
    Ok(())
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
    let route = route(decision)?;
    let moves = invitation_rule::route(decision)?;
    if route.is_none() && moves.is_empty() {
        return Ok(());
    }
    let departs = departs(&decision.request.change);
    let (room, mut revision) = parent(grants, decision)?;
    if let Some(at) = closed_at {
        if !departs {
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
    if departs {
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
    // An administrator can invite into a room with nobody left to notify.
    let addressed = route.is_none() || departs || !entry.fact.deliveries.is_empty();
    let reserved = entry.seq > 0
        && addressed
        && entry.fact.deliveries.len() <= connect_durable::session_journal::MAX_DELIVERIES;
    let facts = Facts {
        revision,
        current: bound,
        reserved,
        now: decision.at,
    };
    let (member, invitations) = begin(grants, decision, route, &moves, facts).map_err(storage)?;
    finish(
        route,
        member,
        invitations,
        correlated(decision, &entry.fact),
        entry.seq,
    )
}

#[cfg(test)]
mod tests;
