//! TX-013 / YAML-131..139. The generated rows decide every invitation state.
//! A decision names the state it expects each invitation to reach, and the
//! append is refused unless the row reaches that same state. Rows whose state
//! changes only on an applied fact are checked before the append and settled
//! by the correlated commit.
use super::{
    conflict, member_rule::Facts, roles::stands_down, storage, Decision, Invite, MembershipAction,
    MembershipOutcome, Room, State as Grants,
};
use connect_orchestration::{
    typed::{
        participant_membership::{
            self as chart, Event, GuardValues, ParticipantInvitation as Status,
            ParticipantMembership as Membership, State,
        },
        Refusal,
    },
    Effect,
};
use connect_protocol::{Error, Result};

/// What a decision does to one invitation, in the order of `delta.invites`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Move {
    Invite,
    Join,
    Decline,
    Cancel,
    /// A lapsed invitation makes room for its replacement. Its row has no
    /// request: the deadline is the event.
    Expire,
}
impl Move {
    fn request(self) -> Option<(Event, Effect)> {
        match self {
            Self::Invite => Some((
                Event::MembershipInvite,
                Effect::JournalReserveMembershipInvitation,
            )),
            Self::Join => Some((
                Event::MembershipJoin,
                Effect::JournalJoinMembershipInvitation,
            )),
            Self::Decline => Some((
                Event::MembershipDecline,
                Effect::JournalDeclineMembershipInvitation,
            )),
            Self::Cancel => Some((
                Event::MembershipCancelInvitation,
                Effect::JournalCancelMembershipInvitation,
            )),
            Self::Expire => None,
        }
    }
    fn applied(self) -> Event {
        match self {
            Self::Invite => Event::MembershipInviteApplied,
            Self::Join => Event::MembershipJoinApplied,
            Self::Decline => Event::MembershipDeclineApplied,
            Self::Cancel => Event::MembershipCancelInvitationApplied,
            Self::Expire => Event::MembershipInvitationExpired,
        }
    }
}

/// Check the decision against its own request and result, and name the row
/// for each invitation it changes. Adding a member cancels that identity's
/// pending invitation. A departure cancels those the member issued, and so does
/// losing the manager role.
pub(super) fn route(d: &Decision) -> Result<Vec<Move>> {
    let Ok(outcome) = &d.result else {
        return if d.delta.invites.is_empty() {
            Ok(Vec::new())
        } else {
            Err(Error::storage())
        };
    };
    let changed = &d.delta.invites;
    let moves = match &d.request.change {
        MembershipAction::Invite {
            identity_id,
            kind,
            role,
            expires_at,
        } => {
            let (new, lapsed) = changed.split_last().ok_or_else(Error::storage)?;
            if new.identity != *identity_id
                || new.kind != kind.as_str()
                || new.role != *role
                || new.expires != *expires_at
                || new.inviter != d.issuer
                || new.created != d.at
                || new.joined.is_some()
                || new.id.is_empty()
                || !reports(d, outcome, new)
            {
                return Err(Error::storage());
            }
            let mut moves = vec![Move::Expire; lapsed.len()];
            moves.push(Move::Invite);
            moves
        }
        MembershipAction::Join { invitation_id } => {
            let m = &d.delta.member.as_ref().ok_or_else(Error::storage)?.member;
            let [invite] = changed.as_slice() else {
                return Err(Error::storage());
            };
            if invite.id != *invitation_id
                || invite.identity != m.identity_id
                || invite.kind != m.kind.as_str()
                || invite.role != m.role
                || invite.joined != Some(m.membership_epoch)
            {
                return Err(Error::storage());
            }
            vec![Move::Join]
        }
        MembershipAction::Decline { invitation_id }
        | MembershipAction::CancelInvitation { invitation_id } => {
            let [invite] = changed.as_slice() else {
                return Err(Error::storage());
            };
            if invite.id != *invitation_id || !reports(d, outcome, invite) {
                return Err(Error::storage());
            }
            vec![
                if matches!(d.request.change, MembershipAction::Decline { .. }) {
                    Move::Decline
                } else {
                    Move::Cancel
                },
            ]
        }
        MembershipAction::Add { .. }
        | MembershipAction::Remove { .. }
        | MembershipAction::UpdateRole { .. }
        | MembershipAction::Leave {} => vec![Move::Cancel; changed.len()],
        _ if changed.is_empty() => Vec::new(),
        _ => return Err(Error::storage()),
    };
    Ok(moves)
}

fn reports(d: &Decision, outcome: &MembershipOutcome, invite: &Invite) -> bool {
    matches!(outcome, MembershipOutcome::Invitation { invitation: v, .. }
        if v.invitation_id == invite.id
            && v.conversation_id == d.request.conversation_id
            && v.identity_id == invite.identity
            && v.expires_at == invite.expires
            && v.state == invite.state
            && d.request.expected_revision.checked_add(1) == Some(v.conversation_revision))
}

/// The pending invitations a decision must account for, no more and no fewer.
/// Commands that name one invitation have none beyond it.
fn owed<'a>(room: &'a Room, d: &'a Decision) -> Result<Option<Vec<&'a str>>> {
    let concerns: Box<dyn Fn(&Invite) -> bool + 'a> = match &d.request.change {
        MembershipAction::Invite { identity_id, .. }
        | MembershipAction::Add { identity_id, .. } => {
            Box::new(move |v| v.identity == *identity_id)
        }
        MembershipAction::Remove { .. } | MembershipAction::Leave {} => {
            let m = &d.delta.member.as_ref().ok_or_else(Error::storage)?.member;
            Box::new(move |v| v.inviter == m.identity_id)
        }
        // A journal from before this rule can hold a manager's demotion that
        // names no invitation. It still loads.
        MembershipAction::UpdateRole { .. } if d.delta.invites.is_empty() => return Ok(None),
        MembershipAction::UpdateRole { role, .. } => {
            let m = &d.delta.member.as_ref().ok_or_else(Error::storage)?.member;
            let old = room
                .members
                .get(&m.identity_id)
                .ok_or_else(Error::storage)?;
            let creator = room.parent.as_ref().and_then(|p| p.creator.as_ref());
            if !stands_down(creator, &old.member, role) {
                return Err(conflict());
            }
            Box::new(move |v| v.inviter == m.identity_id)
        }
        _ => return Ok(None),
    };
    let mut ids = Vec::new();
    for id in room.pending.values() {
        if concerns(room.invites.get(id).ok_or_else(Error::storage)?) {
            ids.push(id.as_str());
        }
    }
    Ok(Some(ids))
}

/// Everything but the state and the epoch it was used under is immutable.
fn original(old: &Invite, new: &Invite) -> bool {
    let mut same = old.clone();
    same.state.clone_from(&new.state);
    same.joined = new.joined;
    same == *new && (new.joined.is_none() || new.state == Status::Joined.name())
}

/// One invitation between its request row and its applied fact.
#[derive(Debug)]
pub(super) struct Moving {
    state: State,
    event: Event,
    reaches: State,
    now: Option<u64>,
    deadline: Option<u64>,
}

fn refused(why: Refusal) -> Error {
    match why {
        Refusal::GuardRejected("currentAuthority" | "invitePrincipal" | "invitationInTime") => {
            Error::forbidden()
        }
        Refusal::GuardRejected("finiteCapacity") => {
            Error::new("capacity-exceeded", "No reserved invitation capacity")
        }
        Refusal::GuardRejected("currentRevision" | "originalInvite" | "invitationExpired")
        | Refusal::OutOfState => conflict(),
        _ => Error::storage(),
    }
}

impl Moving {
    fn apply(&self, correlated: bool, witnessed: bool) -> std::result::Result<State, Refusal> {
        let guards = GuardValues {
            event_custody_matches_fact_custody: correlated,
            event_applied_witness: witnessed,
            event_invite_matches_fact_invite: correlated,
            event_now: self.now,
            fact_invitation_deadline: self.deadline,
            ..Default::default()
        };
        let (next, row) = chart::step(self.state, self.event, &guards)?;
        // These rows only settle state. A new effect here needs an executor.
        if !row.effects.is_empty() {
            return Err(Refusal::OutOfState);
        }
        Ok(next)
    }

    pub(super) fn commit(self, correlated: bool, seq: i64) -> Result<()> {
        if self.apply(correlated, seq > 0).map_err(storage)? != self.reaches {
            return Err(Error::storage());
        }
        Ok(())
    }
}

fn select(
    action: Move,
    state: State,
    invite: &Invite,
    same: bool,
    principal: bool,
    expected: u64,
    facts: Facts,
) -> Result<Moving> {
    let now = u64::try_from(facts.now).ok();
    let deadline = u64::try_from(invite.expires).ok();
    let guards = GuardValues {
        fact_current_authority: facts.current,
        event_revision: Some(expected),
        fact_revision: Some(facts.revision),
        fact_reserved_capacity: facts.reserved,
        event_invite_matches_fact_invite: same,
        fact_invite_principal: principal,
        event_now: now,
        fact_invitation_deadline: deadline,
        ..Default::default()
    };
    let state = match action.request() {
        Some((event, effect)) => {
            let (next, row) = chart::step(state, event, &guards).map_err(refused)?;
            if next != state || row.effects != [effect] {
                return Err(Error::storage());
            }
            next
        }
        // Expiry has no request row to compare the original against.
        None if same => state,
        None => return Err(conflict()),
    };
    let mut reaches = state;
    reaches.participant_invitation = Status::parse(&invite.state).ok_or_else(Error::storage)?;
    if action == Move::Join {
        reaches.participant_membership = Membership::Active;
    }
    let moving = Moving {
        state,
        event: action.applied(),
        reaches,
        now,
        deadline,
    };
    // Prove before the append that this fact, once committed, moves the
    // invitation to the state the decision publishes.
    if moving.apply(true, true).map_err(refused)? != reaches {
        return Err(Error::storage());
    }
    Ok(moving)
}

/// Cancel what this member issued when a confirmed handoff, rather than a
/// membership command, ends their manager role. The movement's own append
/// already committed, live and at restart.
pub(super) fn withdraw(room: &Room, inviter: &str, revision: u64) -> Result<Vec<Invite>> {
    let mut cancelled = Vec::new();
    for id in room.pending.values() {
        let old = room.invites.get(id).ok_or_else(Error::storage)?;
        if old.inviter != inviter {
            continue;
        }
        let mut invite = old.clone();
        invite.state = Status::Cancelled.name().into();
        let state = State {
            participant_invitation: Status::parse(&old.state).ok_or_else(Error::storage)?,
            ..Default::default()
        };
        let facts = Facts {
            revision,
            current: true,
            reserved: true,
            now: old.created,
        };
        let same = original(old, &invite);
        select(Move::Cancel, state, &invite, same, false, revision, facts)?.commit(true, 1)?;
        cancelled.push(invite);
    }
    Ok(cancelled)
}

/// Take each invitation through its request row against the preceding room.
pub(super) fn begin(
    grants: &Grants,
    room: &Room,
    d: &Decision,
    moves: &[Move],
    membership: Option<Membership>,
    facts: Facts,
) -> Result<Vec<Moving>> {
    let changed = &d.delta.invites;
    if moves.len() != changed.len() {
        return Err(Error::storage());
    }
    if let Some(owed) = owed(room, d)? {
        let closed = moves
            .iter()
            .zip(changed)
            .filter(|(action, _)| **action != Move::Invite)
            .map(|(_, v)| v.id.as_str());
        if !closed.eq(owed) {
            return Err(conflict());
        }
    }
    moves
        .iter()
        .zip(changed)
        .map(|(&action, invite)| {
            let old = room.invites.get(&invite.id);
            let mut state = State {
                participant_invitation: match old {
                    Some(v) => Status::parse(&v.state).ok_or_else(Error::storage)?,
                    None => Status::Absent,
                },
                ..Default::default()
            };
            if action == Move::Join {
                state.participant_membership = membership.ok_or_else(Error::storage)?;
            }
            if action == Move::Invite && invite.sequence <= grants.invitation_high {
                return Err(conflict());
            }
            select(
                action,
                state,
                invite,
                old.is_some_and(|v| original(v, invite)),
                invite.identity == d.issuer,
                d.request.expected_revision,
                facts,
            )
        })
        .collect()
}

#[cfg(test)]
mod tests;
