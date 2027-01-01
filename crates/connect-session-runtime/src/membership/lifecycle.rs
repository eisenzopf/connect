//! One Session's lifecycle and presence, checked against membership epochs.
//!
//! The route owner ([`Session`]) is passed into every step that can change
//! media, so a leave, a removal, an observer role or the end of the Session
//! fences routes in the same synchronous turn that decides it.
mod cancellation;
mod changes;
mod ending;
use ending::Joining;
pub use ending::{EndDispatch, EndFrom, EndJoin, EndTurn, TerminalFence};
mod interruption;
mod invitations;
mod media;
mod reconnect;
mod replay;
pub use replay::MembershipOriginal;
mod staging;
mod state;
use replay::{Command, Issuer, Verb};
pub(crate) use staging::Owner;
pub use staging::{
    MembershipAction, MembershipRequest, MembershipStage, MembershipStamp, MembershipWrite,
};
mod replies;
use super::originals::Originals;
use super::{
    Actor, Answer, ConversationId, Decision, Ending, Fact, Grant, IdentityId, Intent, Original,
    Refusal, Release, Revocation, Role,
};
use crate::ids::{ConnectionId, OriginalId, ParticipantId, SessionId};
use crate::session::{Edge, Effect, MoveError, Permit, Session};
pub use cancellation::{CancelInvitation, CancelledInvitations, InvitationSource, SessionMember};
use connect_orchestration::typed::presence::AppearanceChange;
pub use interruption::{Interruption, INTERRUPTED};
pub use reconnect::GraceTimer;
pub use replies::{InvitationReply, PendingInvitation};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndKind {
    Ended,
    /// Every invitee rejected before anyone accepted.
    Rejected,
    /// The manager withdrew the invitation before anyone accepted.
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// The owner exists so that revocations reach it, but the Session has
    /// not been opened yet. The host reserves the owner before it asks the
    /// conversation for grants, so no revocation can miss it.
    Reserved,
    /// Created with invitees, none of whom has accepted yet.
    Invited,
    /// Solo, or at least one invitee accepted. Media may be attached.
    Accepted,
    Ended(EndKind),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PresenceState {
    Invited,
    /// Membership is accepted. Only a verified public flow is online.
    Accepted,
    Left,
    /// The conversation closed the epoch this presence was granted under.
    Removed,
}

impl PresenceState {
    fn live(self) -> bool {
        matches!(self, Self::Invited | Self::Accepted)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Presence {
    pub identity: IdentityId,
    /// The membership epoch the grant carried.
    pub epoch: u64,
    /// The Session role, initialised from the grant's conversation role.
    pub role: Role,
    pub state: PresenceState,
    /// Connections this participant attached through [`SessionMembership::attach`].
    pub connections: BTreeSet<ConnectionId>,
    /// The last committed public appearance of this acceptance. A physical
    /// loss alone neither withdraws the grant nor permits a new invitation.
    appearance: Option<AppearanceChange>,
    /// The invitation that created this pending appearance, shared across its targets.
    invitation: Option<Arc<InvitationSource>>,
    /// The conversation still counts this Session as a dependent of `epoch`.
    registered: bool,
}

impl Presence {
    fn can_reinvite(&self, epoch: u64) -> bool {
        self.state == PresenceState::Accepted
            && self.epoch == epoch
            && self.appearance == Some(AppearanceChange::Left)
            && self.connections.is_empty()
    }
}

/// What a participant may do in the Session now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Permission {
    /// Be a media source.
    Send,
    Receive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionLimits {
    /// Invited plus accepted participants, including those with no public device.
    pub participants: usize,
    /// Frozen per invitation in the same millisecond clock as owner turns.
    pub reconnect_grace_ms: u64,
    /// Hot replay retention.
    pub originals: usize,
}

impl Default for SessionLimits {
    fn default() -> Self {
        Self {
            participants: 256,
            reconnect_grace_ms: 30_000,
            originals: 256,
        }
    }
}

const MAX_REASON_BYTES: usize = 256;

fn valid_reason(reason: &str) -> bool {
    reason.len() <= MAX_REASON_BYTES && !reason.chars().any(char::is_control)
}

pub struct SessionMembership {
    conversation: ConversationId,
    session: SessionId,
    creator: Option<(ParticipantId, IdentityId)>,
    phase: Phase,
    // The immutable SessionStarted receipt, independent of device count.
    started: bool,
    routes: std::sync::Weak<crate::RouteView>,
    grace: Option<GraceTimer>,
    grace_generation: u64,
    joining: Option<Joining>,
    ending: Option<Ending>,
    /// Last roster decision, also available after releasing the route owner.
    revision: u64,
    presence: HashMap<ParticipantId, Presence>,
    by_identity: HashMap<IdentityId, ParticipantId>,
    connections: HashMap<ConnectionId, ParticipantId>,
    /// Highest membership epoch the conversation has closed, per participant.
    closed: HashMap<ParticipantId, u64>,
    live: usize,
    // Standalone callers supply already scoped originals. The directory accepts
    // raw public IDs and keeps their issuer as a separate exact key component.
    scoped_originals: bool,
    originals: Originals<Issuer, (Option<IdentityId>, OriginalId)>,
    limits: SessionLimits,
}

impl SessionMembership {
    // ---- creation ---------------------------------------------------------

    /// Reserve the owner of `session` before any grant for it is requested.
    pub fn new(conversation: ConversationId, session: SessionId, limits: SessionLimits) -> Self {
        Self {
            conversation,
            session,
            creator: None,
            phase: Phase::Reserved,
            started: false,
            routes: std::sync::Weak::new(),
            grace: None,
            grace_generation: 0,
            joining: None,
            ending: None,
            revision: 0,
            presence: HashMap::new(),
            by_identity: HashMap::new(),
            connections: HashMap::new(),
            closed: HashMap::new(),
            live: 0,
            scoped_originals: false,
            originals: Originals::new(limits.originals),
            limits,
        }
    }

    /// Open the Session. With no invitees it starts `Accepted` (a solo
    /// intent has no pending acceptance); otherwise `Invited`. Every grant
    /// came from the conversation for this Session; a grant of an epoch this
    /// owner already saw closed is refused. On refusal the host releases the
    /// grants it obtained.
    pub fn open(
        &mut self,
        session: &mut Session,
        original: &Original,
        creator: Grant,
        invited: Vec<Grant>,
    ) -> Result<Answer, Refusal> {
        let actor = Actor::member(creator.identity.clone());
        let command = Command::new(original, &actor, Verb::Open);
        if let Some(revision) = self.replay_command(command)? {
            self.require_routes(session)?;
            if self.conversation != creator.conversation || self.session != creator.session {
                return Err(Refusal::WrongScope);
            }
            if self.actor(&actor) != Some(&creator.participant)
                || self.presence[&creator.participant].epoch != creator.epoch
            {
                return Err(Refusal::Forbidden);
            }
            return Ok(Answer::Replay { revision });
        }
        if self.phase != Phase::Reserved {
            return Err(Refusal::WrongState);
        }
        let mut seen = BTreeSet::new();
        let mut identities = BTreeSet::new();
        for g in std::iter::once(&creator).chain(&invited) {
            self.check_grant(g)?;
            if !seen.insert(&g.participant) || !identities.insert(&g.identity) {
                return Err(Refusal::InvalidRequest);
            }
        }
        let phase = self.open_phase(&creator, invited.len())?;
        if !session.claim_membership(self.conversation.as_str(), self.revision) {
            return Err(Refusal::WrongScope);
        }
        self.routes = Arc::downgrade(&session.route_view());
        self.phase = phase;
        self.creator = Some((creator.participant.clone(), creator.identity.clone()));
        let creator_id = creator.participant.clone();
        let creator_epoch = creator.epoch;
        let invited_ids: Vec<(ParticipantId, u64)> = invited
            .iter()
            .map(|g| (g.participant.clone(), g.epoch))
            .collect();
        self.insert(creator, None);
        self.insert_invited(invited, original, &actor.identity, self.revision);
        let fact = Fact::SessionOpened {
            creator: creator_id,
            creator_epoch,
            invited: invited_ids,
            phase,
        };
        self.record_command(command, &fact);
        let intent = self.intent(&original.id, None, fact);
        let effects = self.publish_all(session);
        Ok(Answer::from(Decision {
            revision: self.revision,
            intent: Some(intent),
            effects,
            ..Decision::default()
        }))
    }

    fn require_routes(&self, session: &Session) -> Result<(), Refusal> {
        if session.has_membership(&self.routes) {
            Ok(())
        } else if self.phase == Phase::Reserved {
            Err(Refusal::WrongState)
        } else {
            Err(Refusal::WrongScope)
        }
    }

    // ---- reads ------------------------------------------------------------

    pub fn session(&self) -> &SessionId {
        &self.session
    }

    pub fn conversation(&self) -> &ConversationId {
        &self.conversation
    }

    pub fn phase(&self) -> Phase {
        self.phase
    }

    pub fn ending(&self) -> Option<&Ending> {
        self.ending.as_ref()
    }

    pub fn revision(&self) -> u64 {
        self.routes
            .upgrade()
            .map_or(self.revision, |owner| owner.revision())
    }

    /// Restore conversation dependencies once from the final roster. Past
    /// invitations and released appearances must not acquire a second grant.
    pub fn dependencies(&self) -> Vec<(ParticipantId, u64)> {
        self.presence
            .iter()
            .filter(|(_, p)| p.registered)
            .map(|(id, p)| (id.clone(), p.epoch))
            .collect()
    }

    pub fn presence(&self, participant: &ParticipantId) -> Option<&Presence> {
        self.presence.get(participant)
    }

    /// Resolve the Session role of this accepted appearance only. This
    /// works against either the live roster or a historical replay prefix.
    pub fn appearance_role(&self, member: &SessionMember) -> Result<&Role, Refusal> {
        let presence = self
            .presence(&member.participant)
            .ok_or(Refusal::WrongScope)?;
        if presence.identity != member.identity {
            return Err(Refusal::WrongScope);
        }
        if presence.epoch != member.epoch {
            return Err(Refusal::StaleEpoch);
        }
        if presence.state != PresenceState::Accepted {
            return Err(Refusal::WrongState);
        }
        Ok(&presence.role)
    }

    pub fn presences(&self) -> impl Iterator<Item = (&ParticipantId, &Presence)> {
        self.presence.iter()
    }

    /// Invited plus accepted participants, including those with no public device.
    pub fn live_participants(&self) -> usize {
        self.live
    }

    /// Nobody is in the Session, and nobody who is still invited could come:
    /// an invitation of somebody who was removed can't be answered.
    pub fn deserted(&self) -> bool {
        !self.presence.values().any(|p| match p.state {
            PresenceState::Accepted => true,
            PresenceState::Invited => self.reply_source(p).is_ok(),
            _ => false,
        })
    }

    /// The participant that attached `connection` through this owner.
    pub fn owner_of(&self, connection: &ConnectionId) -> Option<&ParticipantId> {
        self.connections.get(connection)
    }

    /// The highest closed epoch this Session has learned for `participant`.
    pub fn closed_epoch(&self, participant: &ParticipantId) -> u64 {
        self.closed.get(participant).copied().unwrap_or(0)
    }

    /// The permission check other runtime modules use before acting for a
    /// participant with accepted membership under an open epoch,
    /// and for sending, a role that may be a source.
    pub fn permits(&self, participant: &ParticipantId, permission: Permission) -> bool {
        if self.phase != Phase::Accepted || self.joining.is_some() {
            return false;
        }
        let Some(p) = self.presence.get(participant) else {
            return false;
        };
        if p.state != PresenceState::Accepted || p.epoch <= self.closed_epoch(participant) {
            return false;
        }
        match permission {
            Permission::Send => p.role.may_send(),
            Permission::Receive => true,
        }
    }

    /// Session manager: the creator, or an actor with `session.manage` or
    /// `admin`.
    pub fn is_manager(&self, actor: &Actor) -> bool {
        if self.by_identity.contains_key(&actor.identity) && self.actor(actor).is_none() {
            return false;
        }
        actor.admin
            || actor.manage_sessions
            || self
                .creator
                .as_ref()
                .is_some_and(|(_, identity)| *identity == actor.identity)
    }
}

#[cfg(test)]
mod tests;
