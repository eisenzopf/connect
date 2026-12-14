//! One Session's lifecycle and presence, checked against membership epochs.
//!
//! The route owner ([`Session`]) is passed into every step that can change
//! media, so a leave, a removal, an observer role or the end of the Session
//! fences routes in the same synchronous turn that decides it.
mod reconnect;
use super::originals::Originals;
use super::{
    Actor, Answer, ConversationId, Decision, Ending, Fact, Grant, IdentityId, Intent, Original,
    Refusal, Release, Revocation, Role,
};
use crate::ids::{ConnectionId, OriginalId, ParticipantId, SessionId};
use crate::session::{Edge, Effect, MoveError, Permit, Session};
pub use reconnect::GraceTimer;
use std::collections::{BTreeSet, HashMap};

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
    /// The conversation still counts this Session as a dependent of `epoch`.
    registered: bool,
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
    /// Invited plus present participants.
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
    grace: Option<GraceTimer>,
    grace_generation: u64,
    joining: Option<GraceTimer>,
    ending: Option<Ending>,
    /// Topology revision: advances on every accepted change.
    revision: u64,
    presence: HashMap<ParticipantId, Presence>,
    by_identity: HashMap<IdentityId, ParticipantId>,
    connections: HashMap<ConnectionId, ParticipantId>,
    /// Highest membership epoch the conversation has closed, per participant.
    closed: HashMap<ParticipantId, u64>,
    live: usize,
    originals: Originals,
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
        if let Some(revision) = self.originals.check(&original.id, &original.digest)? {
            return Ok(Answer::Replay { revision });
        }
        if self.phase != Phase::Reserved {
            return Err(Refusal::WrongState);
        }
        let mut seen = BTreeSet::new();
        for g in std::iter::once(&creator).chain(&invited) {
            self.check_grant(g)?;
            if !seen.insert(g.participant.clone()) {
                return Err(Refusal::InvalidRequest);
            }
        }
        if invited.len() + 1 > self.limits.participants {
            return Err(Refusal::Capacity);
        }
        let phase = if invited.is_empty() {
            Phase::Accepted
        } else {
            Phase::Invited
        };
        self.phase = phase;
        self.creator = Some((creator.participant.clone(), creator.identity.clone()));
        let creator_id = creator.participant.clone();
        let creator_epoch = creator.epoch;
        self.insert(creator, PresenceState::Accepted);
        let invited_ids: Vec<(ParticipantId, u64)> = invited
            .iter()
            .map(|g| (g.participant.clone(), g.epoch))
            .collect();
        for g in invited {
            self.insert(g, PresenceState::Invited);
        }
        self.originals
            .record(&original.id, &original.digest, self.revision);
        let intent = self.intent(
            &original.id,
            None,
            Fact::SessionOpened {
                creator: creator_id,
                creator_epoch,
                invited: invited_ids,
                phase,
            },
        );
        let effects = self.publish_all(session);
        Ok(Answer::from(Decision {
            revision: self.revision,
            intent: Some(intent),
            effects,
            ..Decision::default()
        }))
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
        self.revision
    }

    pub fn presence(&self, participant: &ParticipantId) -> Option<&Presence> {
        self.presence.get(participant)
    }

    pub fn presences(&self) -> impl Iterator<Item = (&ParticipantId, &Presence)> {
        self.presence.iter()
    }

    /// Invited plus present participants.
    pub fn live_participants(&self) -> usize {
        self.live
    }

    /// The participant that attached `connection` through this owner.
    pub fn owner_of(&self, connection: &ConnectionId) -> Option<&ParticipantId> {
        self.connections.get(connection)
    }

    /// The highest closed epoch this Session has learned for `participant`.
    pub fn closed_epoch(&self, participant: &ParticipantId) -> u64 {
        self.closed.get(participant).copied().unwrap_or(0)
    }

    /// Replay lookup for an original applied to this Session.
    pub fn replay(&self, original: &Original) -> Result<Option<u64>, Refusal> {
        self.originals.check(&original.id, &original.digest)
    }

    /// The permission check other runtime modules use before acting for a
    /// participant: present, under an open epoch, in an accepted Session,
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
        actor.admin
            || actor.manage_sessions
            || self
                .creator
                .as_ref()
                .is_some_and(|(_, identity)| *identity == actor.identity)
    }

    // ---- internals --------------------------------------------------------

    fn insert(&mut self, grant: Grant, state: PresenceState) {
        if let Some(old) = self.presence.get(&grant.participant) {
            if old.state.live() {
                self.live -= 1;
            }
        }
        if state.live() {
            self.live += 1;
        }
        self.by_identity
            .insert(grant.identity.clone(), grant.participant.clone());
        self.presence.insert(
            grant.participant,
            Presence {
                identity: grant.identity,
                epoch: grant.epoch,
                role: grant.role,
                state,
                connections: BTreeSet::new(),
                registered: true,
            },
        );
    }

    fn set_state(&mut self, participant: &ParticipantId, state: PresenceState) {
        let p = self
            .presence
            .get_mut(participant)
            .expect("known participant");
        match (p.state.live(), state.live()) {
            (true, false) => self.live -= 1,
            (false, true) => self.live += 1,
            _ => {}
        }
        p.state = state;
    }

    /// The actor's participant, if its presence is under an open epoch.
    fn actor(&self, actor: &Actor) -> Option<&ParticipantId> {
        self.by_identity
            .get(&actor.identity)
            .filter(|p| self.presence[*p].epoch > self.closed_epoch(p))
    }

    fn state_of(&self, participant: &ParticipantId) -> Option<PresenceState> {
        self.presence.get(participant).map(|p| p.state)
    }

    fn audience(&self, extra: Option<&ParticipantId>) -> Vec<IdentityId> {
        let mut out: BTreeSet<IdentityId> = self
            .presence
            .values()
            .filter(|p| p.state.live())
            .map(|p| p.identity.clone())
            .collect();
        if let Some(extra) = extra.and_then(|e| self.presence.get(e)) {
            out.insert(extra.identity.clone());
        }
        out.into_iter().collect()
    }

    fn intent(&self, original: &OriginalId, extra: Option<&ParticipantId>, fact: Fact) -> Intent {
        Intent {
            original: original.clone(),
            conversation: self.conversation.clone(),
            session: Some(self.session.clone()),
            base_revision: self.revision.saturating_sub(1),
            revision: self.revision,
            audience: self.audience(extra),
            fact,
        }
    }

    /// Replay, end and expected-revision checks. `optional` allows an absent
    /// expected revision (reject and cancel of an unaccepted invitation).
    fn begin(
        &self,
        original: &Original,
        expected: Option<u64>,
        optional: bool,
    ) -> Result<Option<u64>, Refusal> {
        if let Some(revision) = self.originals.check(&original.id, &original.digest)? {
            return Ok(Some(revision));
        }
        if self.joining.is_some() {
            return Err(Refusal::Ended);
        }
        match self.phase {
            Phase::Ended(_) => return Err(Refusal::Ended),
            Phase::Reserved => return Err(Refusal::WrongState),
            _ => {}
        }
        match expected {
            None if optional => Ok(None),
            Some(v) if v == self.revision => Ok(None),
            _ => Err(Refusal::StaleRevision),
        }
    }

    fn commit(
        &mut self,
        original: &Original,
        extra: Option<&ParticipantId>,
        fact: Fact,
        effects: Vec<Effect>,
        releases: Vec<Release>,
    ) -> Answer {
        self.revision += 1;
        self.originals
            .record(&original.id, &original.digest, self.revision);
        let intent = self.intent(&original.id, extra, fact);
        Answer::from(Decision {
            revision: self.revision,
            intent: Some(intent),
            effects,
            revocations: Vec::new(),
            releases,
        })
    }

    fn release_of(&mut self, participant: &ParticipantId) -> Option<Release> {
        let p = self.presence.get_mut(participant)?;
        if !std::mem::take(&mut p.registered) {
            return None;
        }
        Some(Release {
            session: self.session.clone(),
            participant: participant.clone(),
            epoch: p.epoch,
        })
    }

    /// What Session's permission gate should hold for `participant` now.
    fn desired_permit(&self, participant: &ParticipantId) -> Option<Permit> {
        self.permits(participant, Permission::Receive)
            .then(|| Permit {
                epoch: self.presence[participant].epoch,
                may_send: self.presence[participant].role.may_send(),
                may_receive: true,
            })
    }

    /// Publish `participant`'s permit into the route owner if it changed.
    /// Session enforces it on every attach and route installation, whoever
    /// the caller is.
    fn publish(&self, session: &mut Session, participant: &ParticipantId) -> Vec<Effect> {
        let desired = self.desired_permit(participant);
        if session.permit_of(participant) == desired {
            return Vec::new();
        }
        session.permit(participant, desired)
    }

    fn publish_all(&self, session: &mut Session) -> Vec<Effect> {
        let mut participants: Vec<&ParticipantId> = self.presence.keys().collect();
        participants.sort();
        participants
            .into_iter()
            .flat_map(|p| self.publish(session, p))
            .collect()
    }

    /// Stop every route and send gate of `participant` now, then retire the
    /// connections it attached here. Removing the permit makes Session
    /// withdraw the routes of every attachment of the participant, whoever
    /// attached it, including a cut in flight (fenced now, cleaned up when
    /// its outcome is known), and revokes moves that froze its epoch.
    fn fence(&mut self, session: &mut Session, participant: &ParticipantId) -> Vec<Effect> {
        let mut effects = self.publish(session, participant);
        let connections = self
            .presence
            .get_mut(participant)
            .map(|p| std::mem::take(&mut p.connections))
            .unwrap_or_default();
        for c in connections {
            self.connections.remove(&c);
            effects.extend(session.detach(&c));
        }
        effects
    }

    /// End the Session: every live presence leaves, every route is fenced
    /// at once, every dependency is released.
    fn finish(
        &mut self,
        session: &mut Session,
        kind: EndKind,
        reason: &str,
    ) -> (Ending, Vec<Effect>, Vec<Release>) {
        let participants: Vec<ParticipantId> = self.presence.keys().cloned().collect();
        let mut releases = Vec::new();
        for p in &participants {
            if self.presence[p].state.live() {
                self.set_state(p, PresenceState::Left);
            }
            if let Some(r) = self.release_of(p) {
                releases.push(r);
            }
            if let Some(presence) = self.presence.get_mut(p) {
                presence.connections.clear();
            }
        }
        releases.sort_by(|a, b| a.participant.cmp(&b.participant));
        self.connections.clear();
        let mut effects = session.end();
        let ending = Ending {
            kind,
            reason: reason.into(),
        };
        self.grace = None;
        self.joining = None;
        self.phase = Phase::Ended(kind);
        effects.extend(self.publish_all(session));
        self.ending = Some(ending.clone());
        (ending, effects, releases)
    }

    fn check_grant(&self, g: &Grant) -> Result<(), Refusal> {
        if g.conversation != self.conversation || g.session != self.session {
            return Err(Refusal::WrongScope);
        }
        if g.epoch <= self.closed_epoch(&g.participant) {
            return Err(Refusal::StaleEpoch);
        }
        if self
            .state_of(&g.participant)
            .is_some_and(PresenceState::live)
        {
            return Err(Refusal::WrongState);
        }
        Ok(())
    }

    // ---- commands -----------------------------------------------------------

    /// A manager invites more participants into an existing Session.
    pub fn invite(
        &mut self,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        invited: Vec<Grant>,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected, false)? {
            return Ok(Answer::Replay { revision });
        }
        if !self.is_manager(actor) {
            return Err(Refusal::Forbidden);
        }
        if invited.is_empty() {
            return Err(Refusal::InvalidRequest);
        }
        let mut seen = BTreeSet::new();
        for g in &invited {
            self.check_grant(g)?;
            if !seen.insert(g.participant.clone()) {
                return Err(Refusal::InvalidRequest);
            }
        }
        if self.live + invited.len() > self.limits.participants {
            return Err(Refusal::Capacity);
        }
        let ids: Vec<(ParticipantId, u64)> = invited
            .iter()
            .map(|g| (g.participant.clone(), g.epoch))
            .collect();
        for g in invited {
            self.insert(g, PresenceState::Invited);
        }
        Ok(self.commit(
            original,
            None,
            Fact::ParticipantsInvited { invited: ids },
            Vec::new(),
            Vec::new(),
        ))
    }

    /// The actor accepts their pending invitation.
    pub fn accept(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected, false)? {
            return Ok(Answer::Replay { revision });
        }
        let participant = self.actor(actor).cloned().ok_or(Refusal::Forbidden)?;
        if self.state_of(&participant) != Some(PresenceState::Invited) {
            return Err(Refusal::WrongState);
        }
        self.set_state(&participant, PresenceState::Accepted);
        let session_accepted = self.phase == Phase::Invited;
        self.phase = Phase::Accepted;
        let epoch = self.presence[&participant].epoch;
        // Acceptance can make the creator permitted too (Invited -> Accepted).
        let effects = self.publish_all(session);
        Ok(self.commit(
            original,
            None,
            Fact::InvitationAccepted {
                participant,
                epoch,
                session_accepted,
            },
            effects,
            Vec::new(),
        ))
    }

    /// The actor rejects their pending invitation. When nobody but the
    /// creator would remain, the Session ends as rejected.
    pub fn reject(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        reason: &str,
    ) -> Result<Answer, Refusal> {
        let optional = self.phase == Phase::Invited;
        if let Some(revision) = self.begin(original, expected, optional)? {
            return Ok(Answer::Replay { revision });
        }
        if !valid_reason(reason) {
            return Err(Refusal::InvalidRequest);
        }
        let participant = self.actor(actor).cloned().ok_or(Refusal::Forbidden)?;
        if self.state_of(&participant) != Some(PresenceState::Invited) {
            return Err(Refusal::WrongState);
        }
        self.set_state(&participant, PresenceState::Left);
        let mut releases: Vec<Release> = self.release_of(&participant).into_iter().collect();
        let creator_live = self
            .creator
            .as_ref()
            .and_then(|(c, _)| self.state_of(c))
            .is_some_and(PresenceState::live);
        let others = self.live - usize::from(creator_live);
        let (ending, effects) = if others == 0 {
            let (ending, effects, more) = self.finish(session, EndKind::Rejected, reason);
            releases.extend(more);
            (Some(ending), effects)
        } else {
            (None, Vec::new())
        };
        let epoch = self.presence[&participant].epoch;
        Ok(self.commit(
            original,
            Some(&participant),
            Fact::InvitationRejected {
                participant: participant.clone(),
                epoch,
                ending,
            },
            effects,
            releases,
        ))
    }

    /// A manager withdraws the Session's unaccepted invitation. Once anyone
    /// accepted, clearing the Session requires [`Self::end`].
    pub fn cancel(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        reason: &str,
    ) -> Result<Answer, Refusal> {
        let optional = self.phase == Phase::Invited;
        if let Some(revision) = self.begin(original, expected, optional)? {
            return Ok(Answer::Replay { revision });
        }
        if !valid_reason(reason) {
            return Err(Refusal::InvalidRequest);
        }
        if !self.is_manager(actor) {
            return Err(Refusal::Forbidden);
        }
        if self.phase != Phase::Invited {
            return Err(Refusal::WrongState);
        }
        let (ending, effects, releases) = self.finish(session, EndKind::Cancelled, reason);
        Ok(self.commit(
            original,
            None,
            Fact::Cancelled { ending },
            effects,
            releases,
        ))
    }

    /// `target` leaves: the actor itself, or anyone when a manager asks. The
    /// leaver's routes stop in this turn. Last loss starts the rejoin grace period.
    pub fn leave(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        target: &ParticipantId,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected, false)? {
            return Ok(Answer::Replay { revision });
        }
        let by = self.actor(actor).cloned();
        if by.as_ref() != Some(target) && !self.is_manager(actor) {
            return Err(Refusal::Forbidden);
        }
        if self.state_of(target) != Some(PresenceState::Accepted) {
            return Err(Refusal::WrongState);
        }
        self.set_state(target, PresenceState::Left);
        let had_public_flow = session.public_participants() > 0;
        let effects = self.fence(session, target);
        let releases = self.release_of(target).into_iter().collect();
        if self.live == 0 || (had_public_flow && session.public_participants() == 0) {
            self.lost_last(session);
        }
        let ending = None;
        let epoch = self.presence[target].epoch;
        Ok(self.commit(
            original,
            Some(target),
            Fact::ParticipantLeft {
                participant: target.clone(),
                epoch,
                by,
                ending,
            },
            effects,
            releases,
        ))
    }

    /// End the Session for everyone: a present participant or a manager.
    /// Access stops in this turn; teardown confirmation is the adapters'.
    pub fn end(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        reason: &str,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected, false)? {
            return Ok(Answer::Replay { revision });
        }
        if !valid_reason(reason) {
            return Err(Refusal::InvalidRequest);
        }
        let by = self
            .actor(actor)
            .filter(|p| self.state_of(p) == Some(PresenceState::Accepted))
            .cloned();
        if by.is_none() && !self.is_manager(actor) {
            return Err(Refusal::Forbidden);
        }
        let (ending, effects, releases) = self.finish(session, EndKind::Ended, reason);
        Ok(self.commit(
            original,
            None,
            Fact::SessionEnded { by, ending },
            effects,
            releases,
        ))
    }

    /// A manager changes `target`'s Session role. Becoming an Observer
    /// fences the target's sending in this turn; becoming a sending role
    /// again re-opens the send gate of its active attachments in this turn.
    pub fn set_role(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        target: &ParticipantId,
        role: Role,
    ) -> Result<Answer, Refusal> {
        if let Some(revision) = self.begin(original, expected, false)? {
            return Ok(Answer::Replay { revision });
        }
        if !self.is_manager(actor) {
            return Err(Refusal::Forbidden);
        }
        let p = self
            .presence
            .get_mut(target)
            .filter(|p| p.state.live())
            .ok_or(Refusal::WrongState)?;
        if p.role == role {
            return Err(Refusal::WrongState);
        }
        p.role = role.clone();
        let epoch = p.epoch;
        // Demotion fences sending now; promotion reopens it now.
        let effects = self.publish(session, target);
        Ok(self.commit(
            original,
            None,
            Fact::SessionRoleChanged {
                participant: target.clone(),
                epoch,
                role,
            },
            effects,
            Vec::new(),
        ))
    }

    /// The conversation closed `revocation.epoch`. The participant's
    /// presence under that epoch or an older one is removed and every route
    /// of theirs is fenced in this turn. The closed epoch is remembered
    /// first, so a grant of it that arrives later is refused. Repeated or
    /// older revocations change nothing. Unrelated participants keep their
    /// routes. Losing the final participant starts rejoin grace.
    pub fn revoke(&mut self, session: &mut Session, revocation: &Revocation) -> Decision {
        let participant = &revocation.participant;
        if revocation.conversation != self.conversation
            || matches!(self.phase, Phase::Ended(_))
            || revocation.epoch <= self.closed_epoch(participant)
        {
            return Decision {
                revision: self.revision,
                ..Decision::default()
            };
        }
        self.closed.insert(participant.clone(), revocation.epoch);
        let affected = self
            .presence
            .get(participant)
            .is_some_and(|p| p.state.live() && p.epoch <= revocation.epoch);
        if !affected {
            return Decision {
                revision: self.revision,
                ..Decision::default()
            };
        }
        self.set_state(participant, PresenceState::Removed);
        // The conversation already dropped this dependency.
        if let Some(p) = self.presence.get_mut(participant) {
            p.registered = false;
        }
        let had_public_flow = session.public_participants() > 0;
        let effects = self.fence(session, participant);
        if self.live == 0 || (had_public_flow && session.public_participants() == 0) {
            self.lost_last(session);
        }
        let ending = None;
        let releases = Vec::new();
        self.revision += 1;
        let epoch = self.presence[participant].epoch;
        let intent = self.intent(
            &revocation.original,
            Some(participant),
            Fact::ParticipantRemoved {
                participant: participant.clone(),
                epoch,
                ending,
            },
        );
        Decision {
            revision: self.revision,
            intent: Some(intent),
            effects,
            revocations: Vec::new(),
            releases,
        }
    }

    // ---- media gates --------------------------------------------------------

    /// Admit a device attachment for the actor and record it here. Session's
    /// gate admits only a permitted participant and opens the send gate only
    /// for a role that may send. No durable write: attachments are live state.
    pub fn attach(
        &mut self,
        session: &mut Session,
        actor: &Actor,
        connection: ConnectionId,
    ) -> Result<Vec<Effect>, Refusal> {
        if matches!(self.phase, Phase::Ended(_)) || !self.admits_new_device(session) {
            return Err(Refusal::Ended);
        }
        let participant = self.actor(actor).cloned().ok_or(Refusal::Forbidden)?;
        if !self.permits(&participant, Permission::Receive) {
            return Err(Refusal::Forbidden);
        }
        session
            .attach(connection.clone(), participant.clone())
            .map_err(|e| match e {
                MoveError::NotPermitted => Refusal::Forbidden,
                _ => Refusal::InvalidRequest,
            })?;
        self.connections
            .insert(connection.clone(), participant.clone());
        let p = self.presence.get_mut(&participant).expect("present");
        p.connections.insert(connection);
        Ok(Vec::new())
    }

    /// Install a subscription. Session's gate checks both ends against the
    /// permits this owner published.
    pub fn subscribe(&mut self, session: &mut Session, edge: Edge) -> Result<bool, Refusal> {
        if matches!(self.phase, Phase::Ended(_)) {
            return Err(Refusal::Ended);
        }
        session.subscribe(edge).map_err(|e| match e {
            MoveError::Busy => Refusal::WrongState,
            MoveError::NotPermitted => Refusal::Forbidden,
            _ => Refusal::UnknownConnection,
        })
    }

    /// The connection ended. Its routes stop in this turn.
    pub fn detach(&mut self, session: &mut Session, connection: &ConnectionId) -> Vec<Effect> {
        if let Some(p) = self.connections.remove(connection) {
            if let Some(presence) = self.presence.get_mut(&p) {
                presence.connections.remove(connection);
            }
        }
        let before = session.public_participants();
        let effects = session.detach(connection);
        if before > 0 && session.public_participants() == 0 {
            self.lost_last(session);
        }
        effects
    }
}

#[cfg(test)]
mod tests;
