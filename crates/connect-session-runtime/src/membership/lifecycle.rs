//! One Session's lifecycle and presence, checked against membership epochs.
//!
//! The route owner ([`Session`]) is passed into every step that can change
//! media, so a leave, a removal, an observer role or the end of the Session
//! fences routes in the same synchronous turn that decides it.
use super::originals::Originals;
use super::{
    Actor, Answer, ConversationId, Decision, Ending, Fact, Grant, IdentityId, Intent, Original,
    Refusal, Release, Revocation, Role,
};
use crate::ids::{ConnectionId, OriginalId, ParticipantId, SessionId};
use crate::session::{Edge, Effect, MoveError, Permit, Session};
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
    Present,
    Left,
    /// The conversation closed the epoch this presence was granted under.
    Removed,
}

impl PresenceState {
    fn live(self) -> bool {
        matches!(self, Self::Invited | Self::Present)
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
    /// Hot replay retention.
    pub originals: usize,
}

impl Default for SessionLimits {
    fn default() -> Self {
        Self {
            participants: 256,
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
        self.insert(creator, PresenceState::Present);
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
        if self.phase != Phase::Accepted {
            return false;
        }
        let Some(p) = self.presence.get(participant) else {
            return false;
        };
        if p.state != PresenceState::Present || p.epoch <= self.closed_epoch(participant) {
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
        self.set_state(&participant, PresenceState::Present);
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
    /// leaver's routes stop in this turn. The last one out ends the Session.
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
        if self.state_of(target) != Some(PresenceState::Present) {
            return Err(Refusal::WrongState);
        }
        self.set_state(target, PresenceState::Left);
        let mut effects = self.fence(session, target);
        let mut releases: Vec<Release> = self.release_of(target).into_iter().collect();
        let ending = if self.live == 0 {
            let (ending, more_effects, more) =
                self.finish(session, EndKind::Ended, "last-participant-left");
            effects.extend(more_effects);
            releases.extend(more);
            Some(ending)
        } else {
            None
        };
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
            .filter(|p| self.state_of(p) == Some(PresenceState::Present))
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
    /// routes; if nobody live remains, the Session ends.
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
        let mut effects = self.fence(session, participant);
        let (ending, releases) = if self.live == 0 {
            let (ending, more, releases) =
                self.finish(session, EndKind::Ended, "last-participant-removed");
            effects.extend(more);
            (Some(ending), releases)
        } else {
            (None, Vec::new())
        };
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
        if matches!(self.phase, Phase::Ended(_)) {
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
        session.detach(connection)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::TrackId;
    use crate::membership::tests::{a, cid, grant, orig, p, sid};

    fn c(x: &str) -> ConnectionId {
        ConnectionId::new(x).unwrap()
    }

    fn audio() -> TrackId {
        TrackId::new("audio").unwrap()
    }

    fn edge(src: &str, rx: &str) -> Edge {
        Edge {
            source: c(src),
            receiver: c(rx),
            track: audio(),
        }
    }

    fn applied(answer: Result<Answer, Refusal>) -> Decision {
        match answer {
            Ok(Answer::Applied(d)) => *d,
            other => panic!("expected applied, got {other:?}"),
        }
    }

    fn opened(creator: &str, invited: &[&str]) -> (SessionMembership, Session, Decision) {
        let mut m = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
        let mut s = Session::new(16);
        let d = applied(m.open(
            &mut s,
            &orig("open"),
            grant(creator, 1),
            invited.iter().map(|i| grant(i, 1)).collect(),
        ));
        (m, s, d)
    }

    fn revocation(who: &str, epoch: u64) -> Revocation {
        Revocation {
            original: orig("rm").id,
            conversation: cid("c1"),
            participant: p(who),
            epoch,
            sessions: vec![sid("s1")],
        }
    }

    /// Alice calls Bob and Carol; Bob accepts; Alice and Bob talk.
    fn call() -> (SessionMembership, Session) {
        let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
        applied(m.accept(&mut s, &orig("acc"), &a("bob"), Some(0)));
        m.attach(&mut s, &a("alice"), c("alice-1")).unwrap();
        m.attach(&mut s, &a("bob"), c("bob-1")).unwrap();
        m.subscribe(&mut s, edge("alice-1", "bob-1")).unwrap();
        m.subscribe(&mut s, edge("bob-1", "alice-1")).unwrap();
        (m, s)
    }

    fn removed_edges(effects: &[Effect]) -> Vec<Edge> {
        effects
            .iter()
            .flat_map(|e| match e {
                Effect::FenceRoutes { removed, .. } => removed.clone(),
                _ => Vec::new(),
            })
            .collect()
    }

    #[test]
    fn open_with_invitees_waits_for_acceptance_and_solo_starts_accepted() {
        let (m, s, d) = opened("alice", &["bob"]);
        assert_eq!(m.phase(), Phase::Invited);
        assert!(matches!(
            d.intent.unwrap().fact,
            Fact::SessionOpened {
                phase: Phase::Invited,
                ..
            }
        ));
        assert_eq!(
            s.permit_of(&p("alice")),
            None,
            "nobody is permitted before acceptance"
        );
        let (m, s, _) = opened("alice", &[]);
        assert_eq!(m.phase(), Phase::Accepted);
        assert!(s.permit_of(&p("alice")).is_some());
    }

    #[test]
    fn open_replays_and_a_second_open_is_refused() {
        let (mut m, mut s, _) = opened("alice", &["bob"]);
        assert_eq!(
            m.open(
                &mut s,
                &orig("open"),
                grant("alice", 1),
                vec![grant("bob", 1)]
            ),
            Ok(Answer::Replay { revision: 0 })
        );
        assert_eq!(
            m.open(&mut s, &orig("other"), grant("alice", 1), vec![]),
            Err(Refusal::WrongState)
        );
    }

    #[test]
    fn a_reserved_owner_refuses_everything_but_open_and_records_revocations() {
        let mut m = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
        let mut s = Session::new(4);
        assert_eq!(
            m.accept(&mut s, &orig("x"), &a("bob"), Some(0)),
            Err(Refusal::WrongState)
        );
        assert_eq!(m.attach(&mut s, &a("bob"), c("b")), Err(Refusal::Forbidden));
        assert_eq!(m.revoke(&mut s, &revocation("bob", 1)).intent, None);
        assert_eq!(m.closed_epoch(&p("bob")), 1);
        assert_eq!(
            m.open(&mut s, &orig("o"), grant("alice", 1), vec![grant("bob", 1)]),
            Err(Refusal::StaleEpoch)
        );
        assert_eq!(m.phase(), Phase::Reserved, "refusal changed nothing");
    }

    #[test]
    fn grants_for_another_scope_are_refused() {
        let mut m = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
        let mut s = Session::new(4);
        let mut g = grant("bob", 1);
        g.session = sid("s2");
        assert_eq!(
            m.open(&mut s, &orig("o"), grant("alice", 1), vec![g]),
            Err(Refusal::WrongScope)
        );
    }

    #[test]
    fn nobody_attaches_before_acceptance_and_strangers_never_do() {
        let (mut m, mut s, _) = opened("alice", &["bob"]);
        assert_eq!(
            m.attach(&mut s, &a("alice"), c("x")),
            Err(Refusal::Forbidden)
        );
        assert_eq!(
            s.attach(c("x"), p("alice")),
            Err(MoveError::NotPermitted),
            "the route owner itself refuses, whoever calls"
        );
        applied(m.accept(&mut s, &orig("acc"), &a("bob"), Some(0)));
        assert_eq!(
            m.attach(&mut s, &a("mallory"), c("m")),
            Err(Refusal::Forbidden)
        );
        assert_eq!(s.attach(c("m"), p("mallory")), Err(MoveError::NotPermitted));
        assert!(m.attach(&mut s, &a("alice"), c("x")).is_ok());
    }

    #[test]
    fn stale_expected_revision_and_digest_conflicts_are_refused() {
        let (mut m, mut s, _) = opened("alice", &["bob"]);
        assert_eq!(
            m.accept(&mut s, &orig("acc"), &a("bob"), Some(5)),
            Err(Refusal::StaleRevision)
        );
        assert_eq!(
            m.accept(&mut s, &orig("acc"), &a("bob"), None),
            Err(Refusal::StaleRevision)
        );
        applied(m.accept(&mut s, &orig("acc"), &a("bob"), Some(0)));
        assert_eq!(
            m.accept(&mut s, &orig("acc"), &a("bob"), Some(0)),
            Ok(Answer::Replay { revision: 1 })
        );
        let other = Original {
            id: orig("acc").id,
            digest: "different".into(),
        };
        assert_eq!(
            m.accept(&mut s, &other, &a("bob"), Some(1)),
            Err(Refusal::Conflict)
        );
    }

    #[test]
    fn unguarded_callers_cannot_restore_a_revoked_route() {
        let (mut m, mut s) = call();
        m.revoke(&mut s, &revocation("bob", 1));
        // Bob's attachment was retired; a caller holding an old programme
        // (as handoff restoration does) tries to put Bob's routes back.
        assert_eq!(
            s.subscribe(edge("alice-1", "bob-1")),
            Err(MoveError::UnknownAttachment)
        );
        // An attachment of Bob's that is still live cannot get routes either.
        assert_eq!(s.attach(c("bob-2"), p("bob")), Err(MoveError::NotPermitted));
        // set_programme clips: the permitted part of a change still applies.
        let (mut m, mut s) = call();
        applied(m.accept(&mut s, &orig("acc2"), &a("carol"), Some(1)));
        m.attach(&mut s, &a("carol"), c("carol-1")).unwrap();
        // Bob's second device reached the route owner directly; this owner
        // does not record it, so it stays live after the revocation.
        s.attach(c("bob-side"), p("bob")).unwrap();
        m.revoke(&mut s, &revocation("bob", 1));
        s.set_programme(
            &c("alice-1"),
            &[(c("bob-side"), audio()), (c("carol-1"), audio())],
        )
        .unwrap();
        assert!(s.edges().any(|e| *e == edge("carol-1", "alice-1")));
        assert!(s.edges().all(|e| e.source != c("bob-side")));
    }

    #[test]
    fn send_withdrawal_keeps_what_a_participant_hears() {
        let (mut m, mut s) = call();
        applied(m.set_role(
            &mut s,
            &orig("r"),
            &a("alice"),
            Some(1),
            &p("bob"),
            Role::observer(),
        ));
        assert!(
            s.edges().any(|e| *e == edge("alice-1", "bob-1")),
            "still hears Alice"
        );
        assert!(s.edges().all(|e| e.source != c("bob-1")), "no longer heard");
        assert_eq!(
            s.subscribe(edge("bob-1", "alice-1")),
            Err(MoveError::NotPermitted)
        );
        // Receive-only withdrawal by the route owner: Bob still speaks.
        let (_, mut s) = call();
        s.permit(
            &p("bob"),
            Some(Permit {
                epoch: 1,
                may_send: true,
                may_receive: false,
            }),
        );
        assert!(s.edges().any(|e| *e == edge("bob-1", "alice-1")));
        assert!(s.edges().all(|e| e.receiver != c("bob-1")));
    }

    #[test]
    fn leave_fences_the_leaver_in_the_same_turn_and_spares_others() {
        let (mut m, mut s) = call();
        assert_eq!(
            m.attach(&mut s, &a("carol"), c("carol-1")),
            Err(Refusal::Forbidden),
            "invited is not present"
        );
        applied(m.accept(&mut s, &orig("acc2"), &a("carol"), Some(1)));
        m.attach(&mut s, &a("carol"), c("carol-1")).unwrap();
        m.subscribe(&mut s, edge("alice-1", "carol-1")).unwrap();
        let d = applied(m.leave(&mut s, &orig("l"), &a("bob"), Some(2), &p("bob")));
        let removed = removed_edges(&d.effects);
        assert!(removed.contains(&edge("alice-1", "bob-1")));
        assert!(removed.contains(&edge("bob-1", "alice-1")));
        s.publish_routes();
        let view = s.route_view().current();
        assert!(!view.admits(&c("alice-1"), &c("bob-1"), &audio()));
        assert!(view.fences_send("bob-1") && view.fences_receive("bob-1"));
        assert!(view.admits(&c("alice-1"), &c("carol-1"), &audio()));
        assert_eq!(
            d.releases,
            vec![Release {
                session: sid("s1"),
                participant: p("bob"),
                epoch: 1
            }]
        );
        assert_eq!(m.phase(), Phase::Accepted);
        assert_eq!(s.permit_of(&p("bob")), None);
    }

    #[test]
    fn revocation_removes_and_fences_at_once_and_closes_the_epoch() {
        let (mut m, mut s) = call();
        let r = revocation("bob", 1);
        let d = m.revoke(&mut s, &r);
        assert_eq!(m.presence(&p("bob")).unwrap().state, PresenceState::Removed);
        assert!(removed_edges(&d.effects).contains(&edge("alice-1", "bob-1")));
        assert!(matches!(
            d.intent.as_ref().unwrap().fact,
            Fact::ParticipantRemoved { ending: None, .. }
        ));
        assert!(d.releases.is_empty(), "the conversation already dropped it");
        s.publish_routes();
        assert!(s.route_view().current().fences_send("bob-1"));
        assert_eq!(m.revoke(&mut s, &r).intent, None, "repeat changes nothing");
        let rev = m.revision();
        assert_eq!(
            m.invite(&orig("re"), &a("alice"), Some(rev), vec![grant("bob", 1)]),
            Err(Refusal::StaleEpoch)
        );
        applied(m.invite(&orig("re2"), &a("alice"), Some(rev), vec![grant("bob", 2)]));
    }

    #[test]
    fn revocation_during_a_cut_in_flight_fences_the_sender_now() {
        use crate::moves::{MoveRequest, MoveVariant};
        use crate::session::{AdmitOutcome, Direction, TrackKey};
        let (mut m, mut s) = call();
        m.attach(&mut s, &a("bob"), c("bob-2")).unwrap();
        let rx = TrackKey {
            track: audio(),
            direction: Direction::Receive,
        };
        let AdmitOutcome::Accepted(effects) = s
            .admit(MoveRequest {
                expected_revision: 1,
                original: orig("mv").id,
                digest: "d".into(),
                variant: MoveVariant::ReplaceAttachment {
                    participant: p("bob"),
                    old: c("bob-1"),
                    new: c("bob-2"),
                },
                required: vec![rx.clone()],
                deadline: 100,
                drain: None,
                durable: false,
                successor_may_receive: [c("alice-1")].into(),
            })
            .unwrap()
        else {
            panic!()
        };
        let generation = effects
            .iter()
            .find_map(|e| match e {
                Effect::Prepare { generation, .. } => Some(*generation),
                _ => None,
            })
            .unwrap();
        s.observe_ready(&orig("mv").id, &rx, generation);
        s.begin_cut(&orig("mv").id, 10).unwrap();
        let d = m.revoke(&mut s, &revocation("bob", 1));
        assert!(
            d.effects.iter().any(|e| matches!(
                e,
                Effect::FenceSenders { senders } if senders.contains(&c("bob-1"))
            )),
            "the in-flight incumbent stops sending in this turn"
        );
        assert!(!s.attachment(&c("bob-1")).unwrap().sends);
        assert!(!s.attachment(&c("bob-2")).unwrap().sends);
    }

    #[test]
    fn revocation_fences_attachments_this_owner_did_not_record() {
        // An attachment of Bob's admitted by Session's gate directly (not
        // through this owner) still loses every route at revocation.
        let (mut m, mut s) = call();
        s.attach(c("bob-side"), p("bob")).unwrap();
        s.subscribe(edge("alice-1", "bob-side")).unwrap();
        s.subscribe(edge("bob-side", "alice-1")).unwrap();
        let d = m.revoke(&mut s, &revocation("bob", 1));
        let removed = removed_edges(&d.effects);
        assert!(removed.contains(&edge("alice-1", "bob-side")));
        assert!(removed.contains(&edge("bob-side", "alice-1")));
        assert!(!s.attachment(&c("bob-side")).unwrap().sends);
        assert_eq!(
            s.subscribe(edge("alice-1", "bob-side")),
            Err(MoveError::NotPermitted)
        );
    }

    #[test]
    fn removing_the_last_live_participant_ends_and_fences_everything() {
        let (mut m, mut s, _) = opened("alice", &[]);
        m.attach(&mut s, &a("alice"), c("alice-1")).unwrap();
        let d = m.revoke(&mut s, &revocation("alice", 1));
        assert_eq!(m.phase(), Phase::Ended(EndKind::Ended));
        assert!(d.effects.iter().any(
            |e| matches!(e, Effect::FenceRoutes { senders, .. } if senders.contains(&c("alice-1")))
        ));
        assert_eq!(
            m.end(&mut s, &orig("e"), &a("alice"), Some(1), "bye"),
            Err(Refusal::Ended)
        );
    }

    #[test]
    fn reject_by_the_last_invitee_ends_as_rejected_cancel_ends_as_cancelled() {
        let (mut m, mut s, _) = opened("alice", &["bob", "carol"]);
        let d = applied(m.reject(&mut s, &orig("r1"), &a("bob"), None, "busy"));
        assert!(matches!(
            d.intent.unwrap().fact,
            Fact::InvitationRejected { ending: None, .. }
        ));
        let d = applied(m.reject(&mut s, &orig("r2"), &a("carol"), None, "busy"));
        assert!(matches!(
            d.intent.unwrap().fact,
            Fact::InvitationRejected {
                ending: Some(Ending {
                    kind: EndKind::Rejected,
                    ..
                }),
                ..
            }
        ));
        assert_eq!(d.releases.len(), 2, "carol and the creator released");

        let (mut m, mut s, _) = opened("alice", &["bob"]);
        assert_eq!(
            m.cancel(&mut s, &orig("c"), &a("bob"), None, "x"),
            Err(Refusal::Forbidden)
        );
        applied(m.cancel(&mut s, &orig("c"), &a("alice"), None, "changed my mind"));
        assert_eq!(m.phase(), Phase::Ended(EndKind::Cancelled));
        assert_eq!(m.live_participants(), 0);
    }

    #[test]
    fn cancel_after_acceptance_needs_end() {
        let (mut m, mut s) = call();
        assert_eq!(
            m.cancel(&mut s, &orig("c"), &a("alice"), Some(1), "x"),
            Err(Refusal::WrongState)
        );
        let d = applied(m.end(&mut s, &orig("e"), &a("bob"), Some(1), "done"));
        assert_eq!(removed_edges(&d.effects).len(), 2);
        assert_eq!(s.edges().count(), 0);
        assert!(s.attachment(&c("alice-1")).is_some_and(|x| !x.sends));
        assert_eq!(s.permit_of(&p("alice")), None);
    }

    #[test]
    fn observer_cannot_be_a_source_and_promotion_reopens_sending() {
        let (mut m, mut s) = call();
        let d = applied(m.set_role(
            &mut s,
            &orig("r"),
            &a("alice"),
            Some(1),
            &p("bob"),
            Role::observer(),
        ));
        assert!(d.effects.iter().any(
            |e| matches!(e, Effect::FenceRoutes { senders, .. } if senders == &vec![c("bob-1")])
        ));
        assert!(!m.permits(&p("bob"), Permission::Send));
        assert!(m.permits(&p("bob"), Permission::Receive));
        assert_eq!(
            m.subscribe(&mut s, edge("bob-1", "alice-1")),
            Err(Refusal::Forbidden)
        );
        m.attach(&mut s, &a("bob"), c("bob-2")).unwrap();
        assert!(
            !s.attachment(&c("bob-2")).unwrap().sends,
            "an Observer attaches muted"
        );
        // Promotion: both attachments send again in this turn, no reattach.
        let d = applied(m.set_role(
            &mut s,
            &orig("r2"),
            &a("alice"),
            Some(2),
            &p("bob"),
            Role::participant(),
        ));
        assert!(d.effects.iter().any(|e| matches!(e, Effect::Hint { .. })));
        assert!(s.attachment(&c("bob-1")).unwrap().sends);
        assert!(s.attachment(&c("bob-2")).unwrap().sends);
        m.subscribe(&mut s, edge("bob-1", "alice-1")).unwrap();
        s.publish_routes();
        assert!(s
            .route_view()
            .current()
            .admits(&c("bob-1"), &c("alice-1"), &audio()));
    }

    #[test]
    fn leave_for_someone_else_needs_a_manager() {
        let (mut m, mut s) = call();
        assert_eq!(
            m.leave(&mut s, &orig("l"), &a("bob"), Some(1), &p("alice")),
            Err(Refusal::Forbidden)
        );
        let d = applied(m.leave(&mut s, &orig("l"), &a("alice"), Some(1), &p("bob")));
        assert!(matches!(
            d.intent.unwrap().fact,
            Fact::ParticipantLeft { by: Some(ref by), .. } if *by == p("alice")
        ));
    }
}
