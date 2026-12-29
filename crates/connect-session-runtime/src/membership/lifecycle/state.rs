//! Revision and grant checks, audience capture, and same-turn route fences.
use super::*;

impl SessionMembership {
    pub(super) fn insert(&mut self, grant: Grant, invitation: Option<Arc<InvitationSource>>) {
        let state = if invitation.is_some() {
            PresenceState::Invited
        } else {
            PresenceState::Accepted
        };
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
                invitation,
                appearance: None,
                connections: BTreeSet::new(),
                registered: true,
            },
        );
    }

    pub(super) fn set_state(&mut self, participant: &ParticipantId, state: PresenceState) {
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
        if state != PresenceState::Invited {
            p.invitation = None;
        }
    }

    /// The actor's participant, if its presence is under an open epoch.
    pub(super) fn actor(&self, actor: &Actor) -> Option<&ParticipantId> {
        self.by_identity.get(&actor.identity).filter(|p| {
            let m = &self.presence[*p];
            m.identity == actor.identity && m.epoch > self.closed_epoch(p)
        })
    }

    pub(super) fn state_of(&self, participant: &ParticipantId) -> Option<PresenceState> {
        self.presence.get(participant).map(|p| p.state)
    }

    pub(super) fn audience(&self, extra: Option<&ParticipantId>) -> Vec<IdentityId> {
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

    pub(super) fn intent(
        &self,
        original: &OriginalId,
        extra: Option<&ParticipantId>,
        fact: Fact,
    ) -> Intent {
        Intent {
            original: original.clone(),
            conversation: self.conversation.clone(),
            session: Some(self.session.clone()),
            base_revision: self.revision.saturating_sub(1),
            revision: self.revision,
            audience: match &fact {
                Fact::Cancelled { invitations, .. } => invitations.audience(),
                Fact::SessionEnded { recipients, .. } => {
                    recipients.iter().map(|m| m.identity.clone()).collect()
                }
                _ => self.audience(extra),
            },
            fact,
        }
    }

    /// Replay, end and expected-revision checks. `optional` allows an absent
    /// expected revision (reject and cancel of an unaccepted invitation).
    pub(super) fn begin(
        &self,
        command: Command<'_>,
        expected: Option<u64>,
        optional: bool,
    ) -> Result<Option<u64>, Refusal> {
        if let Some(revision) = self.replay_command(command)? {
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
            Some(v) if v == self.revision() => Ok(None),
            _ => Err(Refusal::StaleRevision),
        }
    }

    pub(super) fn advance(&mut self, session: &mut Session, effects: &mut Vec<Effect>) {
        self.revision = session.topology_revision() + 1;
        effects.extend(session.install_topology_revision(self.revision));
    }

    pub(super) fn commit(
        &mut self,
        session: &mut Session,
        command: Command<'_>,
        extra: Option<&ParticipantId>,
        fact: Fact,
        mut effects: Vec<Effect>,
        releases: Vec<Release>,
    ) -> Answer {
        self.advance(session, &mut effects);
        self.record_command(command, &fact);
        let intent = self.intent(&command.original.id, extra, fact);
        Answer::from(Decision {
            revision: self.revision,
            intent: Some(intent),
            effects,
            revocations: Vec::new(),
            releases,
        })
    }

    /// Commit at the revision a published handoff already reserved.
    pub(super) fn commit_reserved(
        &mut self,
        session: &mut Session,
        command: Command<'_>,
        extra: Option<&ParticipantId>,
        fact: Fact,
        effects: Vec<Effect>,
        releases: Vec<Release>,
    ) -> Answer {
        self.revision = session.topology_revision();
        self.record_command(command, &fact);
        let intent = self.intent(&command.original.id, extra, fact);
        Answer::from(Decision {
            revision: self.revision,
            intent: Some(intent),
            effects,
            revocations: Vec::new(),
            releases,
        })
    }

    pub(super) fn release_of(&mut self, participant: &ParticipantId) -> Option<Release> {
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
    pub(super) fn desired_permit(&self, participant: &ParticipantId) -> Option<Permit> {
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
    pub(super) fn publish(
        &self,
        session: &mut Session,
        participant: &ParticipantId,
    ) -> Vec<Effect> {
        let desired = self.desired_permit(participant);
        if session.permit_of(participant) == desired {
            return Vec::new();
        }
        session.permit_at(participant, desired, self.revision())
    }

    pub(super) fn publish_all(&self, session: &mut Session) -> Vec<Effect> {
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
    pub(super) fn fence(
        &mut self,
        session: &mut Session,
        participant: &ParticipantId,
    ) -> Vec<Effect> {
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
    pub(super) fn finish(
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

    pub(super) fn check_grant(&self, g: &Grant) -> Result<(), Refusal> {
        if g.conversation != self.conversation || g.session != self.session {
            return Err(Refusal::WrongScope);
        }
        if g.epoch <= self.closed_epoch(&g.participant) {
            return Err(Refusal::StaleEpoch);
        }
        if self.presence.get(&g.participant).is_some_and(|p| {
            p.state.live() && !(p.can_reinvite(g.epoch) && p.identity == g.identity)
        }) {
            return Err(Refusal::WrongState);
        }
        Ok(())
    }
}
