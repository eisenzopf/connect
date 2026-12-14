//! Role changes, explicit departure, membership removal and Session end.
use super::*;

impl SessionMembership {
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
        self.require_routes(session)?;
        let mut command = Command::new(original, actor, Verb::Leave);
        if let Some(revision) = self.begin(command, expected, false)? {
            return Ok(Answer::Replay { revision });
        }
        let by = self.actor(actor).cloned();
        command.requires_manager = by.as_ref() != Some(target);
        if command.requires_manager && !self.is_manager(actor) {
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
            session,
            command,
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
        self.require_routes(session)?;
        let command = Command::new(original, actor, Verb::SetRole);
        if let Some(revision) = self.begin(command, expected, false)? {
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
            session,
            command,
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
    pub fn revoke(
        &mut self,
        session: &mut Session,
        revocation: &Revocation,
    ) -> Result<Decision, Refusal> {
        // Priority revocations can arrive before the opening grants.
        if self.phase != Phase::Reserved {
            self.require_routes(session)?;
        }
        Ok(self.revoke_current(session, revocation))
    }

    fn revoke_current(&mut self, session: &mut Session, revocation: &Revocation) -> Decision {
        let participant = &revocation.participant;
        if revocation.conversation != self.conversation
            || revocation.epoch <= self.closed_epoch(participant)
        {
            return Decision {
                revision: self.revision(),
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
                revision: self.revision(),
                ..Decision::default()
            };
        }
        self.set_state(participant, PresenceState::Removed);
        // The conversation already dropped this dependency.
        if let Some(p) = self.presence.get_mut(participant) {
            p.registered = false;
        }
        let had_public_flow = session.public_participants() > 0;
        let mut effects = self.fence(session, participant);
        if self.live == 0 || (had_public_flow && session.public_participants() == 0) {
            self.lost_last(session);
        }
        let ending = None;
        let releases = Vec::new();
        self.advance(session, &mut effects);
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
            revision: self.revision(),
            intent: Some(intent),
            effects,
            revocations: Vec::new(),
            releases,
        }
    }
}
