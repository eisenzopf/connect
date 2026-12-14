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
}
