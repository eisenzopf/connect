//! Invitation issuance, acceptance, rejection and cancellation.
use super::*;

impl SessionMembership {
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
}
