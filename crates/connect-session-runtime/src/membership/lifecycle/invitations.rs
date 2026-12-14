//! Invitation issuance, acceptance, rejection and cancellation.
use super::*;
use connect_orchestration::typed::{
    invitation::{propose, Decision as JournalDecision},
    participant_appearance::{Event, GuardValues, ParticipantAppearance},
};

pub(super) fn check_invitation(
    presence: &Presence,
    revision: u64,
    authorized: bool,
    event: Event,
    expected: JournalDecision,
) -> Result<Arc<InvitationSource>, Refusal> {
    let source = presence.invitation.as_ref().ok_or(Refusal::WrongState)?;
    let inputs = GuardValues {
        fact_current_authority: authorized,
        event_invite_matches_fact_invite: presence.registered && source.revision <= revision,
        ..Default::default()
    };
    if presence.state != PresenceState::Invited {
        return Err(Refusal::WrongState);
    }
    let decision =
        propose(ParticipantAppearance::Invited, event, &inputs).map_err(|_| Refusal::WrongState)?;
    if decision != expected {
        return Err(Refusal::Unavailable);
    }
    Ok(source.clone())
}

impl SessionMembership {
    pub(super) fn insert_invited(
        &mut self,
        invited: Vec<Grant>,
        original: &Original,
        issuer: &IdentityId,
        revision: u64,
    ) {
        if invited.is_empty() {
            return;
        }
        let source = Arc::new(InvitationSource {
            original: original.id.clone(),
            issuer: issuer.clone(),
            revision,
        });
        for g in invited {
            self.insert(g, Some(source.clone()));
        }
    }

    /// A manager invites more participants into an existing Session.
    pub fn invite(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        invited: Vec<Grant>,
    ) -> Result<Answer, Refusal> {
        self.require_routes(session)?;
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
        self.insert_invited(invited, original, &actor.identity, self.revision() + 1);
        Ok(self.commit(
            session,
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
        self.require_routes(session)?;
        if let Some(revision) = self.begin(original, expected, false)? {
            return Ok(Answer::Replay { revision });
        }
        let participant = self.actor(actor).cloned().ok_or(Refusal::Forbidden)?;
        let target = &self.presence[&participant];
        check_invitation(
            target,
            self.revision(),
            target.identity == actor.identity,
            Event::SessionAccept,
            JournalDecision::Accept,
        )?;
        self.set_state(&participant, PresenceState::Accepted);
        let session_accepted = self.phase == Phase::Invited;
        self.phase = Phase::Accepted;
        let epoch = self.presence[&participant].epoch;
        // Acceptance can make the creator permitted too (Invited -> Accepted).
        let effects = self.publish_all(session);
        Ok(self.commit(
            session,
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
        self.require_routes(session)?;
        let optional = self.phase == Phase::Invited;
        if let Some(revision) = self.begin(original, expected, optional)? {
            return Ok(Answer::Replay { revision });
        }
        if !valid_reason(reason) {
            return Err(Refusal::InvalidRequest);
        }
        let participant = self.actor(actor).cloned().ok_or(Refusal::Forbidden)?;
        let target = &self.presence[&participant];
        check_invitation(
            target,
            self.revision(),
            target.identity == actor.identity,
            Event::SessionReject,
            JournalDecision::Reject,
        )?;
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
            session,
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
}
