//! Ordinary replies resolve the invitation in this owner turn. Queued or
//! correlated replies carry the exact target selected at admission.
use super::*;
use connect_orchestration::typed::{
    invitation::{propose, Decision as JournalDecision},
    participant_appearance::{Event, GuardValues, ParticipantAppearance},
};

/// Opaque, in-memory correlation to one recipient of one invitation.
/// A token conveys no authority. The caller is checked again on every turn.
#[derive(Clone, Debug)]
pub struct PendingInvitation {
    participant: ParticipantId,
    epoch: u64,
    source: Arc<InvitationSource>,
}

impl PendingInvitation {
    pub(super) fn matches(
        &self,
        participant: &ParticipantId,
        epoch: u64,
        source: &Arc<InvitationSource>,
    ) -> bool {
        self.participant == *participant && self.epoch == epoch && Arc::ptr_eq(&self.source, source)
    }
}

pub enum InvitationReply<'a> {
    Accept,
    Reject(&'a str),
}

pub(super) fn check_invitation(
    participant: &ParticipantId,
    presence: &Presence,
    pending: Option<&PendingInvitation>,
    revision: u64,
    authorized: bool,
    event: Event,
    expected: JournalDecision,
) -> Result<Arc<InvitationSource>, Refusal> {
    if presence.state != PresenceState::Invited {
        return Err(Refusal::WrongState);
    }
    let source = presence.invitation.as_ref().ok_or(Refusal::WrongState)?;
    // A synchronous command names the slot current in this owner turn.
    // A queued response must instead name its previously captured target.
    let (id, epoch, event_source) = match pending {
        Some(input) => (&input.participant, input.epoch, &input.source),
        None => (participant, presence.epoch, source),
    };
    let inputs = GuardValues {
        fact_current_authority: authorized,
        event_invite_matches_fact_invite: presence.registered
            && source.revision <= revision
            && id == participant
            && epoch == presence.epoch
            && Arc::ptr_eq(event_source, source),
        ..Default::default()
    };
    let decision =
        propose(ParticipantAppearance::Invited, event, &inputs).map_err(|_| Refusal::WrongState)?;
    if decision != expected {
        return Err(Refusal::Unavailable);
    }
    Ok(source.clone())
}

impl SessionMembership {
    /// Capture the exact current target before queuing a reply.
    pub fn pending_invitation(&self, actor: &Actor) -> Result<PendingInvitation, Refusal> {
        let participant = self.actor(actor).ok_or(Refusal::Forbidden)?;
        let current = &self.presence[participant];
        if !current.registered || current.state != PresenceState::Invited {
            return Err(Refusal::WrongState);
        }
        let source = self.reply_source(current)?;
        Ok(PendingInvitation {
            participant: participant.clone(),
            epoch: current.epoch,
            source: source.clone(),
        })
    }

    fn reply_source<'a>(&self, target: &'a Presence) -> Result<&'a Arc<InvitationSource>, Refusal> {
        let source = target.invitation.as_ref().ok_or(Refusal::WrongState)?;
        if !self.current_issuer(&source.issuer, &source.issuer_member) {
            return Err(Refusal::Forbidden);
        }
        Ok(source)
    }

    /// Answer the invitation current at this owner turn.
    pub fn accept(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
    ) -> Result<Answer, Refusal> {
        self.decide_reply(
            session,
            original,
            actor,
            expected,
            None,
            InvitationReply::Accept,
        )
    }

    /// Reject the current invitation. If only the creator remains, the
    /// Session ends as rejected.
    pub fn reject(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        reason: &str,
    ) -> Result<Answer, Refusal> {
        self.decide_reply(
            session,
            original,
            actor,
            expected,
            None,
            InvitationReply::Reject(reason),
        )
    }

    /// Submit a queued or correlated reply, pinned to the admission target.
    pub fn reply(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        target: &PendingInvitation,
        reply: InvitationReply<'_>,
    ) -> Result<Answer, Refusal> {
        self.decide_reply(session, original, actor, expected, Some(target), reply)
    }

    fn decide_reply(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        pending: Option<&PendingInvitation>,
        reply: InvitationReply<'_>,
    ) -> Result<Answer, Refusal> {
        self.require_routes(session)?;
        let (verb, event, decision) = match reply {
            InvitationReply::Accept => {
                (Verb::Accept, Event::SessionAccept, JournalDecision::Accept)
            }
            InvitationReply::Reject(_) => {
                (Verb::Reject, Event::SessionReject, JournalDecision::Reject)
            }
        };
        let command = Command {
            pending,
            ..Command::new(original, actor, verb)
        };
        let optional = verb == Verb::Reject && self.phase == Phase::Invited;
        if let Some(revision) = self.begin(command, expected, optional)? {
            return Ok(Answer::Replay { revision });
        }
        if matches!(reply, InvitationReply::Reject(reason) if !valid_reason(reason)) {
            return Err(Refusal::InvalidRequest);
        }
        let participant = self.actor(actor).cloned().ok_or(Refusal::Forbidden)?;
        let target = &self.presence[&participant];
        self.reply_source(target)?;
        let source = check_invitation(
            &participant,
            target,
            pending,
            self.revision(),
            target.identity == actor.identity,
            event,
            decision,
        )?;
        match reply {
            InvitationReply::Accept => self.accepted(session, command, participant, source),
            InvitationReply::Reject(reason) => {
                self.rejected(session, command, participant, source, reason)
            }
        }
    }

    fn accepted(
        &mut self,
        session: &mut Session,
        command: Command<'_>,
        participant: ParticipantId,
        source: Arc<InvitationSource>,
    ) -> Result<Answer, Refusal> {
        self.set_state(&participant, PresenceState::Accepted);
        let session_accepted = self.phase == Phase::Invited;
        self.phase = Phase::Accepted;
        let epoch = self.presence[&participant].epoch;
        // Acceptance can make the creator permitted too (Invited -> Accepted).
        let effects = self.publish_all(session);
        Ok(self.commit(
            session,
            command,
            None,
            Fact::InvitationAccepted {
                source,
                participant,
                epoch,
                session_accepted,
            },
            effects,
            Vec::new(),
        ))
    }

    fn rejected(
        &mut self,
        session: &mut Session,
        command: Command<'_>,
        participant: ParticipantId,
        source: Arc<InvitationSource>,
        reason: &str,
    ) -> Result<Answer, Refusal> {
        // Captured before any state changes: a rejection that ends the
        // Session is still read by everybody who was in it, as an end is.
        let before = self.audience(Some(&participant));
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
        let ended = ending.is_some();
        let mut answer = self.commit(
            session,
            command,
            Some(&participant),
            Fact::InvitationRejected {
                source,
                participant: participant.clone(),
                epoch,
                ending,
            },
            effects,
            releases,
        );
        if let (true, Answer::Applied(decision)) = (ended, &mut answer) {
            if let Some(intent) = decision.intent.as_mut() {
                intent.audience = before;
            }
        }
        Ok(answer)
    }
}
