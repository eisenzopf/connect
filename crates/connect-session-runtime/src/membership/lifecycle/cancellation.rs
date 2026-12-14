//! Capture the journal recipients and the narrower set of outstanding
//! invitations in one owner turn, before ending releases the appearances.
use super::*;
use connect_orchestration::typed::{
    invitation::Decision as JournalDecision, participant_appearance::Event,
};

/// Current authenticated conversation member and command data supplied by
/// ingress. The host supplies the journal timestamp, in Unix seconds.
pub struct CancelInvitation<'a> {
    pub by: &'a ParticipantId,
    pub epoch: u64,
    pub reason_code: u16,
    pub reason: &'a str,
    pub cancelled_at: i64,
}

/// The Session-scoped invitation original. The writer resolves its own
/// invitation ID from the issuer and original, never from the cancel command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvitationSource {
    pub original: OriginalId,
    pub issuer: IdentityId,
    /// Managers with an explicit scope may issue without a Session presence.
    pub issuer_member: Option<(ParticipantId, u64)>,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionMember {
    pub participant: ParticipantId,
    pub identity: IdentityId,
    pub epoch: u64,
}

/// The reason text lives in the accompanying [`Ending`]. A prior decline
/// leaves the original journal audience intact but consumes that invitation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CancelledInvitations {
    pub by: SessionMember,
    pub reason_code: u16,
    pub cancelled_at: i64,
    recipients: Vec<(SessionMember, Option<Arc<InvitationSource>>)>,
}

impl CancelledInvitations {
    /// Audience ceiling in participant order. The writer must still validate
    /// the current conversation epochs, including any released appearances.
    pub fn members(&self) -> impl Iterator<Item = &SessionMember> {
        self.recipients.iter().map(|(m, _)| m)
    }

    /// Only these exact targets may receive a correlated notification after
    /// confirmed commit and fresh recipient authorization.
    pub fn pending(&self) -> impl Iterator<Item = (&SessionMember, &InvitationSource)> {
        self.recipients
            .iter()
            .filter_map(|(m, source)| source.as_deref().map(|source| (m, source)))
    }

    pub(super) fn audience(&self) -> Vec<IdentityId> {
        let mut identities: Vec<_> = self.members().map(|m| m.identity.clone()).collect();
        identities.sort_unstable();
        identities.dedup();
        identities
    }
}

impl SessionMembership {
    /// A manager may withdraw the Session only before the first acceptance.
    /// This is the owner's proposed journal intent. It carries no applied
    /// witness and cannot itself authorize a delivery.
    pub fn cancel(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        request: CancelInvitation<'_>,
    ) -> Result<Answer, Refusal> {
        self.require_routes(session)?;
        if !self.is_manager(actor) || self.actor(actor) != Some(request.by) {
            return Err(Refusal::Forbidden);
        }
        let by = &self.presence[request.by];
        if by.epoch != request.epoch || by.identity != actor.identity {
            return Err(Refusal::Forbidden);
        }
        let command = Command::new(original, actor, Verb::Cancel);
        if let Some(revision) = self.begin(command, expected, self.phase == Phase::Invited)? {
            return Ok(Answer::Replay { revision });
        }
        if !valid_reason(request.reason) || request.cancelled_at <= 0 {
            return Err(Refusal::InvalidRequest);
        }
        if self.phase != Phase::Invited {
            return Err(Refusal::WrongState);
        }
        let invitations = Box::new(self.cancelled_invitations(actor, &request)?);
        let (ending, effects, releases) = self.finish(session, EndKind::Cancelled, request.reason);
        Ok(self.commit(
            session,
            command,
            None,
            Fact::Cancelled {
                ending,
                invitations,
            },
            effects,
            releases,
        ))
    }

    fn cancelled_invitations(
        &self,
        actor: &Actor,
        request: &CancelInvitation<'_>,
    ) -> Result<CancelledInvitations, Refusal> {
        let mut recipients = Vec::with_capacity(self.presence.len());
        let authorized = self.is_manager(actor);
        for (id, presence) in &self.presence {
            if presence.state == PresenceState::Removed || presence.epoch <= self.closed_epoch(id) {
                continue;
            }
            let member = SessionMember {
                participant: id.clone(),
                identity: presence.identity.clone(),
                epoch: presence.epoch,
            };
            let pending = match presence.state {
                PresenceState::Invited => Some(replies::check_invitation(
                    id,
                    presence,
                    None,
                    self.revision(),
                    authorized,
                    Event::SessionCancel,
                    JournalDecision::Cancel,
                )?),
                _ => None,
            };
            recipients.push((member, pending));
        }
        recipients.sort_unstable_by(|a, b| a.0.participant.cmp(&b.0.participant));
        let fact = CancelledInvitations {
            by: SessionMember {
                participant: request.by.clone(),
                identity: actor.identity.clone(),
                epoch: request.epoch,
            },
            reason_code: request.reason_code,
            cancelled_at: request.cancelled_at,
            recipients,
        };
        if fact.pending().next().is_none() {
            return Err(Refusal::WrongState);
        }
        Ok(fact)
    }
}
