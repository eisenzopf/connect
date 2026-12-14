//! Invitation issuance under the current Session manager.
use super::*;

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
            issuer_member: self.issuer_member(issuer),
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
        let command = Command::new(original, actor, Verb::Invite);
        if let Some(revision) = self.begin(command, expected, false)? {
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
            command,
            None,
            Fact::ParticipantsInvited { invited: ids },
            Vec::new(),
            Vec::new(),
        ))
    }
}
