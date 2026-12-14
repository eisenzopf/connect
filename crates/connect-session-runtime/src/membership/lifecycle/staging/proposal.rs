use super::*;

impl MembershipRequest {
    pub(super) fn decide(
        &self,
        roster: &mut SessionMembership,
        session: &mut Session,
    ) -> Result<Answer, Refusal> {
        let original = &self.original;
        let actor = &self.actor;
        let expected = self.expected;
        match &self.action {
            MembershipAction::Open { creator, invited } => {
                if actor.identity != creator.identity {
                    return Err(Refusal::Forbidden);
                }
                if expected.is_some_and(|revision| revision != 0) {
                    return Err(Refusal::StaleRevision);
                }
                roster.open(session, original, creator.clone(), invited.clone())
            }
            MembershipAction::Invite { invited } => {
                roster.invite(session, original, actor, expected, invited.clone())
            }
            MembershipAction::Accept => roster.accept(session, original, actor, expected),
            MembershipAction::Reject { reason } => {
                roster.reject(session, original, actor, expected, reason)
            }
            MembershipAction::Reply { target, reject } => roster.reply(
                session,
                original,
                actor,
                expected,
                target,
                reject
                    .as_deref()
                    .map_or(InvitationReply::Accept, InvitationReply::Reject),
            ),
            MembershipAction::Cancel {
                by,
                epoch,
                reason_code,
                reason,
                cancelled_at,
            } => roster.cancel(
                session,
                original,
                actor,
                expected,
                CancelInvitation {
                    by,
                    epoch: *epoch,
                    reason_code: *reason_code,
                    reason,
                    cancelled_at: *cancelled_at,
                },
            ),
            MembershipAction::Leave { target } => {
                roster.leave(session, original, actor, expected, target)
            }
            MembershipAction::Role { target, role } => {
                roster.set_role(session, original, actor, expected, target, role.clone())
            }
        }
    }
}

impl SessionMembership {
    pub(super) fn preview(&self, live: &Session) -> Result<(Self, Session), Refusal> {
        if self.joining.is_some() {
            return Err(Refusal::Ended);
        }
        let mut session = Session::with_model(live.model(), 1);
        session.at(live.owner_tick());
        let revision = self.revision();
        if self.phase == Phase::Reserved {
            if !live.can_claim_membership(self.conversation.as_str(), revision) {
                return Err(Refusal::WrongScope);
            }
        } else {
            self.require_routes(live)?;
            if !session.claim_membership(self.conversation.as_str(), revision) {
                return Err(Refusal::WrongScope);
            }
        }
        let owner = Self {
            conversation: self.conversation.clone(),
            session: self.session.clone(),
            creator: self.creator.clone(),
            phase: self.phase,
            routes: if self.phase == Phase::Reserved {
                std::sync::Weak::new()
            } else {
                Arc::downgrade(&session.route_view())
            },
            grace: self.grace.clone(),
            grace_generation: self.grace_generation,
            joining: None,
            ending: self.ending.clone(),
            revision,
            presence: self.presence.clone(),
            by_identity: self.by_identity.clone(),
            connections: self.connections.clone(),
            closed: self.closed.clone(),
            live: self.live,
            scoped_originals: true,
            originals: self.originals.clone(),
            limits: self.limits,
        };
        Ok((owner, session))
    }

    pub(super) fn recipients(&self, intent: &Intent) -> Result<Vec<SessionMember>, Refusal> {
        // An invitation cannot alias a different participant to an existing
        // identity. The captured address must resolve to exactly one epoch.
        for (id, presence) in &self.presence {
            if presence.state.live() && self.by_identity.get(&presence.identity) != Some(id) {
                return Err(Refusal::Conflict);
            }
        }
        intent
            .audience
            .iter()
            .map(|identity| {
                let (participant, epoch) =
                    self.issuer_member(identity).ok_or(Refusal::Forbidden)?;
                if epoch <= self.closed_epoch(&participant)
                    || self.presence[&participant].identity != *identity
                {
                    return Err(Refusal::Forbidden);
                }
                Ok(SessionMember {
                    identity: identity.clone(),
                    participant,
                    epoch,
                })
            })
            .collect()
    }
}

impl Proposal {
    pub(super) fn check_base(&self, session: &Session) -> Result<(), Refusal> {
        let intent = self.decision.intent.as_ref().ok_or(Refusal::Unavailable)?;
        if self.revoked {
            return Err(Refusal::Forbidden);
        }
        if session.fenced_for_end() {
            return Err(Refusal::Ended);
        }
        if matches!(intent.fact, Fact::SessionOpened { .. }) {
            if !session.can_claim_membership(intent.conversation.as_str(), intent.base_revision) {
                return Err(Refusal::WrongScope);
            }
        } else if session.topology_revision() != intent.base_revision {
            return Err(Refusal::StaleRevision);
        }
        Ok(())
    }

    pub(super) fn publish(
        mut self,
        session: &mut Session,
        current: &mut SessionMembership,
    ) -> Result<Decision, Refusal> {
        self.check_base(session)?;
        let intent = self.decision.intent.as_ref().ok_or(Refusal::Unavailable)?;
        let candidate = &mut self.roster;
        match &intent.fact {
            Fact::SessionOpened { .. } => {
                candidate.confirm_invitation_delivery(None, intent, true)?;
                if !session.claim_membership(intent.conversation.as_str(), intent.revision) {
                    return Err(Refusal::WrongScope);
                }
            }
            Fact::ParticipantsInvited { .. } => {
                candidate.confirm_invitation_delivery(Some(current), intent, true)?;
            }
            _ => {}
        }
        candidate.routes = Arc::downgrade(&session.route_view());
        let effects = &mut self.decision.effects;
        let had_public = session.public_participants() > 0;
        if matches!(candidate.phase, Phase::Ended(_)) {
            effects.extend(session.end());
        } else {
            candidate.grace = current.grace.clone();
            candidate.grace_generation = current.grace_generation;
        }
        effects.extend(candidate.publish_all(session));
        if let Fact::ParticipantLeft { participant, .. } = &intent.fact {
            if let Some(before) = current.presence(participant) {
                for id in &before.connections {
                    effects.extend(session.detach(id));
                }
            }
            // A grace timer depends on actual public flow at publication.
            // Never retain the isolated preview's clock or route handle.
            if candidate.live == 0 || (had_public && session.public_participants() == 0) {
                candidate.lost_last(session);
            }
        }
        effects.extend(session.install_topology_revision(intent.revision));
        *current = self.roster;
        Ok(*self.decision)
    }
}
