//! Invitation issuance under the current Session manager.
use super::*;
use connect_orchestration::typed::{
    connection_selection::{GuardValues, SessionEngagement as Engagement},
    invitation,
    participant_appearance::{GuardValues as Delivery, ParticipantAppearance as Appearance},
    Refusal as ChartRefusal,
};

impl SessionMembership {
    fn reserve_invitation(
        &self,
        authorized: bool,
        expected: Option<u64>,
        targets: usize,
        fits: bool,
    ) -> Result<Engagement, Refusal> {
        let current = match self.phase {
            Phase::Ended(_) => Engagement::Ended,
            _ if self.joining.is_some() => Engagement::Ending,
            Phase::Reserved => Engagement::Absent,
            Phase::Invited => Engagement::Inviting,
            Phase::Accepted if self.grace.is_some() => Engagement::Grace,
            // A roster acceptance alone carries no media readiness witness.
            Phase::Accepted => Engagement::Negotiating,
        };
        let inputs = GuardValues {
            fact_current_authority: authorized,
            event_revision: expected,
            fact_revision: Some(self.revision()),
            fact_reserved_capacity: fits,
            ..Default::default()
        };
        invitation::reserve(current, targets, inputs).map_err(|error| match error {
            ChartRefusal::GuardRejected("currentAuthority") => Refusal::Forbidden,
            ChartRefusal::GuardRejected("currentRevision") => Refusal::StaleRevision,
            ChartRefusal::GuardRejected("finiteCapacity") => Refusal::Capacity,
            ChartRefusal::GuardRejected("hasInvitees") => Refusal::InvalidRequest,
            ChartRefusal::OutOfState
                if matches!(current, Engagement::Ending | Engagement::Ended) =>
            {
                Refusal::Ended
            }
            ChartRefusal::OutOfState => Refusal::WrongState,
            _ => Refusal::Unavailable,
        })
    }

    pub(super) fn open_phase(&self, creator: &Grant, targets: usize) -> Result<Phase, Refusal> {
        let fits = targets < self.limits.participants;
        let current = creator.epoch > self.closed_epoch(&creator.participant);
        match self.reserve_invitation(current, Some(0), targets, fits)? {
            Engagement::Negotiating => Ok(Phase::Accepted),
            Engagement::Inviting => Ok(Phase::Invited),
            _ => Err(Refusal::Unavailable),
        }
    }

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
        if let Some(revision) = self.replay_command(command)? {
            return Ok(Answer::Replay { revision });
        }
        // Replacing a disconnected grant consumes its existing capacity.
        let additional = invited
            .iter()
            .filter(|g| {
                !self
                    .presence
                    .get(&g.participant)
                    .is_some_and(|p| p.can_reinvite(g.epoch))
            })
            .count();
        let fits = additional <= self.limits.participants.saturating_sub(self.live);
        if self.reserve_invitation(self.is_manager(actor), expected, invited.len(), fits)?
            != Engagement::Negotiating
        {
            return Err(Refusal::Unavailable);
        }
        let mut seen = BTreeSet::new();
        let mut identities = BTreeSet::new();
        for g in &invited {
            self.check_grant(g)?;
            if g.identity == actor.identity || session.has_public_appearance(&g.participant) {
                return Err(Refusal::WrongState);
            }
            if self.presence.get(&g.participant).is_some_and(|prior| {
                prior.epoch > g.epoch || (prior.epoch == g.epoch && prior.identity != g.identity)
            }) {
                return Err(Refusal::StaleEpoch);
            }
            if !seen.insert(&g.participant) || !identities.insert(&g.identity) {
                return Err(Refusal::InvalidRequest);
            }
            if self.by_identity.get(&g.identity).is_some_and(|id| {
                id != &g.participant && self.state_of(id).is_some_and(PresenceState::live)
            }) {
                return Err(Refusal::WrongState);
            }
        }
        let revision = self.revision().checked_add(1).ok_or(Refusal::Capacity)?;
        let ids: Vec<(ParticipantId, u64)> = invited
            .iter()
            .map(|g| (g.participant.clone(), g.epoch))
            .collect();
        // The host acquires one grant per issue. Return the old dependency
        // with the decision so rollback keeps precisely the original grant.
        let releases = ids
            .iter()
            .filter_map(|(id, _)| self.release_of(id))
            .collect();
        self.insert_invited(invited, original, &actor.identity, revision);
        let effects = ids
            .iter()
            .flat_map(|(id, _)| self.publish(session, id))
            .collect();
        Ok(self.commit(
            session,
            command,
            None,
            Fact::ParticipantsInvited { invited: ids },
            effects,
            releases,
        ))
    }

    /// The staged owner has checked the exact writer ticket. Validate the
    /// whole addressed issue against the pre-commit owner before publishing
    /// any of its slots. An inactive older epoch has no appearance in a new one.
    pub(super) fn confirm_invitation_delivery(
        &self,
        previous: Option<&Self>,
        intent: &Intent,
        applied: bool,
    ) -> Result<(), Refusal> {
        if intent.session.as_ref() != Some(&self.session)
            || intent.conversation != self.conversation
            || intent.revision != self.revision
            || self.joining.is_some()
        {
            return Err(Refusal::WrongScope);
        }
        let invited = match (&intent.fact, previous) {
            (
                Fact::SessionOpened {
                    creator,
                    creator_epoch,
                    invited,
                    phase,
                },
                None,
            ) if intent.base_revision == 0
                && intent.revision == 0
                && self.phase == *phase
                && self.creator.as_ref().is_some_and(|(p, _)| p == creator)
                && self
                    .presence
                    .get(creator)
                    .is_some_and(|p| p.epoch == *creator_epoch) =>
            {
                if invited.is_empty() {
                    return (applied && *phase == Phase::Accepted && self.live == 1)
                        .then_some(())
                        .ok_or(Refusal::WrongState);
                }
                invited
            }
            (Fact::ParticipantsInvited { invited }, Some(old))
                if old.conversation == self.conversation
                    && old.session == self.session
                    && old.revision() == intent.base_revision
                    && old.grace_generation == self.grace_generation
                    && old.grace == self.grace
                    && old.joining.is_none()
                    && intent.base_revision.checked_add(1) == Some(intent.revision)
                    && !invited.is_empty() =>
            {
                invited
            }
            _ => return Err(Refusal::WrongState),
        };
        let mut expected_live = previous.map_or(1, |old| old.live);
        let mut seen = BTreeSet::new();
        for (id, epoch) in invited {
            let target = self.presence.get(id).ok_or(Refusal::UnknownParticipant)?;
            let source = target.invitation.as_deref().ok_or(Refusal::WrongState)?;
            let prior = previous.and_then(|old| old.presence.get(id));
            if prior.is_none_or(|p| !p.state.live()) {
                expected_live = expected_live.checked_add(1).ok_or(Refusal::Capacity)?;
            }
            let appearance = match prior {
                None => Appearance::Absent,
                Some(prior) if prior.epoch < *epoch && !prior.state.live() => Appearance::Absent,
                Some(prior) if prior.epoch != *epoch => return Err(Refusal::StaleEpoch),
                Some(prior) if prior.can_reinvite(*epoch) && prior.identity == target.identity => {
                    Appearance::Left
                }
                Some(prior) => match prior.state {
                    PresenceState::Invited => Appearance::Invited,
                    PresenceState::Accepted => Appearance::Accepted,
                    PresenceState::Left => Appearance::Left,
                    PresenceState::Removed => Appearance::Removed,
                },
            };
            let inputs = Delivery {
                event_custody_matches_fact_custody: seen.insert(id)
                    && source.original == intent.original
                    && source.revision == intent.revision
                    && self.current_issuer(&source.issuer, &source.issuer_member)
                    && target.registered
                    && target.state == PresenceState::Invited
                    && target.epoch == *epoch
                    && *epoch > self.closed_epoch(id),
                event_applied_witness: applied,
                ..Default::default()
            };
            invitation::deliver(appearance, &inputs).map_err(|_| Refusal::WrongState)?;
        }
        if expected_live != self.live {
            return Err(Refusal::WrongState);
        }
        Ok(())
    }
}
