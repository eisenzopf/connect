use super::*;

impl SessionMembership {
    /// A controlled Session host can stage a paired decision with no
    /// publication of its provisional roster or routes.
    #[cfg(feature = "test-support")]
    pub fn preview_for_test(&self, session: &Session) -> Result<(Self, Session), Refusal> {
        self.preview(session)
    }

    /// Integration-test fixtures only (feature `test-support`, never on in
    /// production): take one decision directly, without a journal proposal.
    #[cfg(feature = "test-support")]
    pub fn decide_for_test(
        &mut self,
        session: &mut Session,
        request: &MembershipRequest,
    ) -> Result<Answer, Refusal> {
        let reserved = request.in_window(session)?.is_some();
        request.decide(self, session, reserved)
    }
}

impl MembershipRequest {
    /// The record of a handoff that already happened. It takes nobody's
    /// consent and gives nobody a right, so a later removal can't undo it.
    pub(crate) fn confirms_handoff(&self) -> bool {
        matches!(
            self.action,
            MembershipAction::ConfirmTopology {
                handoff: Some(_),
                ..
            }
        )
    }

    /// The published handoff cut whose reservation this exact confirmation
    /// commits: same move, same attempt, base `expected`.
    pub(super) fn reserved(&self, session: &Session) -> Option<crate::CutAttempt> {
        match (&self.action, self.expected) {
            (
                MembershipAction::ConfirmTopology {
                    handoff: Some(_),
                    reservation: Some(attempt),
                },
                Some(base),
            ) if session.reserved_for(attempt, base) => Some(attempt.clone()),
            _ => None,
        }
    }

    /// While a published handoff holds the next revision, only its own
    /// confirmation may be staged. Nothing else may build on that revision.
    pub(super) fn in_window(
        &self,
        session: &Session,
    ) -> Result<Option<crate::CutAttempt>, Refusal> {
        let reserved = self.reserved(session);
        if session.handoff_reservation.is_some() && reserved.is_none() {
            return Err(Refusal::StaleRevision);
        }
        Ok(reserved)
    }

    pub(super) fn decide(
        &self,
        roster: &mut SessionMembership,
        session: &mut Session,
        reserved: bool,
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
            MembershipAction::End {
                reason_code,
                reason,
            } => {
                match roster.begin_end(session, original, actor, expected, *reason_code, reason)? {
                    EndDispatch::Replay { revision } => Ok(Answer::Replay { revision }),
                    EndDispatch::Join { ticket, .. } => roster.project_end(session, &ticket),
                }
            }
            MembershipAction::ConfirmTopology { handoff, .. } => {
                let command = Command::new(original, actor, Verb::ConfirmTopology);
                // A reserved handoff already holds `expected + 1`.
                let expected = if reserved {
                    expected.and_then(|base| base.checked_add(1))
                } else {
                    expected
                };
                if let Some(revision) = roster.begin(command, expected, false)? {
                    return Ok(Answer::Replay { revision });
                }
                if roster.phase != Phase::Accepted || roster.actor(actor).is_none() {
                    return Err(Refusal::Forbidden);
                }
                let mut departed = None;
                let mut releases = Vec::new();
                let mut effects = Vec::new();
                if let Some((incoming, into, role, outgoing, from, leave)) = handoff {
                    if incoming == outgoing {
                        return Err(Refusal::WrongScope);
                    }
                    for (id, epoch) in [(incoming, into), (outgoing, from)] {
                        if roster
                            .presence(id)
                            .is_none_or(|m| m.state != PresenceState::Accepted || m.epoch != *epoch)
                        {
                            return Err(Refusal::StaleEpoch);
                        }
                    }
                    roster
                        .presence
                        .get_mut(incoming)
                        .ok_or(Refusal::Forbidden)?
                        .role = role.clone();
                    roster
                        .presence
                        .get_mut(outgoing)
                        .ok_or(Refusal::Forbidden)?
                        .role = Role::new("observer").map_err(|_| Refusal::InvalidRequest)?;
                    if *leave {
                        roster.set_state(outgoing, PresenceState::Left);
                        effects.extend(roster.fence(session, outgoing));
                        releases.extend(roster.release_of(outgoing));
                        departed = Some(outgoing.clone());
                    }
                }
                let fact = Fact::TopologyConfirmed {
                    departed: departed.clone(),
                };
                Ok(if reserved {
                    roster.commit_reserved(
                        session,
                        command,
                        departed.as_ref(),
                        fact,
                        effects,
                        releases,
                    )
                } else {
                    roster.commit(session, command, departed.as_ref(), fact, effects, releases)
                })
            }
            MembershipAction::Parameters { codec } => {
                let mut command = Command::new(original, actor, Verb::Parameters);
                // A present member adds media for everybody. The service has
                // already asked for that member's own acceptance of it.
                let present = roster
                    .actor(actor)
                    .is_some_and(|id| roster.state_of(id) == Some(PresenceState::Accepted));
                command.requires_manager = *codec || !present;
                if let Some(revision) = roster.begin(command, expected, false)? {
                    return Ok(Answer::Replay { revision });
                }
                // A codec change needs no place in the Session. An added
                // medium still does.
                let by = if *codec {
                    roster.deciding_member(actor).map(|by| by.participant)
                } else {
                    roster.actor(actor).cloned()
                }
                .ok_or(Refusal::Forbidden)?;
                use connect_orchestration::typed::connection_selection::{
                    step, Event, GuardValues, SessionEngagement, State,
                };
                use connect_orchestration::Effect;
                // Before media starts, in grace and for a codec only a manager.
                let authority = roster.is_manager(actor)
                    || (!command.requires_manager
                        && roster.chart_engagement() == SessionEngagement::Active);
                if !authority {
                    return Err(Refusal::Forbidden);
                }
                let event = if *codec {
                    Event::SessionUpdateRenegotiate
                } else {
                    Event::SessionUpdateUpgrade
                };
                let inputs = GuardValues {
                    fact_current_authority: authority,
                    event_revision: expected,
                    fact_revision: Some(roster.revision()),
                    fact_compatible: roster.phase == Phase::Accepted,
                    ..Default::default()
                };
                let (_, row) = step(
                    State {
                        session_engagement: roster.chart_engagement(),
                        ..Default::default()
                    },
                    event,
                    &inputs,
                )
                .map_err(|_| Refusal::WrongState)?;
                if row.effects != [Effect::AdapterPrepareSessionParameters] {
                    return Err(Refusal::WrongState);
                }
                // The service must witness the prepared policy against the
                // exact stage before the journal can accept this intent.
                Ok(roster.commit(
                    session,
                    command,
                    None,
                    Fact::SessionPolicyChanged { by, codec: *codec },
                    Vec::new(),
                    Vec::new(),
                ))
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
            started: self.started,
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
        if self.end_fence.is_none() && session.fenced_for_end() {
            return Err(Refusal::Ended);
        }
        self.check_written(session)
    }

    /// What the journal already holds still applies after the server's own
    /// fence. Without it the roster could not follow, nor record that end.
    fn check_written(&self, session: &Session) -> Result<(), Refusal> {
        let intent = self.decision.intent.as_ref().ok_or(Refusal::Unavailable)?;
        if self.revoked {
            return Err(Refusal::Forbidden);
        }
        if let Some(token) = &self.end_fence {
            if !session.awaiting_terminal_commit()
                || !session
                    .terminal_commit
                    .as_ref()
                    .is_some_and(|held| Arc::ptr_eq(token, held))
            {
                return Err(Refusal::Unavailable);
            }
        }
        if matches!(intent.fact, Fact::SessionOpened { .. }) {
            if !session.can_claim_membership(intent.conversation.as_str(), intent.base_revision) {
                return Err(Refusal::WrongScope);
            }
        } else if session.topology_revision() != intent.base_revision
            && !self
                .reserved
                .as_ref()
                .is_some_and(|attempt| session.reserved_for(attempt, intent.base_revision))
        {
            return Err(Refusal::StaleRevision);
        }
        Ok(())
    }

    pub(super) fn publish(
        mut self,
        session: &mut Session,
        current: &mut SessionMembership,
    ) -> Result<Decision, Refusal> {
        match &current.joining {
            Some(Joining::Interrupted(_) | Joining::Failed(_)) if self.end_fence.is_none() => {
                self.check_written(session)?
            }
            _ => self.check_base(session)?,
        }
        if self.end_fence.is_some() {
            session.terminal_commit = None;
        }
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
            Fact::InvitationAccepted { .. } => {
                candidate.confirm_acceptance(current, intent, true)?;
            }
            _ => {}
        }
        // A start may have committed after this preview. Never roll it back.
        candidate.started = current.started;
        candidate.routes = Arc::downgrade(&session.route_view());
        let effects = &mut self.decision.effects;
        let had_public = session.public_participants() > 0;
        if matches!(candidate.phase, Phase::Ended(_)) {
            effects.extend(session.end());
        } else {
            candidate.grace = current.grace.clone();
            candidate.grace_generation = current.grace_generation;
            // The server may have ended the Session while this was written.
            candidate.joining = current.joining.take();
            // Media observations can arrive between stage and acknowledgement.
            // Carry only connections of the same still-current appearance.
            candidate.connections.clear();
            for (id, p) in &mut candidate.presence {
                p.connections.clear();
                if let Some(live) = current.presence(id).filter(|old| {
                    p.state == PresenceState::Accepted
                        && old.state == PresenceState::Accepted
                        && p.identity == old.identity
                        && p.epoch == old.epoch
                }) {
                    p.appearance = live.appearance;
                    for connection in &live.connections {
                        p.connections.insert(connection.clone());
                        candidate.connections.insert(connection.clone(), id.clone());
                    }
                }
            }
        }
        effects.extend(candidate.publish_all(session));
        if let Fact::ParticipantLeft { participant, .. }
        | Fact::TopologyConfirmed {
            departed: Some(participant),
        } = &intent.fact
        {
            // An invitation to come back may keep the membership epoch.
            session.hushed.remove(&Some(participant.clone()));
            if let Some(before) = current.presence(participant) {
                for id in &before.connections {
                    effects.extend(session.detach(id));
                }
            }
            // A grace timer depends on actual public flow at publication, or
            // on nobody being left who could still bring one.
            // Never retain the isolated preview's clock or route handle.
            if candidate.deserted() || (had_public && session.public_participants() == 0) {
                candidate.lost_last(session, true);
            }
        }
        if self.reserved.is_some() {
            // The handoff's revision is now the journal's.
            session.handoff_reservation = None;
        }
        effects.extend(session.install_topology_revision(intent.revision));
        *current = self.roster;
        Ok(*self.decision)
    }
}

impl Proposal {
    /// The private roster may have simulated an applied role or leave to
    /// construct the intent. The live owner is still preparing until the
    /// writer commits. Only definitive non-application may retire its update.
    pub(super) fn refuse_update(
        &self,
        stamp: &MembershipStamp,
        evidence: Disposal,
    ) -> Result<(), Refusal> {
        use connect_orchestration::typed::connection_selection::{
            step, Event, GuardValues, SessionUpdate, State,
        };
        let not_applied = match evidence {
            Disposal::NeverSubmitted => !self.submitted,
            Disposal::Writer(result) => self.submitted && result == MembershipWrite::RolledBack,
        };
        if !not_applied {
            return Err(Refusal::WrongState);
        }
        let intent = self.decision.intent.as_ref().ok_or(Refusal::Unavailable)?;
        if !matches!(
            intent.fact,
            Fact::SessionPolicyChanged { .. }
                | Fact::SessionRoleChanged { .. }
                | Fact::ParticipantLeft { ending: None, .. }
        ) {
            return Ok(());
        }
        let (next, row) = step(
            State {
                session_update: SessionUpdate::Preparing,
                ..Default::default()
            },
            Event::SessionUpdateRefused,
            &GuardValues {
                event_custody_matches_fact_custody: Arc::ptr_eq(&self.stamp.0, &stamp.0)
                    && intent.original == stamp.original().id
                    && intent.session.as_ref() == Some(&self.roster.session)
                    && intent.conversation == self.roster.conversation
                    && intent.revision == self.roster.revision,
                event_definitely_not_applied: not_applied,
                ..Default::default()
            },
        )
        .map_err(|_| Refusal::WrongState)?;
        if next.session_update != SessionUpdate::Idle
            || !row.effects.is_empty()
            || row.id != "ORCH-SESSION-UPDATE/failed"
        {
            return Err(Refusal::WrongState);
        }
        #[cfg(test)]
        stamp.0.refusal_row.set(row.id).unwrap();
        Ok(())
    }
}
