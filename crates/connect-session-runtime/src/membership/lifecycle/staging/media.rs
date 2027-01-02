//! Physical observations must share the same owner turn as membership.
//! A registry cannot publish a permit or a new topology over an owned roster.
use super::*;

impl SessionMembership {
    /// Apply a verified, committed SessionStarted receipt to the matching
    /// roster. A partially ready public set does not establish activation.
    pub fn confirm_start(
        &mut self,
        routes: &Session,
        conversation: &str,
        session: &str,
        revision: u64,
    ) -> Result<(), Refusal> {
        self.require_routes(routes)?;
        if self.conversation.as_str() != conversation || self.session.as_str() != session {
            return Err(Refusal::WrongScope);
        }
        if self.revision() != revision {
            return Err(Refusal::StaleRevision);
        }
        if self.started || self.phase != Phase::Accepted || self.joining.is_some() {
            return Err(Refusal::WrongState);
        }
        self.started = true;
        Ok(())
    }
}

impl Session {
    /// Fold the confirmed SessionStarted receipt in source order. A roster
    /// acceptance or a device attachment cannot supply this observation.
    pub fn confirm_member_start(
        &mut self,
        conversation: &str,
        session: &str,
        revision: u64,
    ) -> Result<(), Refusal> {
        self.with_membership(|owner, routes| {
            owner.current()?;
            owner
                .live
                .confirm_start(routes, conversation, session, revision)?;
            Ok(())
        })
    }

    /// Fold the confirmed lifecycle receipt in source order on publication
    /// and recovery. A disconnected participant can still reconnect under
    /// its original grant until a fresh invitation actually commits.
    pub fn confirm_member_appearance(
        &mut self,
        participant: &ParticipantId,
        epoch: u64,
        change: AppearanceChange,
    ) -> Result<(), Refusal> {
        self.with_membership(|owner, _| {
            owner.current()?;
            let presence = owner
                .live
                .presence
                .get_mut(participant)
                .ok_or(Refusal::UnknownParticipant)?;
            if presence.epoch != epoch {
                return Err(Refusal::StaleEpoch);
            }
            if presence.state != PresenceState::Accepted
                || (presence.appearance == Some(AppearanceChange::Joined))
                    != (change == AppearanceChange::Left)
            {
                return Err(Refusal::WrongState);
            }
            presence.appearance = Some(change);
            Ok(())
        })
    }

    /// A physical fence invalidates a queued appearance even when another
    /// device remains online. A confirmed cut can also arm a new grace timer.
    pub fn delivery_fence(&self) -> Option<(&crate::SessionId, (usize, u64))> {
        let roster = &self.roster.as_ref()?.live;
        Some((
            roster.session(),
            (self.fence_count(), roster.grace_generation),
        ))
    }

    pub fn has_membership_owner(&self) -> bool {
        self.roster.is_some()
    }

    pub fn check_member_device(
        &self,
        participant: &ParticipantId,
        epoch: u64,
        conversation: &str,
        revision: u64,
        identity: Option<&str>,
    ) -> Result<(), MoveError> {
        let owner = self.roster.as_ref().ok_or(MoveError::NotPermitted)?;
        let roster = owner.current().map_err(|_| MoveError::NotPermitted)?;
        if roster.conversation().as_str() != conversation
            || roster.revision() != revision
            || self.topology_revision() != revision
        {
            return Err(MoveError::Conflict);
        }
        if !roster.permits(participant, Permission::Receive)
            || self
                .permit_of(participant)
                .is_none_or(|p| p.epoch != epoch || !p.may_receive)
            || roster.presence(participant).is_none_or(|p| {
                p.epoch != epoch || identity.is_some_and(|id| id != p.identity.as_str())
            })
        {
            return Err(MoveError::NotPermitted);
        }
        Ok(())
    }

    fn with_membership<T>(
        &mut self,
        f: impl FnOnce(&mut Owner, &mut Self) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        let mut owner = self.roster.take().ok_or(Refusal::WrongScope)?;
        let result = f(&mut owner, self);
        self.roster = Some(owner);
        result
    }
    /// Bind an explicit end to the live roster and physical incarnation.
    /// Only this proposal may clear the terminal fence after its receipt.
    pub fn reserve_staged_end(
        &mut self,
        stamp: &MembershipStamp,
        actor: &Actor,
        expected: Option<u64>,
    ) -> Result<EndTurn, Refusal> {
        self.reserve_owned_end(stamp, actor, expected, None)
    }

    /// The installed host holds the original route and its current grant.
    /// The staged ticket pins the owner, attempt and immutable command digest.
    pub fn reserve_staged_shutdown(
        &mut self,
        stamp: &MembershipStamp,
        actor: &Actor,
        expected: Option<u64>,
        original: &str,
    ) -> Result<EndTurn, Refusal> {
        self.reserve_owned_end(stamp, actor, expected, Some(original))
    }

    fn reserve_owned_end(
        &mut self,
        stamp: &MembershipStamp,
        actor: &Actor,
        expected: Option<u64>,
        shutdown: Option<&str>,
    ) -> Result<EndTurn, Refusal> {
        self.with_membership(|owner, s| {
            if stamp.issuer() != &actor.identity
                || s.owner_tick() >= stamp.deadline()
                || s.fenced_for_end()
            {
                return Err(Refusal::Unavailable);
            }
            let live = owner.current()?;
            let from = live.end_from()?;
            let authorized = live.actor(actor).is_some_and(|id| {
                live.state_of(id) == Some(PresenceState::Accepted) || live.is_manager(actor)
            });
            let revision = live.revision();
            let proposal = owner.exact(stamp)?;
            proposal.check_base(s)?;
            if proposal.submitted
                || !matches!(
                    proposal.decision.intent.as_ref().map(|i| &i.fact),
                    Some(Fact::SessionEnded { .. })
                )
            {
                return Err(Refusal::WrongState);
            }
            if proposal.issuing_end {
                return Err(Refusal::Unavailable);
            }
            let turn = if let Some(original) = shutdown {
                if !authorized {
                    return Err(Refusal::Forbidden);
                }
                if expected != Some(revision) {
                    return Err(Refusal::StaleRevision);
                }
                let correlated = stamp.original().id.as_str() == original
                    && proposal.decision.intent.as_ref().is_some_and(|i| {
                        i.original == stamp.original().id && i.base_revision == revision
                    });
                s.model().routed_shutdown(from, correlated)?
            } else {
                s.model()
                    .session_end(from, authorized, expected, revision)?
            };
            proposal.issuing_end = true;
            Ok(turn)
        })
    }

    /// Consume the selected end only after the physical issue is durable.
    pub fn fence_staged_end(&mut self, stamp: &MembershipStamp) -> Result<Vec<Effect>, Refusal> {
        self.with_membership(|owner, s| {
            let proposal = owner.exact(stamp)?;
            proposal.check_base(s)?;
            if !proposal.issuing_end || stamp.end_issue().is_none() || proposal.submitted {
                return Err(Refusal::WrongState);
            }
            proposal.issuing_end = false;
            let token = Arc::new(());
            proposal.end_fence = Some(token.clone());
            let effects = s.end();
            s.terminal_commit = Some(token);
            Ok(effects)
        })
    }

    /// Once an end is reserved, no new device may attach: the attachments
    /// read in the reserving turn are the complete set the end must release.
    pub fn end_reserved(&self) -> bool {
        self.roster
            .as_ref()
            .and_then(|o| o.pending.as_ref())
            .is_some_and(|p| p.issuing_end || p.end_fence.is_some())
    }

    pub fn staged_end_confirmed(&self, stamp: &MembershipStamp) -> bool {
        self.roster
            .as_ref()
            .and_then(|o| o.pending.as_ref())
            .is_some_and(|p| {
                p.end_confirmed
                    && !p.retryable
                    && Arc::ptr_eq(&p.stamp.0, &stamp.0)
                    && p.check_base(self).is_ok()
            })
    }

    pub fn confirm_staged_end(
        &mut self,
        stamp: &MembershipStamp,
        turn: &EndTurn,
        correlated: bool,
        released: bool,
    ) -> Result<(), Refusal> {
        self.with_membership(|owner, s| {
            let proposal = owner.exact(stamp)?;
            proposal.check_base(s)?;
            turn.joined(correlated, released && s.awaiting_terminal_commit())?;
            proposal.end_confirmed = true;
            Ok(())
        })
    }

    pub fn attach_member(
        &mut self,
        connection: ConnectionId,
        participant: &ParticipantId,
    ) -> Result<u64, MoveError> {
        self.with_membership(|owner, s| {
            // An exact reissue has reserved this disconnected appearance.
            // A second device cannot race in before publication or rollback.
            if owner.pending.as_ref().is_some_and(|proposal| {
                proposal.roster.state_of(participant) == Some(PresenceState::Invited)
            }) {
                return Err(Refusal::WrongState);
            }
            let identity = owner
                .current()?
                .presence(participant)
                .ok_or(Refusal::Forbidden)?
                .identity
                .clone();
            owner
                .live
                .attach(s, &Actor::member(identity), connection.clone())?;
            Ok(s.attachment(&connection)
                .ok_or(Refusal::Unavailable)?
                .generation)
        })
        .map_err(|_| MoveError::NotPermitted)
    }
    pub fn detach_device(&mut self, connection: &ConnectionId) -> Vec<Effect> {
        // A reload or invalidated roster must never prevent physical closure.
        self.with_membership(|owner, s| owner.live.detach(s, connection))
            .unwrap_or_else(|_| self.detach(connection))
    }

    /// A revoked publication retires the incumbent as part of the adapter
    /// cut. Do not detach it a second time or emit duplicate route fences.
    pub(crate) fn retired_by_revoked_cut(&mut self, connection: &ConnectionId, had_public: bool) {
        let _ = self.with_membership(|owner, s| {
            owner.live.device_lost(s, connection, had_public);
            Ok(())
        });
    }

    pub fn member_public_flow(
        &mut self,
        connection: &ConnectionId,
        generation: u64,
    ) -> Result<bool, Refusal> {
        self.with_membership(|owner, s| {
            owner.current()?;
            owner.live.public_flow(s, connection, generation)
        })
    }

    /// Recovery may only supply a committed start, joined appearance or
    /// an existing grace receipt. No lost physical device is resurrected.
    pub fn recover_public_loss(&mut self, remaining_ms: Option<u64>) -> Result<(), Refusal> {
        self.with_membership(|owner, s| {
            owner.current()?;
            if s.public_participants() == 0 {
                owner.live.lost_last(s, true);
                if let (Some(timer), Some(remaining)) = (&mut owner.live.grace, remaining_ms) {
                    timer.at = timer.at.min(s.owner_tick().saturating_add(remaining));
                }
            }
            Ok(())
        })
    }

    pub fn expire_member_grace(
        &mut self,
        timer: &GraceTimer,
        authorized_pending: bool,
    ) -> Result<Vec<Effect>, Refusal> {
        self.with_membership(|owner, s| {
            owner.current()?;
            if owner.pending.is_some() {
                return Err(Refusal::Unavailable);
            }
            owner.live.grace_expiry(s, timer, authorized_pending)
        })
    }
    /// The server ends this Session itself. The fence never waits. A decision
    /// that the journal is writing now still settles inside the ended Session.
    pub fn interrupt_member_session(&mut self) -> Result<(Interruption, Vec<Effect>), Refusal> {
        self.with_membership(|owner, s| {
            owner.current()?;
            owner.live.interrupt(s)
        })
    }
    /// False once this roster must be recovered. No end can be recorded then.
    pub fn member_roster_current(&mut self) -> bool {
        self.with_membership(|owner, _| owner.current().map(|_| ()))
            .is_ok()
    }
    pub fn member_interruption_joined(
        &mut self,
        interruption: &Interruption,
        original: &OriginalId,
    ) -> Result<Decision, Refusal> {
        self.with_membership(|owner, s| {
            owner.current()?;
            if owner.awaiting_write() {
                return Err(Refusal::Unavailable);
            }
            owner
                .live
                .interruption_joined(s, interruption, original, s.can_release())
        })
    }
    pub fn member_grace_joined(
        &mut self,
        timer: &GraceTimer,
        original: &OriginalId,
    ) -> Result<Decision, Refusal> {
        self.with_membership(|owner, s| {
            owner.current()?;
            owner.live.grace_joined(s, timer, original, s.can_release())
        })
    }

    /// End this Session because the server could not give its call back.
    /// Everyone is cut off in this turn, even while a roster change is being
    /// written: that change keeps its own receipt.
    pub fn fail_member_session(&mut self) -> Result<Vec<Effect>, Refusal> {
        self.with_membership(|owner, s| owner.live.fail(s))
    }
    /// Whether that end still has to be recorded.
    pub fn member_session_failing(&self) -> bool {
        self.roster
            .as_ref()
            .is_some_and(|owner| owner.live.failing(self))
    }
    pub fn member_failure_joined(&mut self, reason: &OriginalId) -> Result<Decision, Refusal> {
        self.with_membership(|owner, s| {
            owner.current()?;
            if owner.awaiting_write() {
                return Err(Refusal::Unavailable);
            }
            owner.live.failure_joined(s, reason)
        })
    }
    /// How far this Session's own life has got, for the chart.
    pub fn member_engagement(&self) -> crate::SessionEngagement {
        match &self.roster {
            Some(owner) => owner.live.chart_engagement(),
            None => crate::SessionEngagement::Absent,
        }
    }
}

impl Session {
    /// A grace join keeps the roster until its durable end receipt.
    pub fn membership_holds_slot(&self) -> bool {
        self.roster.as_ref().is_some_and(|owner| owner.holds_slot())
    }
}
