//! Role changes, explicit departure, membership removal and Session end.
use super::*;
use connect_orchestration::{
    typed::{
        connection_selection::{
            step, Event, GuardValues, SessionEngagement as Engagement, SessionUpdate, State,
        },
        participant_appearance as appearance, Refusal as ChartRefusal,
    },
    Effect as ChartEffect,
};

/// Membership survives the loss of a last device. An offline accepted
/// member can still explicitly leave or have its grant revoked.
fn appearance_transition(
    member: &Presence,
    event: appearance::Event,
    guards: appearance::GuardValues,
) -> Result<(), Refusal> {
    use appearance::{Event, ParticipantAppearance as A};
    let participant_appearance = match member.state {
        PresenceState::Invited => A::Invited,
        PresenceState::Accepted if member.appearance == Some(AppearanceChange::Joined) => {
            A::Connected
        }
        PresenceState::Accepted => A::Accepted,
        _ => return Err(Refusal::WrongState),
    };
    let (next, row) = appearance::step(
        appearance::State {
            participant_appearance,
        },
        event,
        &guards,
    )
    .map_err(|_| Refusal::WrongState)?;
    match (event, next.participant_appearance, row.effects) {
        (
            Event::SessionLeave,
            A::Left,
            [ChartEffect::AuthorityWithdrawAppearance, ChartEffect::JournalRecordLeft],
        )
        | (
            Event::SessionParticipantRevoked,
            A::Removed,
            [ChartEffect::AuthorityWithdrawAppearance, ChartEffect::JournalRecordRemoved],
        ) => Ok(()),
        _ => Err(Refusal::WrongState),
    }
}

/// One reversible authority delta. Only the roster changes before the
/// applied row. A preview never uses physical routes as an applied witness.
struct Update<'a> {
    state: State,
    routes: std::sync::Weak<crate::RouteView>,
    base: u64,
    command: Command<'a>,
    target: &'a ParticipantId,
    epoch: u64,
    role: Option<&'a Role>,
}

impl Update<'_> {
    fn applied(
        &self,
        roster: &SessionMembership,
        session: &Session,
        command: Command<'_>,
        fact: &Fact,
    ) -> Result<(), Refusal> {
        let correlated = self.routes.ptr_eq(&roster.routes)
            && session.has_membership(&self.routes)
            && self.base == session.topology_revision()
            && self.command.original == command.original
            && self.command.actor == command.actor
            && self.command.verb == command.verb;
        let applied = roster.presence(self.target).is_some_and(|p| {
            p.registered
                && p.epoch == self.epoch
                && p.epoch > roster.closed_epoch(self.target)
                && match (self.role, fact) {
                    (
                        None,
                        Fact::ParticipantLeft {
                            participant,
                            epoch,
                            by,
                            ending: None,
                        },
                    ) => {
                        participant == self.target
                            && *epoch == self.epoch
                            && by.as_ref() == roster.actor(command.actor)
                            && p.state == PresenceState::Left
                    }
                    (
                        Some(requested),
                        Fact::SessionRoleChanged {
                            participant,
                            epoch,
                            role,
                        },
                    ) => {
                        participant == self.target
                            && *epoch == self.epoch
                            && p.state.live()
                            && role == requested
                            && p.role == *requested
                    }
                    _ => false,
                }
        });
        let (next, row) = step(
            self.state,
            Event::SessionUpdateApplied,
            &GuardValues {
                event_custody_matches_fact_custody: correlated,
                event_applied_witness: applied,
                ..Default::default()
            },
        )
        .map_err(|_| Refusal::WrongState)?;
        if next.session_update != SessionUpdate::Idle
            || row.effects != [ChartEffect::JournalRecordSessionUpdate]
        {
            return Err(Refusal::WrongState);
        }
        Ok(())
    }
}

impl SessionMembership {
    /// The roster owns this projection. Preview and replay do not infer
    /// a committed start from the existence of an accepted grant.
    pub(super) fn chart_engagement(&self) -> Engagement {
        match self.phase {
            _ if self.joining.is_some() && !matches!(self.phase, Phase::Ended(_)) => {
                Engagement::Ending
            }
            Phase::Reserved => Engagement::Absent,
            Phase::Invited => Engagement::Inviting,
            Phase::Accepted if self.grace.is_some() => Engagement::Grace,
            Phase::Accepted if self.started => Engagement::Active,
            Phase::Accepted => Engagement::Negotiating,
            Phase::Ended(_) => Engagement::Ended,
        }
    }

    fn select_update<'a>(
        &self,
        command: Command<'a>,
        expected: Option<u64>,
        target: &'a ParticipantId,
        role: Option<&'a Role>,
    ) -> Result<Update<'a>, Refusal> {
        let authorized = if command.requires_manager {
            self.is_manager(command.actor)
        } else {
            self.actor(command.actor) == Some(target)
        };
        if !authorized {
            return Err(Refusal::Forbidden);
        }
        let p = self.presence(target).ok_or(Refusal::WrongState)?;
        let (event, effect, compatible) = match (command.verb, role) {
            (Verb::Leave, None) => (
                Event::SessionUpdateLeave,
                ChartEffect::AuthorityWithdrawAppearance,
                p.state == PresenceState::Accepted,
            ),
            (Verb::SetRole, Some(role)) => (
                Event::SessionUpdateRole,
                ChartEffect::AuthorityInstallRoleDelta,
                p.state.live() && p.role != *role,
            ),
            _ => return Err(Refusal::WrongState),
        };
        let engagement = self.chart_engagement();
        let base = self.revision();
        let (state, row) = step(
            State {
                session_engagement: engagement,
                ..Default::default()
            },
            event,
            &GuardValues {
                fact_current_authority: authorized,
                event_revision: expected,
                fact_revision: Some(base),
                fact_compatible: compatible && p.registered && p.epoch > self.closed_epoch(target),
                ..Default::default()
            },
        )
        .map_err(|error| match error {
            ChartRefusal::GuardRejected("currentAuthority") => Refusal::Forbidden,
            ChartRefusal::GuardRejected("currentRevision") => Refusal::StaleRevision,
            _ => Refusal::WrongState,
        })?;
        if state.session_update != SessionUpdate::Preparing || row.effects != [effect] {
            return Err(Refusal::WrongState);
        }
        if command.verb == Verb::Leave {
            // Both regions use the same admission snapshot. One membership
            // intent carries the departure, including the authority cut.
            appearance_transition(
                p,
                appearance::Event::SessionLeave,
                appearance::GuardValues {
                    fact_current_authority: authorized,
                    event_revision: expected,
                    fact_revision: Some(base),
                    ..Default::default()
                },
            )?;
        }
        Ok(Update {
            state,
            routes: self.routes.clone(),
            base,
            command,
            target,
            epoch: p.epoch,
            role,
        })
    }

    /// `target` leaves: the actor itself, or anyone when a manager asks. The
    /// leaver's routes stop in this turn. Last loss starts the rejoin grace
    /// period, and so does the last member to go, heard or not.
    pub fn leave(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        target: &ParticipantId,
    ) -> Result<Answer, Refusal> {
        self.require_routes(session)?;
        let mut command = Command::new(original, actor, Verb::Leave);
        if let Some(revision) = self.begin(command, expected, false)? {
            return Ok(Answer::Replay { revision });
        }
        let by = self.actor(actor).cloned();
        command.requires_manager = by.as_ref() != Some(target);
        let update = self.select_update(command, expected, target, None)?;
        let fact = Fact::ParticipantLeft {
            participant: target.clone(),
            epoch: update.epoch,
            by,
            ending: None,
        };
        self.set_state(target, PresenceState::Left);
        if let Err(error) = update.applied(self, session, command, &fact) {
            self.set_state(target, PresenceState::Accepted);
            return Err(error);
        }
        let had_public_flow = session.public_participants() > 0;
        let effects = self.fence(session, target);
        let releases = self.release_of(target).into_iter().collect();
        if self.deserted() || (had_public_flow && session.public_participants() == 0) {
            self.lost_last(session, true);
        }
        Ok(self.commit(session, command, Some(target), fact, effects, releases))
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
        self.require_routes(session)?;
        let command = Command::new(original, actor, Verb::SetRole);
        if let Some(revision) = self.begin(command, expected, false)? {
            return Ok(Answer::Replay { revision });
        }
        let update = self.select_update(command, expected, target, Some(&role))?;
        let fact = Fact::SessionRoleChanged {
            participant: target.clone(),
            epoch: update.epoch,
            role: role.clone(),
        };
        let p = self.presence.get_mut(target).ok_or(Refusal::WrongState)?;
        let prior = std::mem::replace(&mut p.role, role.clone());
        if let Err(error) = update.applied(self, session, command, &fact) {
            self.presence
                .get_mut(target)
                .ok_or(Refusal::WrongState)?
                .role = prior;
            return Err(error);
        }
        let effects = self.publish(session, target);
        Ok(self.commit(session, command, None, fact, effects, Vec::new()))
    }

    /// The conversation closed `revocation.epoch`. The participant's
    /// presence under that epoch or an older one is removed and every route
    /// of theirs is fenced in this turn. The closed epoch is remembered
    /// first, so a grant of it that arrives later is refused. Repeated or
    /// older revocations change nothing. Unrelated participants keep their
    /// routes. Losing the final participant starts rejoin grace.
    pub fn revoke(
        &mut self,
        session: &mut Session,
        revocation: &Revocation,
    ) -> Result<Decision, Refusal> {
        // Priority revocations can arrive before the opening grants.
        if self.phase != Phase::Reserved {
            self.require_routes(session)?;
        }
        self.revoke_current(session, revocation, true)
    }

    /// The same change as it was recorded. What an earlier version recorded
    /// as a removal alone ends no Session now.
    pub(super) fn revoke_current(
        &mut self,
        session: &mut Session,
        revocation: &Revocation,
        may_end: bool,
    ) -> Result<Decision, Refusal> {
        let participant = &revocation.participant;
        if revocation.conversation != self.conversation
            || revocation.epoch <= self.closed_epoch(participant)
        {
            return Ok(Decision {
                revision: self.revision(),
                ..Decision::default()
            });
        }
        let member = self
            .presence
            .get(participant)
            .filter(|p| p.state.live() && p.epoch <= revocation.epoch);
        if let Some(member) = member {
            // Epochs here name closed grants. The first closure of epoch N
            // must fence a still-live grant at N, not just older grants.
            appearance_transition(
                member,
                appearance::Event::SessionParticipantRevoked,
                appearance::GuardValues {
                    event_custody_matches_fact_custody: revocation.conversation
                        == self.conversation
                        && member.epoch <= revocation.epoch,
                    fact_epoch: Some(self.closed_epoch(participant)),
                    event_epoch: Some(revocation.epoch),
                    ..Default::default()
                },
            )?;
        }
        self.closed.insert(participant.clone(), revocation.epoch);
        if member.is_none() {
            return Ok(Decision {
                revision: self.revision(),
                ..Decision::default()
            });
        }
        // As at a rejection: whoever was in it reads that it ended.
        let before = self.audience(Some(participant));
        self.set_state(participant, PresenceState::Removed);
        // The conversation already dropped this dependency.
        if let Some(p) = self.presence.get_mut(participant) {
            p.registered = false;
        }
        let had_public_flow = session.public_participants() > 0;
        let mut effects = self.fence(session, participant);
        if self.deserted() || (had_public_flow && session.public_participants() == 0) {
            self.lost_last(session, true);
        }
        let (mut ending, mut releases) = (None, Vec::new());
        // Nobody answered, and nobody is left to do so or to come back. An
        // end that is under way already records itself.
        if may_end && self.phase == Phase::Invited && self.joining.is_none() && self.deserted() {
            let (end, ended, left) = self.finish(
                session,
                EndKind::Cancelled,
                "everybody who could call or answer was removed",
            );
            ending = Some(end);
            effects.extend(ended);
            releases = left;
        }
        self.advance(session, &mut effects);
        let epoch = self.presence[participant].epoch;
        let ended = ending.is_some();
        let mut intent = self.intent(
            &revocation.original,
            Some(participant),
            Fact::ParticipantRemoved {
                participant: participant.clone(),
                epoch,
                ending,
            },
        );
        if ended {
            intent.audience = before;
        }
        Ok(Decision {
            revision: self.revision(),
            intent: Some(intent),
            effects,
            revocations: Vec::new(),
            releases,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership::tests::{a, cid, grant, orig, p, sid};

    #[test]
    fn applied_role_requires_the_selected_owner_original_epoch_and_delta() {
        let mut roster = SessionMembership::new(cid("c1"), sid("s1"), SessionLimits::default());
        let mut routes = Session::new(4);
        let _ = roster
            .open(&mut routes, &orig("open"), grant("host", 1), vec![])
            .unwrap();
        let actor = a("host");
        let original = orig("demote");
        let command = Command::new(&original, &actor, Verb::SetRole);
        let target = p("host");
        let role = Role::observer();
        let update = roster
            .select_update(command, Some(0), &target, Some(&role))
            .unwrap();
        assert_eq!(update.state.session_engagement, Engagement::Negotiating);
        let fact = |epoch| Fact::SessionRoleChanged {
            participant: target.clone(),
            epoch,
            role: role.clone(),
        };
        assert_eq!(
            update.applied(&roster, &routes, command, &fact(1)),
            Err(Refusal::WrongState)
        );
        roster.presence.get_mut(&target).unwrap().role = role.clone();
        assert_eq!(update.applied(&roster, &routes, command, &fact(1)), Ok(()));
        assert_eq!(
            update.applied(&roster, &routes, command, &fact(2)),
            Err(Refusal::WrongState)
        );
        let other = orig("crossed");
        assert_eq!(
            update.applied(
                &roster,
                &routes,
                Command::new(&other, &actor, Verb::SetRole),
                &fact(1)
            ),
            Err(Refusal::WrongState)
        );
        assert_eq!(
            update.applied(&roster, &Session::new(4), command, &fact(1)),
            Err(Refusal::WrongState)
        );
        assert_eq!(roster.revision(), 0);
    }
}
