//! Explicit Session termination. The first turn only fences access. A
//! terminal journal intent requires the correlated join of this exact owner.
use super::*;
use connect_orchestration::typed::{
    connection_selection::{Event, GuardValues},
    presence::{grace, grace_with_row, Engagement, GraceChange},
};
use std::sync::Weak;

pub(super) enum Joining {
    Grace(GraceTimer, Weak<crate::RouteView>),
    Requested(Arc<Pending>),
    /// The server could not give a call back after a private consultation.
    Failed(Weak<crate::RouteView>),
    Interrupted(Interruption),
}

pub(super) struct Pending {
    owner: Weak<crate::RouteView>,
    turn: EndTurn,
    original: Original,
    issuer: Actor,
    requires_manager: bool,
    by: Option<SessionMember>,
    reason_code: u16,
    reason: Box<str>,
}

/// Only the original dispatch supplies a join ticket. Dropping the
/// request's waiter never turns a repeated request into another dispatch.
pub struct EndJoin(Arc<Pending>);

pub enum EndDispatch {
    Replay {
        revision: u64,
    },
    Join {
        ticket: EndJoin,
        effects: Vec<Effect>,
    },
}

/// Session engagement, including the case where an accepted Session has
/// not produced a physical flow yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndFrom {
    Inviting,
    Negotiating,
    Active,
    Grace,
}

/// Issued by the installed chart. The service also uses this check on an
/// admitted command before asking the physical owner to release its routes.
pub struct EndTurn(&'static str);

/// The operation owns this exact fenced incarnation until COMMIT. Losing
/// the waiter, a timeout or an uncertain join never re-opens admission.
#[must_use]
pub struct TerminalFence(Arc<()>);

impl EndTurn {
    /// The actual chart row that reserved this turn.
    pub fn selected_row(&self) -> &'static str {
        self.0
    }

    pub fn fence(&self, session: &mut Session) -> Result<(TerminalFence, Vec<Effect>), Refusal> {
        if session.membership_claimed {
            return Err(Refusal::WrongState);
        }
        let effects = session.end();
        if effects.is_empty() {
            return Err(Refusal::Ended);
        }
        let token = Arc::new(());
        session.terminal_commit = Some(token.clone());
        Ok((TerminalFence(token), effects))
    }
}

impl TerminalFence {
    pub fn committed(&self, session: &mut Session) -> Result<(), Refusal> {
        if !session.awaiting_terminal_commit()
            || !session
                .terminal_commit
                .as_ref()
                .is_some_and(|t| Arc::ptr_eq(t, &self.0))
        {
            return Err(Refusal::Unavailable);
        }
        session.terminal_commit = None;
        Ok(())
    }
}

impl EndFrom {
    fn engagement(self) -> Engagement {
        match self {
            Self::Inviting => Engagement::Inviting,
            Self::Negotiating => Engagement::Negotiating,
            Self::Active => Engagement::Active,
            Self::Grace => Engagement::Grace,
        }
    }
}

impl crate::RuntimeModel {
    /// The owner has already admitted the original routed End. Only its
    /// issued physical effect can take the shutdown branch.
    pub fn routed_shutdown(self, from: EndFrom, correlated: bool) -> Result<EndTurn, Refusal> {
        let facts = GuardValues {
            event_custody_matches_fact_custody: correlated,
            ..Default::default()
        };
        match grace_with_row(from.engagement(), Event::Shutdown, &facts) {
            Ok((GraceChange::FenceAndJoin, row)) => Ok(EndTurn(row)),
            _ => Err(Refusal::WrongState),
        }
    }

    pub fn session_end(
        self,
        from: EndFrom,
        authorized: bool,
        expected: Option<u64>,
        revision: u64,
    ) -> Result<EndTurn, Refusal> {
        let engagement = from.engagement();
        let inputs = GuardValues {
            fact_current_authority: authorized,
            event_revision: expected,
            fact_revision: Some(revision),
            ..Default::default()
        };
        match grace_with_row(engagement, Event::SessionEnd, &inputs) {
            Ok((GraceChange::FenceAndJoin, row)) => Ok(EndTurn(row)),
            _ if !authorized => Err(Refusal::Forbidden),
            _ if expected != Some(revision) => Err(Refusal::StaleRevision),
            _ => Err(Refusal::WrongState),
        }
    }
}

impl EndTurn {
    pub fn joined(&self, correlated: bool, applied: bool) -> Result<(), Refusal> {
        Self::check_join(correlated, applied)
    }

    fn check_join(correlated: bool, applied: bool) -> Result<(), Refusal> {
        let inputs = GuardValues {
            event_custody_matches_fact_custody: correlated,
            event_applied_witness: applied,
            ..Default::default()
        };
        match grace(Engagement::Ending, Event::SessionJoined, &inputs) {
            Ok(GraceChange::RecordEnd) => Ok(()),
            _ => Err(Refusal::WrongState),
        }
    }
}

impl SessionMembership {
    pub(super) fn end_from(&self) -> Result<EndFrom, Refusal> {
        match self.chart_engagement() {
            Engagement::Inviting => Ok(EndFrom::Inviting),
            Engagement::Negotiating => Ok(EndFrom::Negotiating),
            Engagement::Active => Ok(EndFrom::Active),
            Engagement::Grace => Ok(EndFrom::Grace),
            _ => Err(Refusal::WrongState),
        }
    }

    fn end_member(&self, participant: &ParticipantId) -> Option<SessionMember> {
        let member = self.presence.get(participant)?;
        if member.state == PresenceState::Removed || member.epoch <= self.closed_epoch(participant)
        {
            return None;
        }
        Some(SessionMember {
            participant: participant.clone(),
            identity: member.identity.clone(),
            epoch: member.epoch,
        })
    }

    /// Who decides in the Session's name: a Participant of it, or a manager
    /// of the Conversation who never had a place in it. Only End, Cancel and
    /// a codec change ask here. A stranger, a mere member and a removed
    /// person have no such place.
    pub(super) fn deciding_member(&self, actor: &Actor) -> Option<SessionMember> {
        if self.by_identity.contains_key(&actor.identity) {
            return self.actor(actor).and_then(|id| self.end_member(id));
        }
        let (participant, epoch) = actor.place.as_ref()?;
        if !self.is_manager(actor)
            || self.presence.contains_key(participant)
            || *epoch <= self.closed_epoch(participant)
        {
            return None;
        }
        Some(SessionMember {
            participant: participant.clone(),
            identity: actor.identity.clone(),
            epoch: *epoch,
        })
    }

    /// May this caller end the Session: present in it, or a manager.
    pub(super) fn may_end(&self, actor: &Actor) -> bool {
        self.deciding_member(actor).is_some_and(|by| {
            self.state_of(&by.participant) == Some(PresenceState::Accepted)
                || self.is_manager(actor)
        })
    }

    pub(super) fn end_recipients(&self) -> Box<[SessionMember]> {
        let mut recipients = self
            .presence
            .keys()
            .filter_map(|id| self.end_member(id))
            .collect::<Vec<_>>();
        recipients.sort_unstable_by(|a, b| a.identity.cmp(&b.identity));
        recipients.into_boxed_slice()
    }

    /// The chart ends the Session because its call can't be restored
    /// (ORCH-CONSULT/isolation-failed and hold-end-failed). Nobody asked for
    /// this end, so there is no operation and nobody's right to check.
    pub(super) fn fail(&mut self, session: &mut Session) -> Result<Vec<Effect>, Refusal> {
        self.require_routes(session)?;
        // An end that is already under way has its own receipt, also while the
        // journal still writes it.
        if session.fenced_for_end() {
            return Err(Refusal::Ended);
        }
        self.end_from()?;
        self.joining = Some(Joining::Failed(Arc::downgrade(&session.route_view())));
        self.grace = None;
        Ok(session.end())
    }

    pub(super) fn failing(&self, session: &Session) -> bool {
        matches!(&self.joining, Some(Joining::Failed(owner))
            if owner.ptr_eq(&Arc::downgrade(&session.route_view())))
    }

    /// Like every end, this is recorded only once all connections are gone.
    pub(super) fn failure_joined(
        &mut self,
        session: &mut Session,
        reason: &OriginalId,
    ) -> Result<Decision, Refusal> {
        self.require_routes(session)?;
        EndTurn::check_join(self.failing(session), session.can_release())?;
        Ok(self.unrequested_end(session, reason, reason.as_str()))
    }

    /// The record of an end that nobody asked for.
    pub(super) fn unrequested_end(
        &mut self,
        session: &mut Session,
        original: &OriginalId,
        reason: &str,
    ) -> Decision {
        let recipients = self.end_recipients();
        let (ending, mut effects, releases) = self.finish(session, EndKind::Ended, reason);
        self.advance(session, &mut effects);
        let intent = self.intent(
            original,
            None,
            Fact::SessionEnded {
                by: None,
                reason_code: 0,
                recipients,
                ending,
            },
        );
        Decision {
            revision: self.revision,
            intent: Some(intent),
            effects,
            releases,
            ..Default::default()
        }
    }

    pub fn begin_end(
        &mut self,
        session: &mut Session,
        original: &Original,
        actor: &Actor,
        expected: Option<u64>,
        reason_code: u16,
        reason: &str,
    ) -> Result<EndDispatch, Refusal> {
        self.require_routes(session)?;
        if let Some(Joining::Requested(held)) = &self.joining {
            if held.original.id == original.id && held.issuer.identity == actor.identity {
                let current = self.deciding_member(actor);
                if current != held.by || (held.requires_manager && !self.is_manager(actor)) {
                    return Err(Refusal::Forbidden);
                }
                return Err(if held.original == *original {
                    Refusal::Unavailable
                } else {
                    Refusal::Conflict
                });
            }
            return Err(Refusal::Ended);
        }
        let command = Command::new(original, actor, Verb::End);
        if let Some(revision) = self.begin(command, expected, false)? {
            return Ok(EndDispatch::Replay { revision });
        }
        if !valid_reason(reason) {
            return Err(Refusal::InvalidRequest);
        }
        let member = self.deciding_member(actor);
        let requires_manager = member
            .as_ref()
            .is_some_and(|by| self.state_of(&by.participant) != Some(PresenceState::Accepted));
        let authorized = self.may_end(actor);
        let from = self.end_from()?;
        let turn = session
            .model()
            .session_end(from, authorized, expected, self.revision())?;
        let pending = Arc::new(Pending {
            owner: Arc::downgrade(&session.route_view()),
            original: original.clone(),
            issuer: actor.clone(),
            requires_manager,
            by: member,
            reason_code,
            reason: reason.into(),
            turn,
        });
        self.joining = Some(Joining::Requested(pending.clone()));
        self.grace = None;
        let effects = session.end();
        Ok(EndDispatch::Join {
            ticket: EndJoin(pending),
            effects,
        })
    }

    /// An absent witness, a joined sibling or outstanding cut leaves the
    /// owner fenced. Retry observation on the original ticket only.
    pub fn end_joined(
        &mut self,
        session: &mut Session,
        ticket: &EndJoin,
        applied: bool,
    ) -> Result<Answer, Refusal> {
        let Some(Joining::Requested(pending)) = self.joining.as_ref() else {
            return Err(Refusal::WrongState);
        };
        pending.turn.joined(
            Arc::ptr_eq(pending, &ticket.0)
                && pending.owner.ptr_eq(&Arc::downgrade(&session.route_view())),
            applied && session.can_release(),
        )?;
        self.project_end(session, ticket)
    }

    /// Compute a private candidate. This does not witness release of a live
    /// Session. The writer must join that exact slot before submitting it.
    pub(super) fn project_end(
        &mut self,
        session: &mut Session,
        ticket: &EndJoin,
    ) -> Result<Answer, Refusal> {
        let pending = &ticket.0;
        let recipients = self.end_recipients();
        let (ending, effects, releases) = self.finish(session, EndKind::Ended, &pending.reason);
        Ok(self.commit(
            session,
            Command {
                requires_manager: pending.requires_manager,
                ..Command::new(&pending.original, &pending.issuer, Verb::End)
            },
            None,
            Fact::SessionEnded {
                by: pending.by.clone(),
                reason_code: pending.reason_code,
                ending,
                recipients,
            },
            effects,
            releases,
        ))
    }
}
