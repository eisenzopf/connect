//! A confirmed last public loss arms one timer. The timer identifies its
//! particular loss even if two disconnects occur at the same clock tick.
use super::*;
use connect_orchestration::typed::{
    connection_selection::{Event, GuardValues, Guards},
    presence::{grace, Engagement, GraceChange},
};

#[derive(Debug, Clone)]
pub struct GraceTimer {
    routes: std::sync::Weak<crate::RouteView>,
    session: SessionId,
    generation: u64,
    pub at: u64,
}

impl PartialEq for GraceTimer {
    fn eq(&self, other: &Self) -> bool {
        self.routes.ptr_eq(&other.routes)
            && self.session == other.session
            && self.generation == other.generation
            && self.at == other.at
    }
}
impl Eq for GraceTimer {}

impl SessionMembership {
    fn return_event(&self) -> Event {
        if self.started {
            Event::SessionPublicFlowRestored
        } else {
            Event::SessionNegotiatingFlowRestored
        }
    }

    pub(super) fn admits_new_device(&self, session: &Session) -> bool {
        self.joining.is_none()
            && self.grace.as_ref().is_none_or(|timer| {
                GuardValues {
                    event_now: Some(session.owner_tick()),
                    fact_grace_deadline: Some(timer.at),
                    ..Default::default()
                }
                .grace_in_time(self.return_event())
            })
    }

    pub fn grace_timer(&self) -> Option<&GraceTimer> {
        self.grace.as_ref()
    }

    pub(super) fn lost_last(&mut self, session: &Session, observed_loss: bool) {
        if self.grace.is_some() || self.joining.is_some() {
            return;
        }
        let inputs = GuardValues {
            event_custody_matches_fact_custody: observed_loss
                && self.ending.is_none()
                && self.phase == Phase::Accepted,
            fact_no_eligible_or_pending: session.public_participants() == 0,
            ..Default::default()
        };
        if let Ok(GraceChange::Arm) =
            grace(self.chart_engagement(), Event::SessionLastLoss, &inputs)
        {
            self.grace_generation += 1;
            self.grace = Some(GraceTimer {
                routes: self.routes.clone(),
                session: self.session.clone(),
                generation: self.grace_generation,
                at: session
                    .owner_tick()
                    .saturating_add(self.limits.reconnect_grace_ms),
            });
        }
    }

    /// The connection adapter verified a public flow under this attachment
    /// generation. An allocated connection, media silence or invitation
    /// acceptance alone changes no appearance. Returns true only on first join.
    pub fn public_flow(
        &mut self,
        session: &mut Session,
        connection: &ConnectionId,
        generation: u64,
    ) -> Result<bool, Refusal> {
        self.require_routes(session)?;
        let participant = self
            .owner_of(connection)
            .ok_or(Refusal::UnknownConnection)?;
        let epoch = self.presence[participant].epoch;
        if let Some(timer) = &self.grace {
            let flow = session
                .public_flow_inputs(connection, participant, epoch, generation)
                .map_err(|_| Refusal::Forbidden)?;
            let inputs = GuardValues {
                event_custody_matches_fact_custody: timer.session == self.session
                    && flow.event_custody_matches_fact_custody,
                event_binding_matches_fact_binding: flow.event_binding_matches_fact_binding,
                fact_target_authorized: flow.fact_target_authorized,
                event_now: Some(session.owner_tick()),
                // `attach` refused every device that came after the deadline.
                // One that came in time has until its own offer ends.
                fact_grace_deadline: Some(
                    session
                        .device_offer_deadline(connection)
                        .map_or(timer.at, |offer| offer.max(timer.at)),
                ),
                ..Default::default()
            };
            if grace(self.chart_engagement(), self.return_event(), &inputs)
                != Ok(GraceChange::Resume)
            {
                return Err(Refusal::WrongState);
            }
        }
        let joined = session
            .public_flow(connection, participant, epoch, generation)
            .map_err(|_| Refusal::Forbidden)?;
        self.grace = None;
        Ok(joined)
    }

    /// Re-read the current negotiation under its original authority when the
    /// timer fires. An authorized pending offer delays expiry, never renews it.
    /// Deliver the returned fences and await Session join before recording end.
    pub fn grace_expiry(
        &mut self,
        session: &mut Session,
        timer: &GraceTimer,
        authorized_pending: bool,
    ) -> Result<Vec<Effect>, Refusal> {
        self.require_routes(session)?;
        let current = self.grace.as_ref().ok_or(Refusal::WrongState)?;
        if self.joining.is_some() {
            return Err(Refusal::WrongState);
        }
        let inputs = GuardValues {
            event_custody_matches_fact_custody: timer.session == self.session,
            event_timer_matches_fact_grace_timer: timer == current,
            fact_no_eligible_or_pending: session.public_participants() == 0
                && !authorized_pending
                && !session.has_public_claim(),
            event_now: Some(session.owner_tick()),
            fact_grace_deadline: Some(current.at),
            ..Default::default()
        };
        if grace(Engagement::Grace, Event::GraceExpiry, &inputs) != Ok(GraceChange::FenceAndJoin) {
            return Err(Refusal::WrongState);
        }
        self.joining = self
            .grace
            .take()
            .map(|timer| Joining::Grace(timer, Arc::downgrade(&session.route_view())));
        Ok(session.end())
    }

    /// A failed or stale external join never emits a terminal fact.
    pub fn grace_joined(
        &mut self,
        session: &mut Session,
        timer: &GraceTimer,
        original: &OriginalId,
        joined: bool,
    ) -> Result<Decision, Refusal> {
        self.require_routes(session)?;
        let inputs = GuardValues {
            event_custody_matches_fact_custody: timer.session == self.session
                && matches!(&self.joining, Some(Joining::Grace(held,owner))
                    if held == timer && owner.ptr_eq(&Arc::downgrade(&session.route_view()))),
            event_applied_witness: joined && session.can_release(),
            ..Default::default()
        };
        if grace(Engagement::Ending, Event::SessionJoined, &inputs) != Ok(GraceChange::RecordEnd) {
            return Err(Refusal::WrongState);
        }
        Ok(self.record_own_end(session, original, "reconnect-grace-expired"))
    }

    /// The end that this server decided, with no participant as its author.
    pub(super) fn record_own_end(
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
}
