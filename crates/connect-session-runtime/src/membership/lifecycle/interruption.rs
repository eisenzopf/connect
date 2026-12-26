//! The server's own end of a Session whose handoff stopped half way. Nobody can
//! say who hears whom any more, so the Session is fenced, joined and ended.
use super::*;
use connect_orchestration::typed::{
    connection_selection::{Event, GuardValues},
    presence::{grace, Engagement, GraceChange},
};
use std::sync::Weak;

/// The reason that the ended Session and its receipt carry.
pub const INTERRUPTED: &str = "handoff-interrupted";

/// Names the one interruption that fenced this Session.
#[derive(Clone)]
pub struct Interruption {
    fence: Arc<()>,
    routes: Weak<crate::RouteView>,
}
impl Interruption {
    fn is(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.fence, &other.fence) && self.routes.ptr_eq(&other.routes)
    }
}

impl SessionMembership {
    /// Fences the Session at once. Asking again gives the same interruption,
    /// so an end that could not be saved can be tried again. A Session that is
    /// already ending for another reason refuses.
    pub fn interrupt(
        &mut self,
        session: &mut Session,
    ) -> Result<(Interruption, Vec<Effect>), Refusal> {
        self.require_routes(session)?;
        // A participant's own end may already be waiting for the same cut.
        session.release_uncertain_handoffs();
        if let Some(Joining::Interrupted(held)) = &self.joining {
            return Ok((held.clone(), Vec::new()));
        }
        if session.fenced_for_end() {
            return Err(Refusal::WrongState);
        }
        let inputs = GuardValues {
            event_custody_matches_fact_custody: true,
            ..Default::default()
        };
        if grace(self.chart_engagement(), Event::HandoffSwitchLost, &inputs)
            != Ok(GraceChange::FenceAndJoin)
        {
            return Err(Refusal::WrongState);
        }
        let interruption = Interruption {
            fence: Arc::new(()),
            routes: Arc::downgrade(&session.route_view()),
        };
        self.joining = Some(Joining::Interrupted(interruption.clone()));
        self.grace = None;
        Ok((interruption, session.end()))
    }

    /// A failed or stale external join never emits a terminal fact.
    pub fn interruption_joined(
        &mut self,
        session: &mut Session,
        interruption: &Interruption,
        original: &OriginalId,
        joined: bool,
    ) -> Result<Decision, Refusal> {
        self.require_routes(session)?;
        let inputs = GuardValues {
            event_custody_matches_fact_custody: matches!(
                &self.joining,
                Some(Joining::Interrupted(held)) if held.is(interruption)
                    && held.routes.ptr_eq(&Arc::downgrade(&session.route_view()))
            ),
            event_applied_witness: joined && session.can_release(),
            ..Default::default()
        };
        if grace(Engagement::Ending, Event::SessionJoined, &inputs) != Ok(GraceChange::RecordEnd) {
            return Err(Refusal::WrongState);
        }
        Ok(self.unrequested_end(session, original, INTERRUPTED))
    }
}
