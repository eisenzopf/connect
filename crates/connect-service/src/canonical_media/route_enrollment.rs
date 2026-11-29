//! Control-side enrollment of selected packet routes. A registration owns a
//! refresh job, never a packet grant. Packets can only read published handles.
use super::*;
use crate::canonical_runtime::Runtime;
use std::sync::atomic::{AtomicU64, Ordering};

/// Owned by one physical endpoint. Credential successors start unenrolled.
/// The selection clock is only a hint. A busy pass keeps its prior generation.
#[derive(Default)]
pub(crate) struct EnrollmentGeneration(AtomicU64);

enum Endpoint {
    Native(
        Arc<Connection>,
        Option<Arc<public_continuation::Continuation>>,
    ),
    Initial(Arc<crate::initial_telephone::policy::Leg>),
    Telephone(Arc<crate::telephone_replacement::media::Policy>),
}

impl Policy {
    pub(crate) fn enroll_initial_receive_participant(
        &self,
        leg: &Arc<crate::initial_telephone::policy::Leg>,
        participant: &str,
    ) -> ControlResult<()> {
        let intent = leg.signal.origin().source();
        let entries = self.entries.snapshot().map_err(denied)?;
        for native in entries.values().filter(|native| {
            native.origin.conversation_id() == intent.conversation_id
                && native.origin.session_id() == intent.session_id
                && native.origin.participant_id() == participant
        }) {
            leg.enroll_snapshot_route(&self.store, Some(native))?;
        }
        Ok(())
    }
    fn enrollment_endpoint(&self, id: &ConnectionId) -> ControlResult<Endpoint> {
        if let Some(leg) = self.initial_target(id)? {
            return Ok(Endpoint::Initial(leg));
        }
        if let Some(leg) = self.telephone_target(id)? {
            return Ok(Endpoint::Telephone(leg));
        }
        if let Some(target) = self.replacement_target(id)? {
            let phase = target
                .current_continuation()?
                .ok_or(StreamControlError::NotReady)?;
            return Ok(Endpoint::Native(phase.entry.clone(), Some(phase)));
        }
        Ok(Endpoint::Native(self.entry(id)?, None))
    }

    pub(super) fn enroll_selected_route(
        &self,
        target: &ConnectionId,
        source: Option<&ConnectionId>,
    ) -> ControlResult<()> {
        use Endpoint::*;
        let target = self.enrollment_endpoint(target)?;
        let source = source.map(|id| self.enrollment_endpoint(id)).transpose()?;
        match (target, source) {
            (Native(target, phase), None) => target
                .register_snapshot_route_for(&self.store, None, phase.as_ref(), None)
                .map_err(packet_authority_error),
            (Native(target, phase), Some(Native(source, source_phase))) => target
                .register_snapshot_route_for(
                    &self.store,
                    Some(&source),
                    phase.as_ref(),
                    source_phase.as_ref(),
                )
                .map_err(packet_authority_error),
            (Initial(leg), None) => leg.enroll_snapshot_route(&self.store, None),
            (Telephone(leg), None) => leg.enroll_snapshot_route(&self.store, None),
            (Initial(leg), Some(Native(native, _))) | (Native(native, _), Some(Initial(leg))) => {
                leg.enroll_snapshot_route(&self.store, Some(&native))
            }
            (Telephone(leg), Some(Native(native, _)))
            | (Native(native, _), Some(Telephone(leg))) => {
                leg.enroll_snapshot_route(&self.store, Some(&native))
            }
            // SIP-to-SIP has no mixed Native snapshot and no supported packet route.
            _ => Ok(()),
        }
    }
}

impl Runtime {
    pub(crate) fn enroll_selected_media_routes(
        &self,
        session: &SessionId,
        id: &ConnectionId,
        completed: &EnrollmentGeneration,
    ) {
        let Ok(clock) = self.core.staged_media_selection_clock(session) else {
            return;
        };
        let observed = clock.generation();
        if observed != u64::MAX && completed.0.load(Ordering::Acquire) == observed {
            return;
        }
        let Ok(mut routes) = self.core.staged_media_route_preparation_hints(session, id) else {
            return;
        };
        // Unary admission is needed for direct/video-only and muted receivers too.
        routes.insert((id.clone(), None));
        let mut complete = true;
        for (target, source) in routes {
            if let Err(error) = self.media.enroll_selected_route(&target, source.as_ref()) {
                tracing::debug!(target:"connect_service::route_enrollment", ?error, receiving = source.is_some(), "Selected media registration deferred to its control owner");
                complete = false;
            }
        }
        if complete {
            completed.0.store(observed, Ordering::Release);
        }
    }
}
