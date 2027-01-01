//! Control-side enrollment of selected packet routes. A registration owns a
//! refresh job, never a packet grant. Packets can only read published handles.
mod owner;
use super::sip_installed::Requested;
use super::*;
use crate::canonical_runtime::Runtime;
use rvoip_core::participant::ParticipantRole;
use std::sync::atomic::{AtomicU64, Ordering};

/// Owned by one physical endpoint. Credential successors start unenrolled.
/// The selection clock is only a hint. A busy pass keeps its prior generation.
pub(crate) struct EnrollmentGeneration(AtomicU64);
impl Default for EnrollmentGeneration {
    fn default() -> Self {
        // Zero is a valid first selection generation.
        Self(AtomicU64::new(u64::MAX))
    }
}

impl EnrollmentGeneration {
    // One custodian per physical endpoint. A pending hint coalesces
    // and survives the interval before that owner's next subscription.
    fn wake_pending(&self, installed: &Self, changed: &tokio::sync::Notify) {
        if std::ptr::eq(self, installed) {
            changed.notify_one();
        }
    }

    /// Every route selected at this generation has been observed.
    pub(crate) fn completed(&self, selection: u64) -> bool {
        selection != u64::MAX && self.0.load(Ordering::Acquire) == selection
    }

    pub(crate) fn invalidate(&self) {
        self.0.store(u64::MAX, Ordering::Release);
    }

    /// Audio source eligibility can change while selected stream identities stay
    /// the same. A pending physical projection cannot complete the new role.
    pub(crate) fn observe_role(
        &self,
        previous: &mut Option<ParticipantRole>,
        observed: Option<ParticipantRole>,
        desired: &ParticipantRole,
    ) {
        if observed.as_ref() == Some(desired) && *previous != observed {
            self.invalidate();
            *previous = observed;
        }
    }
}

enum Endpoint {
    Native(
        Arc<Connection>,
        Option<Arc<public_continuation::Continuation>>,
    ),
    Initial(Arc<crate::initial_telephone::policy::Leg>),
    Telephone(Arc<crate::telephone_replacement::media::Policy>),
}

impl Policy {
    #[cfg(feature = "test-support")]
    pub(crate) fn busy_first_routes_for_test(&self) -> Arc<std::sync::atomic::AtomicUsize> {
        self.busy_first_routes.clone()
    }
    pub(crate) fn enroll_initial_receive_participant(
        &self,
        leg: &Arc<crate::initial_telephone::policy::Leg>,
        participant: &str,
    ) -> ControlResult<()> {
        let intent = leg.signal.origin().source();
        let entries = self.entries.snapshot().map_err(denied)?;
        for native in entries.session(&intent.session_id).filter(|native| {
            native.origin.conversation_id() == intent.conversation_id
                && native.origin.session_id() == intent.session_id
                && native.origin.participant_id() == participant
        }) {
            leg.enroll_snapshot_route(&self.store, Some(native))?;
        }
        Ok(())
    }
    fn left_with_signals(&self, id: &ConnectionId) -> bool {
        self.entry(id)
            .is_ok_and(|entry| entry.origin.signals_only())
    }
    fn enrollment_endpoint(&self, id: &ConnectionId) -> ControlResult<Endpoint> {
        if let Some(leg) = self.initial_target(id)? {
            return Ok(Endpoint::Initial(leg));
        }
        if let Some(leg) = self.telephone_target(id)? {
            return Ok(Endpoint::Telephone(leg));
        }
        if let Some(target) = self.replacement_target(id)? {
            if target.packet_publication_is_ordinary() {
                return Ok(Endpoint::Native(self.entry(id)?, None));
            }
            let phase = target
                .current_continuation()?
                .ok_or(StreamControlError::NotReady)?;
            return Ok(Endpoint::Native(phase.entry.clone(), Some(phase)));
        }
        Ok(Endpoint::Native(self.entry(id)?, None))
    }

    pub(crate) fn enroll_selected_route(
        &self,
        core: &rvoip_core::Orchestrator,
        session: &SessionId,
        target: &ConnectionId,
        source: Option<&ConnectionId>,
    ) -> ControlResult<()> {
        self.enroll_selected(core, session, target, source, None)
    }

    fn enroll_selected(
        &self,
        core: &rvoip_core::Orchestrator,
        session: &SessionId,
        target: &ConnectionId,
        source: Option<&ConnectionId>,
        projection: Option<&mut owner::Selection>,
    ) -> ControlResult<()> {
        use Endpoint::*;
        let target_id = target;
        let source_id = source;
        let target = self.enrollment_endpoint(target)?;
        let source = source.map(|id| self.enrollment_endpoint(id)).transpose()?;
        match (target, source) {
            (Initial(leg), None) if leg.uses_installed_rtp() => {
                let ports = core
                    .try_selected_rtp_publishers(session, target_id)
                    .map_err(super::established_native::core_rtp_metadata_error)?;
                if ports.is_empty() {
                    return Err(StreamControlError::NotReady);
                }
                for port in &ports {
                    leg.enroll_installed_rtp(&self.store, Requested::publish(port))?;
                }
                Ok(())
            }
            (Telephone(leg), None) if leg.established_origin().is_some() => {
                let ports = core
                    .try_selected_rtp_publishers(session, target_id)
                    .map_err(super::established_native::core_rtp_metadata_error)?;
                if ports.is_empty() {
                    return Err(StreamControlError::NotReady);
                }
                for port in &ports {
                    leg.enroll_installed_rtp(&self.store, Requested::publish(port))?;
                }
                Ok(())
            }
            (Native(target, None), None) if target.has_ordinary_established_rtp() => {
                let publishers = core
                    .try_selected_rtp_publishers(session, target_id)
                    .map_err(super::established_native::core_rtp_metadata_error)?;
                target
                    .install_selected_rtp_publishers(&self.store, &publishers)
                    .map_err(packet_authority_error)?;
                Ok(())
            }
            (Native(target, None), Some(Native(source, None)))
                if target.has_ordinary_established_rtp()
                    && source.has_ordinary_established_rtp() =>
            {
                let source_id = ConnectionId::from_string(source.origin.runtime_connection_id());
                let edges = core
                    .try_selected_rtp_pair(session, target_id, &source_id)
                    .map_err(super::established_native::core_rtp_metadata_error)?;
                let routes = edges
                    .iter()
                    .cloned()
                    .map(|edge| (source.clone(), None, edge));
                if let Some(mut staged) = target
                    .stage_selected_rtp(&self.store, None, &[], routes)
                    .map_err(packet_authority_error)?
                {
                    rvoip_core::staged_streams::StagedRtpAuthority::commit(&mut staged);
                }
                if let Some(project) = projection {
                    project.pair(&source, &target, edges);
                }
                Ok(())
            }
            (Native(target, phase), None) => {
                target
                    .register_snapshot_route_for(&self.store, None, phase.as_ref(), None)
                    .map_err(packet_authority_error)?;
                if target.moved_with_voice_alone() {
                    let publishers = core
                        .try_selected_rtp_publishers(session, target_id)
                        .map_err(super::established_native::core_rtp_metadata_error)?;
                    target
                        .renew_opened_cameras(&self.store, &publishers)
                        .map_err(packet_authority_error)?;
                }
                Ok(())
            }
            (Native(target, phase), Some(Native(source, source_phase))) => {
                target
                    .register_snapshot_route_for(
                        &self.store,
                        Some(&source),
                        phase.as_ref(),
                        source_phase.as_ref(),
                    )
                    .map_err(packet_authority_error)?;
                if target.moved_with_voice_alone() || source.moved_with_voice_alone() {
                    // The pictures between such a device and another one use
                    // installed routes. A change of a role ended the old ones.
                    let source_id =
                        ConnectionId::from_string(source.origin.runtime_connection_id());
                    let pictures = core
                        .try_selected_rtp_pair(session, target_id, &source_id)
                        .map_err(super::established_native::core_rtp_metadata_error)?
                        .into_iter()
                        .filter(|edge| {
                            edge.source.binding.negotiated.requested.medium == Medium::Video
                        })
                        .map(|edge| (source.clone(), None, edge));
                    if let Some(mut staged) = target
                        .stage_selected_rtp(&self.store, None, &[], pictures)
                        .map_err(packet_authority_error)?
                    {
                        rvoip_core::staged_streams::StagedRtpAuthority::commit(&mut staged);
                    }
                }
                // Audio of a moved device never has an installed port here,
                // so Core's own selection says who hears whom.
                if let Some(project) = projection.filter(|_| owner::after_move(&source, &target)) {
                    let source_id =
                        ConnectionId::from_string(source.origin.runtime_connection_id());
                    let edges = core
                        .try_selected_rtp_pair(session, target_id, &source_id)
                        .map_err(super::established_native::core_rtp_metadata_error)?;
                    project.moved(&source, &target, &edges);
                }
                Ok(())
            }
            (Initial(leg), None) => leg.enroll_snapshot_route(&self.store, None),
            (Telephone(leg), None) => leg.enroll_snapshot_route(&self.store, None),
            (Initial(leg), Some(Native(native, None)))
            | (Native(native, None), Some(Initial(leg)))
                if leg.uses_installed_rtp() && native.may_pair_with_installed_sip() =>
            {
                let edges = core
                    .try_selected_rtp_pair(
                        session,
                        target_id,
                        source_id.ok_or(StreamControlError::Authority)?,
                    )
                    .map_err(super::established_native::core_rtp_metadata_error)?;
                for edge in &edges {
                    leg.enroll_installed_rtp(&self.store, Requested::pair(&native, edge))?;
                }
                Ok(())
            }
            (Telephone(leg), Some(Native(native, None)))
            | (Native(native, None), Some(Telephone(leg)))
                if leg.established_origin().is_some() && native.has_ordinary_established_rtp() =>
            {
                let edges = core
                    .try_selected_rtp_pair(
                        session,
                        target_id,
                        source_id.ok_or(StreamControlError::Authority)?,
                    )
                    .map_err(super::established_native::core_rtp_metadata_error)?;
                for edge in &edges {
                    leg.enroll_installed_rtp(&self.store, Requested::pair(&native, edge))?;
                }
                Ok(())
            }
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
    pub(crate) fn refresh_native_quic_routes(&self, id: &ConnectionId) {
        if let Ok(entry) = self.media.entry(id) {
            if entry.established_quic.is_some() {
                entry.enrollment.invalidate();
                self.enroll_selected_media_routes(
                    &SessionId::from_string(entry.origin.session_id()),
                    id,
                    &entry.enrollment,
                );
            }
        }
    }

    pub(crate) fn enroll_selected_media_routes(
        &self,
        session: &SessionId,
        id: &ConnectionId,
        completed: &EnrollmentGeneration,
    ) {
        if self
            .try_enroll_selected_media_routes(session, id, completed)
            .is_err()
        {
            // Only external selection attempts call this wrapper. The
            // custodian calls try_enroll directly and waits for the exact
            // cause of a busy pass. Never feed it its own refusal.
            if let Ok(entry) = self.media.entry(id) {
                if entry.origin.session_id() == session.as_str() {
                    completed.wake_pending(&entry.enrollment, &entry.physical_retirement.changed);
                }
            }
        }
    }

    pub(crate) fn try_enroll_selected_media_routes(
        &self,
        session: &SessionId,
        id: &ConnectionId,
        completed: &EnrollmentGeneration,
    ) -> connect_protocol::Result<()> {
        let clock = self
            .core
            .staged_media_selection_clock(session)
            .map_err(crate::canonical_runtime::participant_observation_error)?;
        let observed = clock.generation();
        if observed != u64::MAX && completed.0.load(Ordering::Acquire) == observed {
            return Ok(());
        }
        let mut projection = owner::Selection::begin(self, session, id, completed)?;
        let mut routes = self
            .core
            .staged_media_route_preparation_hints(session, id)
            .map_err(crate::canonical_runtime::participant_observation_error)?;
        routes.insert((id.clone(), None));
        let mut incomplete = None;
        for (target, source) in routes {
            // Core still lists the streams of a person whose credential was
            // narrowed to signals. No route of theirs can be installed, which
            // is settled and must not hold back the routes of the others.
            if self.media.left_with_signals(&target)
                || source
                    .as_ref()
                    .is_some_and(|id| self.media.left_with_signals(id))
            {
                continue;
            }
            if let Err(error) = self.media.enroll_selected(
                &self.core,
                session,
                &target,
                source.as_ref(),
                projection.as_mut(),
            ) {
                tracing::debug!(target:"connect_service::route_enrollment", ?error, receiving = source.is_some(), "Selected media registration refused");
                let error = match error {
                    StreamControlError::NotReady | StreamControlError::MetadataBusy => {
                        connect_protocol::Error::new(
                            "authority-busy",
                            "A selected media route is still being published",
                        )
                    }
                    _ => connect_protocol::Error::forbidden(),
                };
                if incomplete.is_none() || error.code == "forbidden" {
                    incomplete = Some(error);
                }
            }
        }
        // A busy publisher or receiver makes the whole observation
        // incomplete. A partial roster must not withdraw missing routes.
        if let Some(error) = incomplete {
            return Err(error);
        }
        if let Some(project) = projection {
            project.finish(
                || clock.generation() == observed,
                |id| self.media.in_private_audio(&ConnectionId::from_string(id)),
            )?;
        }
        if clock.generation() != observed {
            return Err(connect_protocol::Error::new(
                "authority-busy",
                "The selected media routes changed during enrollment",
            ));
        }
        completed.0.store(observed, Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod role_enrollment_tests {
    use super::*;

    #[tokio::test]
    async fn external_refusals_wake_only_the_exact_endpoint_and_coalesce() {
        let current = EnrollmentGeneration::default();
        let prior = EnrollmentGeneration::default();
        let listener = tokio::sync::Notify::new();
        let armed = listener.notified();
        tokio::pin!(armed);
        armed.as_mut().enable();
        prior.wake_pending(&current, &listener);
        tokio::select! {biased;
            _=&mut armed=>panic!("stale enrollment woke a different credential"),
            _=tokio::task::yield_now()=>{},
        }
        current.wake_pending(&current, &listener);
        tokio::time::timeout(std::time::Duration::from_millis(100), armed)
            .await
            .unwrap();
        for _ in 0..32 {
            current.wake_pending(&current, &listener);
        }
        tokio::time::timeout(std::time::Duration::from_millis(100), listener.notified())
            .await
            .unwrap();
        tokio::select! {biased;
            _=listener.notified()=>panic!("duplicate retries were queued"),
            _=tokio::task::yield_now()=>{},
        }
        assert_eq!(current.0.load(Ordering::Acquire), u64::MAX);
    }

    #[test]
    fn sip_role_cycle_invalidates_enrollment_at_the_confirmed_role_even_with_unchanged_selection() {
        let enrollment = EnrollmentGeneration::default();
        let observer = ParticipantRole::Observer;
        let speaker = ParticipantRole::Custom("participant".into());
        let mut previous = Some(observer.clone());
        let selection = 7;
        enrollment.0.store(selection, Ordering::Release);

        // The phone's last enrollment ran while Core still excluded it as an audio source.
        enrollment.observe_role(&mut previous, Some(observer.clone()), &speaker);
        assert_eq!(enrollment.0.load(Ordering::Acquire), selection);

        // A sibling now finishes the shared role projection without moving the selection clock.
        enrollment.observe_role(&mut previous, Some(speaker.clone()), &speaker);
        assert_eq!(enrollment.0.load(Ordering::Acquire), u64::MAX);
        assert_eq!(previous.as_ref(), Some(&speaker));
        enrollment.0.store(selection, Ordering::Release);

        enrollment.observe_role(&mut previous, Some(speaker.clone()), &speaker);
        assert_eq!(enrollment.0.load(Ordering::Acquire), selection);
        enrollment.observe_role(&mut previous, Some(observer.clone()), &observer);
        assert_eq!(enrollment.0.load(Ordering::Acquire), u64::MAX);
        assert_eq!(previous.as_ref(), Some(&observer));
    }
}
