//! One preparation, always against the original held media pair. Only an
//! explicit unpublished metadata refusal may wait for Core and try again.
use super::{NativeMove, Video};
use crate::{
    canonical_media::{owner_continuation::Invocation, *},
    canonical_runtime::Runtime,
    session_runtime::replace_participant_control::HeldPhase,
};
use connect_media::replace::{target::Preroll, LiveRefusal};
use rvoip_core::{
    ids::StreamId,
    staged_streams::{
        device_replacement::{VideoReplacementPreparation, VideoReplacementPreparationAttempt},
        public_video_reservation::PublicVideoReservationPreparation,
        reliable_data::same_credential,
    },
};
use rvoip_webrtc::canonical::ReservedVideoPortBinding;
use std::sync::OnceLock;
use tokio::time::Instant;

#[derive(Default)]
pub(super) struct Resources {
    pub(super) reserved: OnceLock<Arc<PublicVideoReservationPreparation>>,
    pub(super) negotiated: OnceLock<ReservedVideoPortBinding>,
    preview: OnceLock<Arc<VideoReplacementPreparation>>,
}

impl NativeMove {
    pub(in crate::canonical_media) fn prepare_video(
        self: &Arc<Self>,
        worker: &tokio::runtime::Handle,
    ) -> Result<Option<()>, LiveRefusal> {
        let Some(video) = &self.video else {
            return Ok(Some(()));
        };
        let runtime = self.current().map_err(|_| LiveRefusal::Forbidden)?;
        let prepared = self.prepared.get().ok_or(LiveRefusal::Stale)?;
        let started = self.started.get().ok_or(LiveRefusal::Stale)?;
        if !self.video_selected() || prepared.is_committed() {
            return Err(LiveRefusal::Forbidden);
        }
        if let Some(original) = &video.reserved {
            if video.resources.reserved.get().is_none() {
                let held = Invocation {
                    root: self.clone(),
                    phase: HeldPhase::ReserveVideo,
                };
                let stream = StreamId::from_string(&original.public_stream_id);
                let Some(reserved) = runtime
                    .core
                    .try_prepare_staged_public_video_reservation_with_held(prepared, &stream, &held)
                    .map_err(|_| LiveRefusal::Forbidden)?
                else {
                    return Ok(None);
                };
                video
                    .resources
                    .reserved
                    .set(Arc::new(reserved))
                    .map_err(|_| LiveRefusal::Stale)?;
            }
            if video.resources.negotiated.get().is_none() {
                // Runs on C1's blocking control carrier. No reader or Core
                // control object is retained across this physical wait.
                worker.block_on(video.bind(self, &runtime))?;
            }
        }
        if !self.receives_video() || video.preview().is_some() {
            return Ok(Some(()));
        }
        let request = video.private();
        let held = Invocation {
            root: self.clone(),
            phase: HeldPhase::VideoPreroll {
                request: request.clone(),
                expected_revision: started.controller.revision(),
            },
        };
        let prepared = runtime
            .core
            .prepare_staged_device_replacement_video_with_held(prepared, &request, &held)
            .map_err(|error| {
                tracing::debug!(target: "connect_service::session_runtime::replacement",
                    %error, "Replacement picture preparation refused");
                LiveRefusal::Forbidden
            })?;
        match prepared {
            VideoReplacementPreparationAttempt::MetadataBusy { deadline }
                if Instant::now() < deadline =>
            {
                Ok(None)
            }
            VideoReplacementPreparationAttempt::MetadataBusy { .. } => Err(LiveRefusal::Expired),
            VideoReplacementPreparationAttempt::Prepared(route) => {
                if !route.is_current()
                    || !self.video_selected()
                    || route.sources().is_empty()
                    || !route.sources().iter().all(|s| {
                        let is = |origin: &NativeMediaOrigin| {
                            s.connection.as_str() == origin.runtime_connection_id()
                                && s.connection_generation == origin.generation()
                                && s.membership_epoch == origin.membership_epoch()
                                && s.participant.as_str() == origin.participant_id()
                                && s.session.as_str() == origin.session_id()
                                && s.conversation.as_str() == origin.conversation_id()
                        };
                        self.retained.origin.device().is_some_and(|kept| is(kept))
                            // Another person's camera has its own mapped
                            // receiver. The reserved preview shows only the
                            // retained person.
                            || (video.reserved.is_none()
                                && self.moves_others()
                                && self
                                    .member(&runtime, &s.connection)
                                    .is_ok_and(|other| is(&other.origin)))
                    })
                {
                    return Err(LiveRefusal::Forbidden);
                }
                video
                    .resources
                    .preview
                    .set(Arc::new(route))
                    .map_err(|_| LiveRefusal::Stale)?;
                Ok(Some(()))
            }
        }
    }
}

impl Video {
    pub(in crate::canonical_media) fn preview(&self) -> Option<&Arc<VideoReplacementPreparation>> {
        self.resources.preview.get()
    }
    async fn bind(&self, root: &NativeMove, runtime: &Runtime) -> Result<(), LiveRefusal> {
        let physical = self.resources.reserved.get().ok_or(LiveRefusal::Stale)?;
        let peer = root
            .allocated
            .get()
            .and_then(|a| a.peer.upgrade())
            .ok_or(LiveRefusal::Stale)?;
        let host = runtime.webrtc.get().ok_or(LiveRefusal::Forbidden)?;
        let adapter = host.adapter();
        let handle = root.prepared.get().ok_or(LiveRefusal::Stale)?;
        let cancelled = handle.cancellation();
        let until = root.deadline;
        let native = tokio::select! {biased;
            _=root.cancel.cancelled()=>return Err(LiveRefusal::Stale),
            _=cancelled.cancelled()=>return Err(LiveRefusal::Stale),
            _=tokio::time::sleep_until(until)=>return Err(LiveRefusal::Expired),
            resource=adapter.reserved_video_port_binding(&root.candidate,&peer,until)=>resource.map_err(|_|LiveRefusal::Forbidden)?,
        };
        let port = physical.target();
        if !physical.is_current()
            || !physical.matches_original_preparation(handle)
            || native.conversation_id != *physical.conversation()
            || native.session_id != *physical.session()
            || native.connection_id != root.candidate
            || native.native.logical_stream_id != port.logical_id
            || native.transport_stream_id != port.transport_id
            || native.stream_generation != port.stream_generation
            || native.connection_generation != port.connection_generation
            || native.physical_writer_incarnation != port.physical_writer_incarnation
            || native.realm_incarnation != physical.realm_incarnation()
        {
            return Err(LiveRefusal::Forbidden);
        }
        root.current().map_err(|_| LiveRefusal::Forbidden)?;
        self.resources
            .negotiated
            .set(native)
            .map_err(|_| LiveRefusal::Stale)?;
        root.video_progress("negotiated");
        Ok(())
    }
}

/// The signed decoder observation is separate. This checks that the exact
/// preparation is current and Core recorded a successful transport write
/// for every original private route. Enqueue or SDP alone cannot count.
impl Preroll for Video {
    fn is_current(&self) -> bool {
        let Some(preview) = self.preview().filter(|p| p.is_current()) else {
            return false;
        };
        let deliveries = preview.delivery_observations();
        !deliveries.is_empty()
            && deliveries.iter().all(|d| {
                let Some(ok) = d.outcome_names.iter().position(|name| *name == "ok") else {
                    return false;
                };
                !d.saturated
                    && d.phases
                        .iter()
                        .any(|phase| phase.phase == "io-result" && phase.outcomes[ok] > 0)
            })
            && self.resources.reserved.get().is_none_or(|p| p.is_current())
    }
}

struct Reservation(MediaOwner);
impl MediaAuthorityLease for Reservation {
    fn authority(&self) -> &MediaOwner {
        &self.0
    }
}

impl Invocation {
    pub(in crate::canonical_media) fn reserve_video(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        reserved: &PublicVideoReservationPreparation,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let deny = || StreamControlError::Authority;
        let start = &self.started()?.start;
        let handle = self.root.prepared.get().ok_or_else(deny)?;
        let setup = self
            .root
            .video
            .as_ref()
            .and_then(|v| v.reserved.as_ref())
            .ok_or_else(deny)?;
        if !matches!(self.phase, HeldPhase::ReserveVideo)
            || !matches!(scope.purpose, MediaPurpose::Control)
            || !std::ptr::eq(policy, Arc::as_ptr(&start.policy))
            || !reserved.is_current()
            || !reserved.matches_original_preparation(handle)
            || reserved.original_intent() != handle.intent()
            || reserved.target().logical_id.as_str() != setup.public_stream_id
            || scope.connection != &self.root.candidate
            || scope.conversation != reserved.conversation()
            || scope.session != reserved.session()
            || !same_credential(scope.principal, &start.principal)
        {
            return Err(deny());
        }
        let mut owner = self.owner(scope.connection)?;
        owner.may_route_source = false;
        owner.send_media.clear();
        owner.receive_media.clear();
        Ok(Box::new(Reservation(owner)))
    }
}
