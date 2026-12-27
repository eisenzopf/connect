//! Signed receiver-B proof. The queue slot and receipt capability are
//! reserved before this original can enter its irreversible cut.
use super::{NativeMove, Video};
use crate::{
    canonical_native::Reply,
    canonical_receiver_video_release::{Reservation, RECEIVER_OVERLAP_DRAIN},
    canonical_runtime::{Physical, Runtime},
    session_runtime::replace_submit,
    StoreInvocationAuthority,
};
use connect_protocol::{webrtc_public_video_phase::ReadyMarker, Error, Result};
use rvoip_core::staged_streams::receive_drain::{ReceiveDrainControl, ReceiveDrainLimit};
use rvoip_uctp::v2::auth_dispatch::{AuthorizedEnvelope, ReceiverVideoReleaseOrigin};
use std::sync::Arc;
use tokio::time::Instant;

pub(super) struct Receipt {
    pub(super) marker: ReadyMarker,
    pub(super) dispatch: Arc<ReceiverVideoReleaseOrigin>,
    pub(super) reservation: Reservation,
    pub(super) drain: Option<ReceiveDrainControl>,
    digest: Option<String>,
}

impl Runtime {
    pub(crate) fn session_public_video_ready(
        self: &Arc<Self>,
        command: &AuthorizedEnvelope,
        physical: &Arc<Physical>,
    ) -> Result<Reply> {
        let intent = crate::canonical_native::intent(command.envelope())?;
        if let Some(reply) = self.replayed_decoder_receipt(&intent, command, physical)? {
            return Ok(reply);
        }
        let evidence = &intent.offer["replacement_preparation"];
        let record = evidence["operation_record_id"]
            .as_str()
            .ok_or_else(Error::forbidden)?;
        let bridge =
            evidence["profile"] == connect_protocol::webrtc_public_video_bridge::READY_PROFILE;
        let evidence = evidence.clone();
        let owner = self.replacer.get().ok_or_else(Error::forbidden)?;
        let (key, original, slot, named) =
            owner.find_record(record).ok_or_else(Error::forbidden)?;
        let root = owner.native_plan(record).ok_or_else(Error::forbidden)?;
        let allocation = root.allocated.get().ok_or_else(Error::forbidden)?;
        let video = root.video.as_ref().ok_or_else(Error::forbidden)?;
        if original != root.original
            || slot != root.slot
            || key.operation != intent.operation_id
            || allocation.video.is_none()
            || !Arc::ptr_eq(&root.current()?, self)
            || physical.binding.transport() != rvoip_core::Transport::WebSocket
            || allocation.intent.connection_id != intent.connection_id
            || allocation.intent.session_id != intent.session_id
            || allocation.intent.conversation_id != intent.conversation_id
        {
            return Err(Error::forbidden());
        }
        allocation.current(physical, command)?;
        let arrival = root.arrival(self, command, physical, intent)?;
        if !arrival.physical_valid || arrival.webrtc.is_none() {
            return Err(Error::forbidden());
        }
        let (view, status) = owner
            .view_status(slot, &original)
            .ok_or_else(Error::forbidden)?;
        if view.record_id != video.context(&root, false)?.operation_record_id {
            return Err(Error::forbidden());
        }
        allocation.current(physical, command)?;
        if bridge {
            let marker = serde_json::from_value(evidence).map_err(|_| Error::forbidden())?;
            video
                .bridge
                .as_ref()
                .ok_or_else(Error::forbidden)?
                .decode(&root, marker)?;
        } else {
            let marker: ReadyMarker =
                serde_json::from_value(evidence).map_err(|_| Error::forbidden())?;
            marker.validate_shape()?;
            video.capture_ready(self, &root, command, physical, marker)?;
            allocation.current(physical, command)?;
            if !video
                .public
                .confirmed
                .swap(true, std::sync::atomic::Ordering::AcqRel)
            {
                video.public.signal.notify_one();
                root.video_progress("public-decoded");
            }
        }
        root.remember_observation(&arrival.intent)?;
        Ok(Reply {
            record: replace_submit::live_record(&key.operation, &named, &view, &status),
            answered: false,
        })
    }
}

/// The receiver signed the stream revision its challenge named, not the live
/// one, which preparing the private media has already advanced.
pub(super) fn receipt_digest(
    track: &serde_json::Value,
    binding: &serde_json::Value,
) -> Result<String> {
    crate::canonical_replacement::receipt_track_digest(
        track,
        binding,
        connect_media::replace::target::ReadyGate::STREAM_REVISION,
    )
}

impl Video {
    fn capture_ready(
        &self,
        runtime: &Runtime,
        root: &NativeMove,
        command: &AuthorizedEnvelope,
        physical: &Arc<Physical>,
        marker: ReadyMarker,
    ) -> Result<bool> {
        let _guard = self.public.captured.try_lock().map_err(|_| {
            Error::new(
                "authority-busy",
                "Original public receiver observation in progress",
            )
        })?;
        let c = self.context(root, false)?;
        let payload = &command.envelope().original()["payload"];
        let track = payload.get("handoff_receipt_track");
        if track.is_some() != physical.negotiated_receipts.selected() {
            return Err(Error::forbidden());
        }
        let binding = &payload["replacement_preparation"]["public_video_readiness"]["binding"];
        let digest = track
            .map(|object| receipt_digest(object, binding))
            .transpose()?;
        if let Some(saved) = self.public.ready.get() {
            return if saved.marker == marker && saved.digest == digest {
                Ok(false)
            } else {
                Err(Error::new(
                    "conflict",
                    "Original public receiver observation changed",
                ))
            };
        }
        let challenge = self.challenge(root)?;
        marker.validate(&c, &challenge)?;
        self.require_submission(false, false)?;
        let dispatch = command
            .receiver_video_release_origin(
                c.operation_record_id,
                c.target_generation,
                root.deadline,
            )
            .map_err(|_| Error::forbidden())?;
        let mut drain = None;
        let mut capacity: Option<Box<dyn Send + Sync>> = None;
        if let Some(digest) = &digest {
            let verified = command
                .authority::<StoreInvocationAuthority>()
                .and_then(|a| a.peer_guard())
                .filter(|a| a.current())
                .ok_or_else(Error::forbidden)?;
            let key = &verified.key;
            let proof = rvoip_auth_core::sig9421::PrincipalVerificationKey::from_current(
                command.principal(),
                verified.key_id().to_owned(),
                rvoip_auth_core::sig9421::ResolvedVerificationKey {
                    public_key: key.public_key.clone(),
                    algorithm: key.algorithm.as_str().into(),
                    not_before: chrono::DateTime::from_timestamp(key.not_before, 0),
                    expires_at: chrono::DateTime::from_timestamp(key.expires_at, 0),
                    revoked: false,
                },
            )
            .map_err(|_| Error::forbidden())?;
            dispatch
                .bind_publication_receipt(command, proof, digest.clone())
                .map_err(|_| Error::forbidden())?;
            let tenant = command
                .principal()
                .tenant
                .as_deref()
                .ok_or_else(Error::forbidden)?;
            let slots = runtime
                .control_owners
                .publication_notice_slots(tenant, root.source.origin.conversation_id())
                .map_err(|_| {
                    Error::new("capacity-exceeded", "Publication notice capacity exhausted")
                })?;
            capacity = Some(Box::new(slots));
        }
        let reservation = physical
            .video_releases
            .reserve_scoped(capacity)
            .map_err(|_| Error::new("capacity-exceeded", "Receiver release queue is full"))?;
        root.current()?;
        if !root.video_selected() {
            return Err(Error::forbidden());
        }
        root.allocated
            .get()
            .ok_or_else(Error::forbidden)?
            .current(physical, command)?;
        if physical.negotiated_receipts.overlap_selected() {
            let stream = track
                .and_then(|v| v["stream_id"].as_str())
                .ok_or_else(Error::forbidden)?;
            dispatch
                .bind_presented_tracks(vec![stream.to_owned()])
                .map_err(|_| Error::forbidden())?;
            let until = command
                .principal()
                .expires_at
                .ok_or_else(Error::forbidden)?;
            let incumbent_cap = chrono::DateTime::from_timestamp(root.controller.deadline(), 0)
                .ok_or_else(Error::forbidden)?;
            let remaining = (until.min(incumbent_cap) - chrono::Utc::now())
                .to_std()
                .map_err(|_| Error::forbidden())?;
            let limit = ReceiveDrainLimit {
                duration: RECEIVER_OVERLAP_DRAIN,
                not_after: Instant::now() + remaining,
            };
            drain = Some(
                root.prepared
                    .get()
                    .ok_or_else(Error::forbidden)?
                    .freeze_receive_drain(limit)
                    .map_err(|_| Error::forbidden())?,
            );
        }
        self.public
            .ready
            .set(Receipt {
                marker,
                dispatch,
                reservation,
                drain,
                digest,
            })
            .map_err(|_| Error::forbidden())?;
        Ok(true)
    }
}

#[cfg(feature = "test-support")]
impl crate::Service {
    /// Capture the installed dispatch for one authenticated B-Ready while
    /// the owner still has the original plan. The snapshot observer cannot
    /// acknowledge a notice, present a track, or prolong a media grant.
    #[doc(hidden)]
    pub fn session_publication_receipt_observer_for_test(
        &self,
        record: &str,
        operation: &str,
    ) -> Result<Box<dyn Fn() -> serde_json::Value + Send + Sync>> {
        let plan = self
            .canonical_runtime
            .get()
            .and_then(|runtime| runtime.replacer.get())
            .and_then(|owner| owner.native_plan(record))
            .filter(|plan| plan.operation == operation)
            .ok_or_else(Error::forbidden)?;
        let receipt = plan
            .video
            .as_ref()
            .and_then(|v| v.public.ready.get())
            .ok_or_else(Error::forbidden)?;
        if receipt.marker.operation_record_id != record || receipt.dispatch.receipt().is_none() {
            return Err(Error::forbidden());
        }
        let dispatch = receipt.dispatch.clone();
        Ok(Box::new(move || {
            dispatch
                .receipt()
                .expect("original receipt is write-once")
                .snapshot()
        }))
    }
}
