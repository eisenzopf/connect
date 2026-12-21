//! Positive original B output after the owned OLD frontier. This only gives
//! the authorized candidate a receiver coordinate to validate while hidden.
use super::*;
use connect_protocol::{
    replacement_receiver_video_release::{
        OriginalFrameFloor, PresentationFloor, ReceiverVideoRelease, POST_CUT_PROFILE,
    },
    transitions::{OperationRecord, OperationState},
};

impl Runtime {
    fn receiver_video_original(
        &self,
        record: &OperationRecord,
    ) -> Option<Arc<PreparedReplacement>> {
        if record.state != OperationState::Preparing || record.cancel_requested {
            return None;
        }
        // One control observation only. Missing/busy physical metadata is
        // omitted; the original authorized status poll may observe it later.
        let root = self
            .replacements
            .try_lock()
            .ok()?
            .get(&record.record_id)?
            .clone();
        if root.origin.request().operation_id != record.operation_id
            || root.handle.is_committed()
            || root.handle.cancellation().is_cancelled()
            || tokio::time::Instant::now() >= root.deadline
        {
            return None;
        }
        Some(root)
    }

    pub(crate) fn receiver_video_post_cut(
        &self,
        record: &OperationRecord,
    ) -> Option<ReceiverVideoRelease> {
        if let Some(plan) = self
            .replacer
            .get()
            .and_then(|r| r.native_plan(&record.record_id))
        {
            return plan.provisional_floor(record);
        }
        let root = self.receiver_video_original(record)?;
        root.public_video.receiver_video_boundary(&root, false)
    }

    pub(crate) fn receiver_video_pre_cut_keyframes(
        &self,
        record: &OperationRecord,
    ) -> Option<Vec<u32>> {
        if let Some(plan) = self
            .replacer
            .get()
            .and_then(|r| r.native_plan(&record.record_id))
        {
            return plan.pre_cut_keyframes(record);
        }
        let root = self.receiver_video_original(record)?;
        let preparation = &root.public_video;
        let scope = preparation.bridge_scope.get()?;
        let output = preparation.bridge.output.get()?;
        if !scope.is_current()
            || preparation.bridge_decoded_recorded()
            || preparation.cut.get().is_some()
            || output.target() != scope.target()
        {
            return None;
        }
        output.pre_cut_keyframe_timestamps()
    }
}

impl Preparation {
    pub(super) fn receiver_video_boundary(
        &self,
        root: &PreparedReplacement,
        published: bool,
    ) -> Option<ReceiverVideoRelease> {
        if !self.cut_recorded.load(Ordering::Acquire) {
            return None;
        }
        let bridge = self.bridge_scope.get();
        let reserved = self.reserved().ok()?;
        let reservation = self.reservation().ok()?;
        let negotiated = self.negotiated.get()?;
        let cut = self.cut.get()?;
        let warm = self.warm.get()?;
        let scopes = warm.scopes();
        let [current] = scopes.as_slice() else {
            return None;
        };
        if current.is_published() != published
            || !current.is_current()
            || (!published && !warm.is_current())
            || !warm.matches_original_plan(&cut.plan)
            || !Arc::ptr_eq(current.frontier_owner(), &cut.frontier)
            || current.target() != reserved.target()
            || reservation.operation_record_id() != root.origin.record_id()
        {
            return None;
        }
        let (original, last_old_ordinal, first_public_rtp_timestamp) = if let Some(bridge) =
            bridge.filter(|_| !published || !cut.frontier.requires_final_seal())
        {
            let output = self.bridge.output.get()?;
            if !self.bridge_decoded_recorded()
                || current.target() != bridge.target()
                || output.target() != current.target()
                || output.primary_ssrc() != negotiated.native.primary_ssrc
            {
                return None;
            }
            let frame = output.first_complete()?;
            (
                frame.original_point(),
                cut.frontier.ordinal(),
                frame.rtp_timestamp(),
            )
        } else {
            // The new receiver warms against an earlier anchor. Only the final
            // sealed old egress and its subsequent whole keyframe can release it.
            if !published {
                return None;
            }
            self.require_final_keyframe_submission().ok()?;
            let frame = current.successful_final_keyframe_submission()?;
            (
                frame.original_frame().frame_realm()?,
                cut.frontier.final_ordinal()?,
                frame.timestamp_rtp(),
            )
        };
        let target = current.target();
        let observation = ReceiverVideoRelease {
            profile: if published {
                connect_protocol::replacement_receiver_video_release::PROFILE
            } else {
                POST_CUT_PROFILE
            }
            .to_owned(),
            operation_record_id: root.origin.record_id().into(),
            // Core uses the globally unique record as its mutation key.
            // The signed wire coordinate carries both original identities.
            operation_id: root.origin.request().operation_id.clone(),
            reservation_id: reservation.intent().reservation_id.clone(),
            source_connection_id: root.origin.request().connection_id.clone()?,
            target_connection_id: reservation.candidate_connection_id().into(),
            stream_id: target.logical_id.as_str().into(),
            stream_generation: target.stream_generation,
            connection_generation: target.connection_generation,
            target_generation: reservation.target_generation(),
            source_cut_id: cut.id.clone(),
            original_frame: OriginalFrameFloor {
                realm: format!("{:032x}", original.incarnation()),
                last_old_ordinal: last_old_ordinal.to_string(),
                ordinal: original.ordinal().to_string(),
            },
            floor: PresentationFloor::WebrtcRtp {
                physical_writer_incarnation: format!("{:032x}", target.physical_writer_incarnation),
                primary_ssrc: negotiated.native.primary_ssrc,
                first_public_rtp_timestamp,
            },
        };
        if original.incarnation() != cut.frontier.realm_incarnation() {
            return None;
        }
        if published {
            observation.validate().ok()?;
        } else {
            observation.validate_post_cut().ok()?;
        }
        Some(observation)
    }
}
