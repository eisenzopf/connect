//! The validated original is the only key to the current preparation.
//! On a cold read the finish owns a historical release, never a live
//! allocation or an effect reconstructed from a client-provided marker.
use super::*;
use crate::session_runtime::replace::observation::ReplacementObservation;
use connect_protocol::{
    replacement_receiver_video_release::PresentationFloor, transitions::OperationState,
    webrtc_public_video_bridge as bridge, webrtc_public_video_phase as video,
    webrtc_video_receive_reservation::Intent,
};

impl Service {
    pub(super) fn replacement_observation(
        &self,
        record: OperationRecord,
        original: &ReplacementObservation,
        get: bool,
    ) -> Result<OperationObservation> {
        let mut response = OperationObservation {
            record,
            session_prepared: Some(false),
            intent: None,
            phase: None,
            bridge: None,
        };
        if !get {
            return Ok(response);
        }
        let record = &response.record;
        if record.record_id != original.scope.record
            || record.operation_id != original.scope.operation
        {
            return Err(Error::forbidden());
        }
        if record.state == OperationState::Accepted {
            return Ok(response);
        }
        let plan = self
            .canonical_runtime
            .get()
            .and_then(|r| r.replacer.get())
            .and_then(|r| r.native_plan(&record.record_id));
        let prepared = record.state == OperationState::Preparing
            && !record.cancel_requested
            && plan.as_ref().is_some_and(|p| p.prepared_for(record));
        response.session_prepared = Some(prepared);
        let Some(saved) = original.video.as_deref() else {
            return Ok(response);
        };
        let intent = crate::canonical_media::owner_video::wire(saved);
        intent.validate()?;
        if record.state == OperationState::Completed {
            completed_video(&mut response, &intent, saved.precut_bridge)?;
        } else if let Some(plan) = plan.filter(|_| {
            prepared
                || matches!(
                    record.state,
                    OperationState::Ready | OperationState::Committing
                )
        }) {
            response.phase = plan.video_phase()?;
            response.bridge = plan.bridge_snapshot();
            if prepared && !plan.prepared_for(record) {
                return Err(Error::forbidden());
            }
        } else {
            return Ok(response);
        }
        response.intent = Some(intent);
        Ok(response)
    }
}

/// A completed reserved cut always has a sealed video observation, even
/// when the target subsequently stopped. Verify the same historical proof
/// as cold restore. Never expose a stopped target as renderable.
fn completed_video(
    response: &mut OperationObservation,
    intent: &Intent,
    precut_bridge: bool,
) -> Result<()> {
    let record = &response.record;
    let result = record.result.as_ref().ok_or_else(Error::storage)?;
    if !crate::canonical_media::owner_video::matches_reserved_streams(
        intent,
        &result["physical_readiness"],
    ) {
        return Err(Error::storage());
    }
    let stopped = result["activation_state"] == "stopped";
    if stopped {
        let target = result["connection_id"]
            .as_str()
            .ok_or_else(Error::storage)?;
        if !result
            .get("readiness")
            .is_some_and(serde_json::Value::is_null)
            || !result["physical_readiness"].is_object()
            || !result["retired_connection_ids"]
                .as_array()
                .is_some_and(|ids| ids.iter().any(|id| id == target))
        {
            return Err(Error::storage());
        }
    }
    let phase: video::Phase = serde_json::from_value(result["webrtc_public_video_phase"].clone())
        .map_err(|_| Error::storage())?;
    let bridge: Option<bridge::Snapshot> = result
        .get("webrtc_public_video_bridge")
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .map_err(|_| Error::storage())?;
    if precut_bridge != bridge.is_some() {
        return Err(Error::storage());
    }
    terminal(record, intent, &phase, bridge.as_ref())?;
    if !stopped {
        response.phase = Some(phase);
        response.bridge = bridge;
    }
    Ok(())
}

/// No private nonce, Core owner or decoder is reconstructed on recovery.
/// Verify only the historical identities and physical floor stored together.
fn terminal(
    record: &OperationRecord,
    intent: &Intent,
    phase: &video::Phase,
    bridge: Option<&bridge::Snapshot>,
) -> Result<()> {
    let video::Phase::Activated {
        profile,
        reservation_id,
        operation_record_id,
        operation_id,
        target_connection_id,
        target_generation,
        binding,
        source_cut_id,
        public_readiness,
        receiver_video_release: Some(release),
    } = phase
    else {
        return Err(Error::storage());
    };
    let result = record.result.as_ref().ok_or_else(Error::storage)?;
    binding.validate(intent)?;
    release.validate()?;
    if profile != video::PROFILE
        || reservation_id != &intent.reservation_id
        || operation_record_id != &record.record_id
        || operation_id != &record.operation_id
        || result["connection_id"] != target_connection_id.as_str()
        || result["generation"] != *target_generation
        || public_readiness.decoder_startup != video::DECODER_STARTUP
        || public_readiness.nonce.is_empty()
        || public_readiness.nonce == intent.nonce
        || release.operation_record_id != record.record_id
        || release.operation_id != record.operation_id
        || release.reservation_id != intent.reservation_id
        || Some(release.source_connection_id.as_str()) != record.connection_id.as_deref()
        || &release.target_connection_id != target_connection_id
        || release.target_generation != *target_generation
        || release.stream_id != intent.public_stream_id
        || release.stream_generation != binding.stream_generation
        || release.connection_generation != binding.connection_generation
        || &release.source_cut_id != source_cut_id
        || !matches!(&release.floor,PresentationFloor::WebrtcRtp{primary_ssrc,physical_writer_incarnation,..}
            if *primary_ssrc==binding.primary_ssrc && physical_writer_incarnation==&binding.physical_writer_incarnation)
    {
        return Err(Error::storage());
    }
    if let Some(snapshot) = bridge {
        snapshot.opt_in.validate()?;
        let feeding = snapshot.feeding.as_ref().ok_or_else(Error::storage)?;
        snapshot
            .decoded_ready
            .as_ref()
            .ok_or_else(Error::storage)?
            .validate(feeding)?;
        if feeding.profile != bridge::PROFILE
            || feeding.phase != "feeding"
            || feeding.reservation_id != intent.reservation_id
            || feeding.operation_record_id != record.record_id
            || feeding.operation_id != record.operation_id
            || &feeding.target_connection_id != target_connection_id
            || feeding.target_generation != *target_generation
            || &feeding.binding != binding
            || feeding.bridge_readiness.nonce == public_readiness.nonce
        {
            return Err(Error::storage());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
