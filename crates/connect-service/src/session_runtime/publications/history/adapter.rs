//! Historical topology never re-authorizes a decoder or native packet.
//! Validate the recorded adapter and its original release coordinates.
//! No private nonce, current deadline or credential is reconstructed here.
use super::*;
use connect_protocol::{
    replacement_receiver_video_release::PresentationFloor, webrtc_public_video_bridge as bridge,
    webrtc_public_video_phase as video,
};

pub(super) fn matches(scope: &durable::ReplacementAuthority, receipt: &Receipt) -> bool {
    use durable::ReplacementTransport::{Native, Telephone, Webrtc};
    let plain = scope.video.is_none()
        && receipt.webrtc_public_video_phase.is_none()
        && receipt.webrtc_public_video_bridge.is_none();
    if let NativeActivationAudience::PrivateConsultation { original_operation } =
        &receipt.native_activation.audience
    {
        return plain
            && scope.transport == Some(Native)
            && scope.private_consultation.as_ref() == Some(original_operation)
            && scope.candidate_connection_id.is_none()
            && receipt.private_successor.as_ref().is_some_and(|capture| {
                let target = &capture["target"];
                let old = &capture["predecessor"];
                let first = old["connection_id"] == capture["original_primary_connection_id"];
                capture["consultation_record_id"] == *original_operation
                    && capture["predecessor_record_id"]
                        .as_str()
                        .is_some_and(|id| !id.is_empty())
                    && capture["original_selection_sha256"]
                        .as_str()
                        .is_some_and(|v| v.len() == 64)
                    && if first {
                        capture["predecessor_capture_sha256"].is_null()
                    } else {
                        capture["predecessor_capture_sha256"]
                            .as_str()
                            .is_some_and(|v| v.len() == 64)
                    }
                    && old["connection_id"] == receipt.replaces
                    && old["generation"].as_u64().and_then(|g| g.checked_add(1))
                        == Some(receipt.generation)
                    && old["participant_id"] == receipt.participant_id
                    && old["membership_epoch"] == receipt.membership_epoch
                    && old["runtime_connection_id"] != target["runtime_connection_id"]
                    && target["connection_id"] == receipt.connection_id
                    && target["generation"] == receipt.generation
                    && target["participant_id"] == receipt.participant_id
                    && target["membership_epoch"] == receipt.membership_epoch
                    && target["endpoint_id"] == receipt.endpoint_id
                    && target["device_id"] == receipt.device_id
                    && capture["private_expires_at"]
                        .as_i64()
                        .is_some_and(|expiry| {
                            expiry > 0
                                && [old, target].iter().all(|v| {
                                    v["physical_expires_at"]
                                        .as_i64()
                                        .is_some_and(|limit| limit >= expiry)
                                })
                        })
            });
    }
    if scope.private_consultation.is_some() || receipt.private_successor.is_some() {
        return false;
    }
    match (&receipt.native_activation.audience, scope.transport) {
        // Earlier records supported only the complete native cursor shape.
        (NativeActivationAudience::Public { .. }, None | Some(Native)) => plain,
        (NativeActivationAudience::Unsupported { .. }, Some(Telephone)) => {
            plain && scope.candidate_connection_id.is_none()
        }
        (NativeActivationAudience::Unsupported { .. }, Some(Webrtc)) => {
            plain || activated(scope, receipt)
        }
        _ => false,
    }
}

fn activated(scope: &durable::ReplacementAuthority, receipt: &Receipt) -> bool {
    let Some(setup) = scope.video.as_deref() else {
        return false;
    };
    let proof = &receipt.native_activation;
    let Some(video::Phase::Activated {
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
    }) = receipt.webrtc_public_video_phase.as_deref()
    else {
        return false;
    };
    let intent = crate::canonical_media::owner_video::wire(setup);
    if profile != video::PROFILE
        || reservation_id != &setup.reservation_id
        || operation_record_id != &proof.operation_record_id
        || operation_id != &proof.operation_id
        || target_connection_id != &proof.target_connection_id
        || *target_generation != proof.target_generation
        || public_readiness.decoder_startup != video::DECODER_STARTUP
        || public_readiness.nonce.is_empty()
        || public_readiness.nonce == setup.nonce
        || intent.validate().is_err()
        || !crate::canonical_media::owner_video::matches_reserved_streams(
            &intent,
            &receipt.physical_readiness,
        )
        || binding.validate(&intent).is_err()
        || release.validate().is_err()
        || release.operation_record_id != proof.operation_record_id
        || release.operation_id != proof.operation_id
        || release.reservation_id != setup.reservation_id
        || release.source_connection_id != proof.source_connection_id
        || release.target_connection_id != proof.target_connection_id
        || release.target_generation != proof.target_generation
        || release.source_cut_id != *source_cut_id
        || release.stream_id != binding.stream_id
        || release.stream_generation != binding.stream_generation
        || release.connection_generation != binding.connection_generation
        || !matches!(&release.floor, PresentationFloor::WebrtcRtp {
            primary_ssrc, physical_writer_incarnation, ..
        } if *primary_ssrc == binding.primary_ssrc
            && *physical_writer_incarnation == binding.physical_writer_incarnation)
    {
        return false;
    }
    match (
        setup.precut_bridge,
        receipt.webrtc_public_video_bridge.as_deref(),
    ) {
        (false, None) => true,
        (
            true,
            Some(bridge::Snapshot {
                opt_in,
                feeding: Some(feed),
                decoded_ready: Some(decoded),
            }),
        ) => {
            opt_in.validate().is_ok()
                && feed.profile == bridge::PROFILE
                && feed.phase == "feeding"
                && feed.reservation_id == setup.reservation_id
                && feed.operation_record_id == proof.operation_record_id
                && feed.operation_id == proof.operation_id
                && feed.target_connection_id == proof.target_connection_id
                && feed.target_generation == proof.target_generation
                && feed.binding == *binding
                && decoded.validate(feed).is_ok()
        }
        _ => false,
    }
}
