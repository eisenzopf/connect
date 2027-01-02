//! Activate B under the signed pre-cut bridge grant while OLD keeps playing.
use super::super::start::StartedReplacement;
use super::{observation::RuntimeObservation, pipeline::stream_error, *};
use connect_protocol::webrtc_public_video_bridge as wire_bridge;
use connect_store::{
    NativeReplacementPublicVideoBridgeExpected as Expected,
    NativeReplacementPublicVideoBridgeGuard as StoreGuard,
    NativeReplacementPublicVideoBridgeMetadata as Metadata,
    NativeReplacementPublicVideoBridgeObservation as StoreObservation,
    NativeReplacementPublicVideoBridgeStage as Stage,
};
use rvoip_core::{
    peer_admission::PeerAdmission,
    staged_streams::direct_subscriptions::PreCutPublicVideoBridgeScope,
};
use rvoip_webrtc::media::core_video::ReceiverReleaseFrame;
use std::{sync::Weak, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

// libwebrtc's default minimum interval between accepted keyframe requests.
// Wait while OLD still feeds. Waiting after Freeze leaves neither writer
// with usable video if the encoder coalesces the post-cut request.
const WEBRTC_KEYFRAME_REQUEST_INTERVAL: Duration = Duration::from_millis(300);

pub(crate) async fn wait_for_post_cut_picture_turn(
    previous_picture_at: Instant,
    until: Instant,
    stop: &CancellationToken,
    cancel: &CancellationToken,
) -> Result<()> {
    let ready_at = previous_picture_at + WEBRTC_KEYFRAME_REQUEST_INTERVAL;
    if ready_at >= until {
        return Err(Error::new(
            "expired",
            "Original bridge picture turn exceeds cutoff",
        ));
    }
    tokio::select! {biased;
        _ = stop.cancelled() => Err(Error::forbidden()),
        _ = cancel.cancelled() => Err(Error::forbidden()),
        _ = tokio::time::sleep_until(until) => Err(Error::new("expired", "Original bridge picture turn elapsed")),
        _ = tokio::time::sleep_until(ready_at) => Ok(()),
    }
}

struct BridgeObservation {
    root: crate::back_reference::BackRef<PreparedReplacement>,
    started: crate::back_reference::BackRef<StartedReplacement>,
    scope: Arc<PreCutPublicVideoBridgeScope>,
}

struct HeldBridgeObservation {
    runtime: RuntimeObservation,
    scope: Arc<PreCutPublicVideoBridgeScope>,
    decoded: Option<(wire_bridge::ReadyMarker, Arc<ReceiverReleaseFrame>)>,
}

impl HeldBridgeObservation {
    fn require_current(&self) -> Result<()> {
        let root = &self.runtime.root;
        let p = &root.public_video;
        if !self.scope.is_current()
            || !p.bridge_matches(self.scope.as_ref())
            || p.cut.get().is_some()
            || p.warm.get().is_some()
            || p.ready.get().is_some()
            || root.handle.is_committed()
            || root.handle.cancellation().is_cancelled()
            || Instant::now() >= self.scope.deadline()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

impl StoreObservation for BridgeObservation {
    fn hold_current(&self, expected: &Expected<'_>) -> Result<Option<Box<dyn StoreGuard + '_>>> {
        let root = self.root.upgrade().ok_or_else(Error::forbidden)?;
        let started = self.started.upgrade().ok_or_else(Error::forbidden)?;
        if !root
            .public_video
            .reservation()?
            .same_original(expected.reservation())
            || root.origin.request().operation_id != expected.operation_id()
        {
            return Err(Error::forbidden());
        }
        let decoded = match expected.stage() {
            Stage::Feeding => None,
            Stage::DecodedReady => {
                let feeding = expected.feeding().ok_or_else(Error::forbidden)?;
                let ready = expected.signed_ready().ok_or_else(Error::forbidden)?;
                ready.validate(feeding)?;
                let output = root.public_video.bridge.output.get().ok_or_else(|| {
                    Error::new("authority-busy", "Original B writer startup is pending")
                })?;
                if output.target() != self.scope.target()
                    || output.primary_ssrc() != ready.bridge_readiness.binding.primary_ssrc
                {
                    return Err(Error::forbidden());
                }
                let original = output
                    .pre_cut_keyframe(ready.bridge_readiness.decoded_rtp_timestamp)
                    .ok_or_else(|| {
                        tracing::debug!(target: "connect_service::canonical_replacement",
                            boundary = "public-video-bridge",
                            stage = "candidate-decoder-keyframe-join-refused",
                            operation = expected.operation_id(),
                            candidate_ssrc = output.primary_ssrc(),
                            decoded_rtp_timestamp = ready.bridge_readiness.decoded_rtp_timestamp,
                            "Signed candidate decode did not match a retained whole writer keyframe");
                        Error::forbidden()
                    })?;
                Some((ready.clone(), original))
            }
        };
        let held = HeldBridgeObservation {
            runtime: RuntimeObservation { root, started },
            scope: self.scope.clone(),
            decoded,
        };
        held.require_current()?;
        Ok(Some(Box::new(held)))
    }
}

impl StoreGuard for HeldBridgeObservation {
    fn metadata(&self) -> Result<Metadata> {
        self.require_current()?;
        let (binding, private_readiness_nonce) = self.runtime.current_negotiated_binding()?;
        match &self.decoded {
            Some((ready, written)) => Ok(Metadata::DecodedReady {
                binding,
                private_readiness_nonce,
                ready: ready.clone(),
                written_rtp_timestamp: written.rtp_timestamp(),
            }),
            None => Ok(Metadata::Feeding {
                binding,
                private_readiness_nonce,
            }),
        }
    }

    fn publish(&self, commit: Box<dyn FnOnce() -> Result<()> + '_>) -> Result<()> {
        let activation = self
            .runtime
            .started
            .policy
            .activation
            .get()
            .ok_or_else(Error::forbidden)?;
        activation
            .try_publish_installed(
                self.runtime.root.handle.prepared_binding().generation(),
                || {
                    self.require_current()?;
                    commit()
                },
            )
            .map_err(stream_error)?
    }
}

impl Runtime {
    pub(in crate::canonical_replacement) async fn activate_pre_cut_webrtc_bridge(
        &self,
        root: &Arc<PreparedReplacement>,
        started: &Arc<StartedReplacement>,
        peer: &Arc<PeerAdmission>,
    ) -> Result<()> {
        if wire_bridge::OptIn::from_request(root.origin.request())?.is_none() {
            return Ok(());
        }
        let p = &root.public_video;
        let scope = self
            .prepare_pre_cut_public_video_bridge(root, started)
            .await?;
        let until = scope.deadline();
        let cancel = scope.cancellation();
        let observation = Arc::new(BridgeObservation {
            root: Arc::downgrade(root).into(),
            started: Arc::downgrade(started).into(),
            scope: scope.clone(),
        });
        p.own_bridge_journal_observation(root, observation)?;
        // Existing metadata retry owns no native grant or coordinator. The
        // same original feeding row must commit before the writer is opened.
        super::super::capture_recording::retry_captured_metadata(
            &self.stop,
            until,
            crate::canonical_consultation::MovementWait::new(&self.media.store),
            || self.record_pre_cut_public_video_bridge_feeding(root),
        )
        .await?;
        tracing::debug!(target: "connect_service::canonical_replacement",
            boundary = "public-video-bridge", stage = "feeding-recorded",
            operation = %root.handle.intent().operation_id, source = %root.handle.intent().source,
            target = %root.handle.intent().replacement, "Original candidate video bridge boundary");
        let adapter = self.webrtc.get().ok_or_else(Error::forbidden)?.adapter();
        let output = tokio::select! {biased;
            _ = self.stop.cancelled() => return Err(Error::forbidden()),
            _ = cancel.cancelled() => return Err(Error::forbidden()),
            _ = tokio::time::sleep_until(until) => return Err(Error::new("expired", "Original bridge startup cutoff elapsed")),
            output = adapter.start_pre_cut_public_video(peer, &scope) => output.map_err(stream_error)?,
        };
        p.bridge
            .output
            .set(output)
            .map_err(|_| Error::forbidden())?;
        tracing::debug!(target: "connect_service::canonical_replacement",
            boundary = "public-video-bridge", stage = "candidate-writer-started",
            operation = %root.handle.intent().operation_id, source = %root.handle.intent().source,
            target = %root.handle.intent().replacement, "Original candidate video bridge boundary");
        // The browser waits for a keyframe it decoded to appear in this writer's
        // receipts. Tell it when one is recorded, so it need not keep asking.
        let output = p.bridge.output.get().ok_or_else(Error::forbidden)?;
        let decoded = p.wait_for_bridge_decoded(&self.stop, &cancel, until);
        tokio::pin!(decoded);
        loop {
            tokio::select! {biased;
                result = &mut decoded => break result?,
                _ = output.recorded() => self.announce_replacement_progress(root).await,
            }
        }
        tracing::debug!(target: "connect_service::canonical_replacement",
            boundary = "public-video-bridge", stage = "candidate-decoded-before-withdrawal",
            operation = %root.handle.intent().operation_id, source = %root.handle.intent().source,
            target = %root.handle.intent().replacement, "Original candidate video bridge boundary");
        // Signed B decode follows the actual pre-cut picture and provides a
        // conservative lower bound on when the preceding request was handled.
        // Neither a Store reader nor a media permit spans this wait.
        wait_for_post_cut_picture_turn(Instant::now(), until, &self.stop, &cancel).await?;
        if !scope.is_current() {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

impl Runtime {
    /// Best effort: the browser also asks again on its own slower timer.
    async fn announce_replacement_progress(&self, root: &Arc<PreparedReplacement>) {
        let store = self.media.store.clone();
        let record = root.origin.record_id().to_owned();
        let announced = store_call(move || store.announce_operation_progress(&record)).await;
        if let Err(error) = announced {
            tracing::debug!(target: "connect_service::canonical_replacement",
                boundary = "public-video-bridge", code = %error.code, "Progress was not announced");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn picture_turn_does_not_withdraw_before_the_encoder_interval() {
        let stop = CancellationToken::new();
        let cancel = CancellationToken::new();
        let decoded_at = Instant::now() - Duration::from_millis(280);
        wait_for_post_cut_picture_turn(
            decoded_at,
            Instant::now() + Duration::from_secs(1),
            &stop,
            &cancel,
        )
        .await
        .unwrap();
        assert!(Instant::now() >= decoded_at + WEBRTC_KEYFRAME_REQUEST_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn picture_turn_counts_decoding_and_restarts_only_for_a_recovery_request() {
        let stop = CancellationToken::new();
        let cancel = CancellationToken::new();
        let initial = Instant::now();
        let until = initial + Duration::from_secs(1);
        tokio::time::advance(Duration::from_millis(310)).await;
        let recovery = Instant::now();
        tokio::time::advance(Duration::from_millis(200)).await;
        wait_for_post_cut_picture_turn(recovery, until, &stop, &cancel)
            .await
            .unwrap();
        assert_eq!(Instant::now(), recovery + WEBRTC_KEYFRAME_REQUEST_INTERVAL);
        let ready = Instant::now();
        wait_for_post_cut_picture_turn(initial, until, &stop, &cancel)
            .await
            .unwrap();
        assert_eq!(Instant::now(), ready);
        assert!(wait_for_post_cut_picture_turn(
            ready,
            ready + WEBRTC_KEYFRAME_REQUEST_INTERVAL,
            &stop,
            &cancel
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn picture_turn_rejects_expiry_and_a_cancelled_bridge() {
        let stop = CancellationToken::new();
        let cancel = CancellationToken::new();
        let decoded_at = Instant::now();
        let expired = wait_for_post_cut_picture_turn(
            decoded_at,
            decoded_at + Duration::from_millis(299),
            &stop,
            &cancel,
        )
        .await
        .unwrap_err();
        assert_eq!(expired.code, "expired");
        cancel.cancel();
        assert!(wait_for_post_cut_picture_turn(
            decoded_at,
            decoded_at + Duration::from_secs(1),
            &stop,
            &cancel
        )
        .await
        .is_err());
    }
}
