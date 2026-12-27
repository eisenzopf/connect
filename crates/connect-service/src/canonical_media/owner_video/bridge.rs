//! Optional pre-cut receiver B. The same owner holds the single-use
//! reservation, challenge and actual writer until transfer into warmup.
//! A signed pre-cut decode never constitutes a post-cut decoder proof.
mod decoding;
mod status;
use super::{NativeMove, Video};
use crate::{
    canonical_media::owner_continuation::Invocation,
    session_runtime::replace_participant_control::HeldPhase,
};
use connect_protocol::{webrtc_public_video_bridge as wire, Error, Result};
use rvoip_core::{
    orchestrator::participant_control::ManagedAudioDeviceReplacementPlan as Plan,
    staged_streams::{
        direct_subscriptions::{
            PreCutPublicVideoBridgeScope as Scope, PreCutPublicVideoBridgeWithdrawal as Withdrawal,
        },
        metadata_release,
        public_video_reservation::PreCutPublicVideoBridgeOwnership as Ownership,
    },
};
use rvoip_webrtc::media::core_video::ReceiverReleaseObservation as Output;
use std::sync::{Arc, OnceLock};
use tokio::{sync::Notify, time::Instant};

#[derive(Default)]
pub(super) struct Bridge {
    pub(super) ownership: OnceLock<Arc<Ownership>>,
    pub(super) scope: OnceLock<Arc<Scope>>,
    output: OnceLock<Arc<Output>>,
    feeding: OnceLock<wire::Feeding>,
    decoded: OnceLock<wire::ReadyMarker>,
    progress: Notify,
}

impl Bridge {
    pub(super) async fn anchor(
        &self,
        root: &Arc<NativeMove>,
        video: &Video,
        plan: &Plan,
        freeze: &Invocation,
    ) -> Result<Withdrawal> {
        let runtime = root.current()?;
        let handle = root.prepared.get().ok_or_else(Error::forbidden)?;
        let reserved = video
            .resources
            .reserved
            .get()
            .ok_or_else(Error::forbidden)?;
        let allocation = root.allocated.get().ok_or_else(Error::forbidden)?;
        let peer = allocation.peer.upgrade().ok_or_else(Error::forbidden)?;
        let cancel = handle.cancellation();
        let ownership = Invocation {
            root: root.clone(),
            phase: HeldPhase::ReserveVideo,
        };
        let token = root
            .when_available(&cancel, || {
                runtime
                    .core
                    .prepare_staged_public_video_bridge_ownership_with_held(plan, &ownership)
            })
            .await?;
        if !token.same_reserved_owner(reserved) || !token.matches_original_preparation(handle) {
            return Err(Error::forbidden());
        }
        self.ownership
            .set(Arc::new(token))
            .map_err(|_| Error::forbidden())?;
        let token = self.ownership.get().ok_or_else(Error::forbidden)?;
        let grant = Invocation {
            root: root.clone(),
            phase: HeldPhase::BridgeVideo(plan.clone()),
        };
        let scope = root
            .when_available(&cancel, || {
                runtime
                    .core
                    .prepare_staged_pre_cut_public_video_bridge_with_held(plan, token, &grant)
            })
            .await?;
        self.scope
            .set(scope.clone())
            .map_err(|_| Error::forbidden())?;
        if !scope.is_current()
            || !scope.matches_original_plan(plan.media())
            || !scope.matches_ownership(token)
            || !root.video_selected()
        {
            return Err(Error::forbidden());
        }
        let until = self.issue(root, video, scope.deadline())?;
        let adapter = runtime.webrtc.get().ok_or_else(Error::forbidden)?.adapter();
        let closed = scope.cancellation();
        let output = tokio::select! {biased;
            _=runtime.stop.cancelled()=>return Err(Error::forbidden()),
            _=closed.cancelled()=>return Err(Error::forbidden()),
            _=tokio::time::sleep_until(until)=>return Err(Error::forbidden()),
            result=adapter.start_pre_cut_public_video(&peer,&scope)=>result.map_err(|_|Error::forbidden())?,
        };
        if output.target() != scope.target()
            || output.primary_ssrc() != video.binding()?.primary_ssrc
        {
            return Err(Error::forbidden());
        }
        self.output.set(output).map_err(|_| Error::forbidden())?;
        let output = self.output.get().ok_or_else(Error::forbidden)?;
        root.video_progress("bridge-feeding");
        // Each complete keyframe can match a waiting decoder's coordinate.
        // recorded() retains an earlier edge and is single-consumer.
        let decoded = self.wait(&closed, until);
        tokio::pin!(decoded);
        loop {
            tokio::select! {biased;
                result = &mut decoded => { result?; break; }
                _ = output.recorded() => root.video_progress("bridge-keyframe"),
            }
        }
        // The encoder can coalesce adjacent requests. Observe its minimum
        // picture interval on OLD before moving the writer to post-F.
        crate::canonical_replacement::wait_for_post_cut_picture_turn(
            Instant::now(),
            until,
            &runtime.stop,
            &closed,
        )
        .await?;
        loop {
            root.current()?;
            if !root.video_selected() || !scope.is_current() {
                return Err(Error::forbidden());
            }
            let (attempt, excluded) = metadata_release::recording_async(
                runtime
                    .core
                    .try_anchor_staged_pre_cut_public_video_bridge_with_held(plan, &scope, freeze),
            )
            .await;
            if let Some(withdrawal) = attempt.map_err(|_| Error::forbidden())? {
                if !Arc::ptr_eq(withdrawal.bridge(), &scope) || !withdrawal.is_current() {
                    return Err(Error::forbidden());
                }
                return Ok(withdrawal);
            }
            root.wait_release(&cancel, excluded).await?;
        }
    }

    /// After withdrawal only the first whole post-cut frame can establish
    /// the provisional floor. A residual pre-cut permit is not that proof.
    pub(super) async fn wait_first_post_cut(&self) -> Result<()> {
        let output = self.output.get().ok_or_else(Error::forbidden)?;
        while output.first_complete().is_none() {
            output.recorded().await;
        }
        Ok(())
    }

    fn issue(&self, root: &NativeMove, video: &Video, deadline: Instant) -> Result<Instant> {
        let c = video.context(root, false)?;
        let now = chrono::Utc::now();
        let start = &root.started.get().ok_or_else(Error::forbidden)?.start;
        let remaining = deadline
            .min(root.deadline)
            .saturating_duration_since(Instant::now());
        let limit = (now
            + chrono::Duration::from_std(remaining).map_err(|_| Error::forbidden())?)
        .timestamp()
        .min(
            start
                .principal
                .expires_at
                .ok_or_else(Error::forbidden)?
                .timestamp(),
        )
        .min(root.credential.actor.expires_at);
        let expires_at = limit.min(now.timestamp() + wire::MAX_CHALLENGE_SECONDS);
        let wait =
            (chrono::DateTime::from_timestamp(expires_at, 0).ok_or_else(Error::forbidden)? - now)
                .to_std()
                .map_err(|_| Error::forbidden())?;
        let feeding = wire::Feeding {
            profile: wire::PROFILE.into(),
            phase: "feeding".into(),
            reservation_id: c.intent.reservation_id.clone(),
            operation_record_id: c.operation_record_id.into(),
            operation_id: c.operation_id.into(),
            target_connection_id: c.target_connection_id.into(),
            target_generation: c.target_generation,
            binding: video.binding()?,
            bridge_readiness: wire::Challenge {
                nonce: format!("pvi_{}", uuid::Uuid::new_v4()),
                expires_at,
                decoder_startup: wire::DECODER_STARTUP.into(),
            },
        };
        feeding.validate(&c, limit)?;
        self.feeding.set(feeding).map_err(|_| Error::forbidden())?;
        Ok((Instant::now() + wait).min(deadline))
    }
}

impl Video {
    pub(in crate::canonical_media) fn stop_bridge(&self) {
        if let Some(scope) = self
            .bridge
            .as_ref()
            .and_then(|b| b.scope.get())
            .filter(|s| s.is_current())
        {
            scope.close();
        }
    }
}

fn opt_in() -> wire::OptIn {
    wire::OptIn {
        profile: wire::PROFILE.into(),
        carrier: "webrtc-rtp".into(),
        presentation: "exclusive-public".into(),
        feed: "public-programme-private-decode".into(),
    }
}

pub(super) fn require_echo(offer: &serde_json::Value, opted: bool) -> Result<()> {
    match (offer.get("webrtc_public_video_bridge_opt_in"), opted) {
        (None, false) => Ok(()),
        (Some(value), true) => {
            let parsed: wire::OptIn =
                serde_json::from_value(value.clone()).map_err(|_| Error::forbidden())?;
            parsed.validate()
        }
        _ => Err(Error::forbidden()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn consent_is_frozen_before_the_first_offer() {
        let mut offer = json!({});
        assert!(require_echo(&offer, true).is_err());
        require_echo(&offer, false).unwrap();
        offer["webrtc_public_video_bridge_opt_in"] = json!(opt_in());
        require_echo(&offer, true).unwrap();
        assert!(require_echo(&offer, false).is_err());
        offer["webrtc_public_video_bridge_opt_in"]["extra"] = json!(true);
        assert!(require_echo(&offer, true).is_err());
    }
}
