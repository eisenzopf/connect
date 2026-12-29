//! The new receiver's first eligible public frame is an actual native write
//! beyond the sealed OLD floor. The signed delivery and the durable result
//! both carry that same frame, incarnation, cut and original operation.
use super::{NativeMove, Video};
use crate::canonical_receiver_video_release::PublicationAuthority;
use connect_protocol::{
    replacement_receiver_video_release::{
        OriginalFrameFloor, PresentationFloor, ReceiverVideoRelease, PROFILE,
    },
    Error, Result,
};
use rvoip_core::staged_streams::receive_drain::{ReceiveDrainControl, ReceiveDrainEnd};
use std::sync::{atomic::Ordering, Arc};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

impl NativeMove {
    /// Negotiated only on this target's signed B-ready. The Session tracks
    /// the same frozen presentation ID as the authenticated UCTP dispatcher.
    pub(crate) fn video_overlap(
        &self,
    ) -> Option<(
        connect_session_runtime::TrackId,
        connect_session_runtime::DrainPolicy,
    )> {
        let ready = self.video.as_ref()?.public.ready.get()?;
        let interval = ready.drain.as_ref()?.limit().duration;
        Some((
            connect_session_runtime::TrackId::new(
                &ready.marker.public_video_readiness.binding.stream_id,
            )
            .ok()?,
            connect_session_runtime::DrainPolicy {
                duration: interval.as_millis() as u64,
            },
        ))
    }
}

impl Video {
    pub(super) fn require_submission(&self, final_frame: bool, published: bool) -> Result<()> {
        let cut = self.public.cut.get().ok_or_else(Error::forbidden)?;
        let scopes = cut.warm.scopes();
        let [scope] = scopes.as_slice() else {
            return Err(Error::forbidden());
        };
        let native = self
            .resources
            .negotiated
            .get()
            .ok_or_else(Error::forbidden)?;
        let reserved = self.resources.reserved.get().ok_or_else(Error::forbidden)?;
        if !cut.warm.matches_original_plan(&cut.plan)
            || !Arc::ptr_eq(scope.frontier_owner(), &cut.frontier)
            || scope.target() != reserved.target()
            || scope.original_intent() != reserved.original_intent()
            || !scope.is_current()
            || scope.is_published() != published
            || (!published && !cut.warm.is_current())
        {
            return Err(Error::forbidden());
        }
        let frame = scope.successful_keyframe_submission().ok_or_else(|| {
            Error::new(
                "authority-busy",
                "Original B has no complete native keyframe yet",
            )
        })?;
        if !frame.matches_scope(scope)
            || frame.native_ssrc() != native.native.primary_ssrc
            || frame.payload_type() != native.native.payload_type
        {
            return Err(Error::forbidden());
        }
        if final_frame {
            let ceiling = cut.frontier.final_ordinal().ok_or_else(Error::forbidden)?;
            let frame = scope
                .successful_final_keyframe_submission()
                .ok_or_else(Error::forbidden)?;
            let point = frame
                .original_frame()
                .frame_realm()
                .ok_or_else(Error::forbidden)?;
            if !frame.matches_scope(scope)
                || point.incarnation() != cut.frontier.realm_incarnation()
                || point.ordinal() <= ceiling
                || frame.native_ssrc() != native.native.primary_ssrc
                || frame.payload_type() != native.native.payload_type
            {
                return Err(Error::forbidden());
            }
        }
        Ok(())
    }

    pub(super) fn release(&self, root: &NativeMove) -> Result<ReceiverVideoRelease> {
        self.require_submission(true, true)?;
        if !self.public.confirmed.load(Ordering::Acquire)
            || !root.prepared.get().is_some_and(|h| h.is_committed())
        {
            return Err(Error::forbidden());
        }
        let cut = self.public.cut.get().ok_or_else(Error::forbidden)?;
        let scopes = cut.warm.scopes();
        let [scope] = scopes.as_slice() else {
            return Err(Error::forbidden());
        };
        let frame = scope
            .successful_final_keyframe_submission()
            .ok_or_else(Error::forbidden)?;
        let point = frame
            .original_frame()
            .frame_realm()
            .ok_or_else(Error::forbidden)?;
        self.coordinate(
            root,
            point,
            cut.frontier.final_ordinal().ok_or_else(Error::forbidden)?,
            frame.timestamp_rtp(),
            true,
        )
    }

    pub(super) fn coordinate(
        &self,
        root: &NativeMove,
        point: rvoip_core::staged_streams::SourceFrameRealmPoint,
        ceiling: u64,
        timestamp: u32,
        published: bool,
    ) -> Result<ReceiverVideoRelease> {
        let cut = self.public.cut.get().ok_or_else(Error::forbidden)?;
        if point.incarnation() != cut.frontier.realm_incarnation() || point.ordinal() <= ceiling {
            return Err(Error::forbidden());
        }
        let c = self.context(root, published)?;
        let target = self
            .resources
            .reserved
            .get()
            .ok_or_else(Error::forbidden)?
            .target();
        let release = ReceiverVideoRelease {
            profile: if published {
                PROFILE
            } else {
                connect_protocol::replacement_receiver_video_release::POST_CUT_PROFILE
            }
            .into(),
            operation_record_id: c.operation_record_id.into(),
            operation_id: c.operation_id.into(),
            reservation_id: c.intent.reservation_id.clone(),
            source_connection_id: root.source.origin.connection_id().into(),
            target_connection_id: c.target_connection_id.into(),
            stream_id: target.logical_id.as_str().into(),
            stream_generation: target.stream_generation,
            connection_generation: target.connection_generation,
            target_generation: c.target_generation,
            source_cut_id: cut.id.clone(),
            original_frame: OriginalFrameFloor {
                realm: format!("{:032x}", point.incarnation()),
                last_old_ordinal: ceiling.to_string(),
                ordinal: point.ordinal().to_string(),
            },
            floor: PresentationFloor::WebrtcRtp {
                physical_writer_incarnation: format!("{:032x}", target.physical_writer_incarnation),
                primary_ssrc: self.binding()?.primary_ssrc,
                first_public_rtp_timestamp: timestamp,
            },
        };
        if published {
            release.validate()?;
        } else {
            release.validate_post_cut()?;
        }
        Ok(release)
    }

    pub(in crate::canonical_media) fn publish_release(
        &self,
        root: &NativeMove,
        effect: &str,
    ) -> Result<()> {
        let release = self.release(root)?;
        let ready = self.public.ready.get().ok_or_else(Error::forbidden)?;
        let warm = self
            .public
            .cut
            .get()
            .ok_or_else(Error::forbidden)?
            .warm
            .clone();
        let physical = root
            .allocated
            .get()
            .and_then(|a| a.physical.upgrade())
            .ok_or_else(Error::forbidden)?;
        let stop = root
            .runtime
            .upgrade()
            .ok_or_else(Error::forbidden)?
            .stop
            .clone();
        let routes = &root
            .started
            .get()
            .ok_or_else(Error::forbidden)?
            .start
            .routes;
        let scopes = warm.scopes();
        let [scope] = scopes.as_slice() else {
            return Err(Error::forbidden());
        };
        let (binding, epoch, expires) = routes
            .released_video(scope.target(), scope.source())
            .map_err(|_| Error::forbidden())?;
        let writer = scope.target().physical_writer_incarnation;
        let now = Instant::now();
        let remaining = (expires - chrono::Utc::now())
            .to_std()
            .map_err(|_| Error::forbidden())?;
        let deadline = (now
            + remaining.min(crate::canonical_receiver_video_release::DELIVERY_LIFETIME))
        .min(ready.dispatch.deadline());
        let physical_stop = physical.lifetime.clone();
        let lease = PublicationAuthority::checking(
            Arc::new(binding.clone()),
            deadline,
            move || {
                epoch.current()
                    && !physical_stop.is_cancelled()
                    && !stop.is_cancelled()
                    && matches!(warm.scopes().as_slice(),[s] if s.is_current() && s.is_published() && s.target().physical_writer_incarnation==writer)
            },
        );
        ready
            .dispatch
            .record_publication_effect(effect)
            .map_err(|_| Error::forbidden())?;
        ready
            .reservation
            .publish(
                ready.dispatch.clone(),
                binding,
                serde_json::to_value(release).map_err(|_| Error::storage())?,
                lease,
                now,
            )
            .map_err(|_| Error::forbidden())
    }

    pub(in crate::canonical_media) fn overlap(&self) -> Option<Overlap> {
        let ready = self.public.ready.get()?;
        let drain = ready.drain.clone()?;
        Some(Overlap {
            until: drain.deadline()?,
            drain,
            presented: ready.dispatch.receipt()?.presented_signal(),
        })
    }
}

pub(in crate::canonical_media) struct Overlap {
    pub(in crate::canonical_media) until: Instant,
    drain: ReceiveDrainControl,
    presented: CancellationToken,
}

impl Overlap {
    pub(in crate::canonical_media) fn control(&self) -> ReceiveDrainControl {
        self.drain.clone()
    }

    pub(in crate::canonical_media) fn ended(
        &self,
    ) -> Option<connect_session_runtime::RetireReason> {
        use connect_session_runtime::RetireReason;
        Some(match self.drain.end()? {
            ReceiveDrainEnd::Takeover => RetireReason::Takeover,
            ReceiveDrainEnd::Expired => RetireReason::Deadline,
            ReceiveDrainEnd::Revoked => RetireReason::Revoked,
            ReceiveDrainEnd::Shutdown | ReceiveDrainEnd::Ended => RetireReason::Ended,
        })
    }

    pub(in crate::canonical_media) async fn wait(
        &self,
        stop: &CancellationToken,
        root: &NativeMove,
    ) {
        let reason = end_signal(
            self.until,
            self.drain.finished(),
            stop,
            &self.presented,
            root.controller.invalidated(),
            // The move already published its own Session revision. Only the
            // loss of one of its two people withdraws this drain.
            root.membership.parties_retired(),
        )
        .await;
        if let Some(reason) = reason {
            // A concurrent Core permit loss or expiry keeps its first reason.
            let _ = self.drain.stop(reason);
        }
    }
}

// The Core lifecycle is joined after the native control workers. Forward
// runtime shutdown here so their cleanup cannot wait out the overlap timer.
// Only an authenticated presentation can select Takeover.
async fn end_signal(
    until: Instant,
    finished: impl std::future::Future<Output = ()>,
    stop: &CancellationToken,
    presented: &CancellationToken,
    withdrawn: impl std::future::Future<Output = ()>,
    membership: impl std::future::Future<Output = ()>,
) -> Option<ReceiveDrainEnd> {
    // Core's first recorded reason is immutable. Otherwise observe latched
    // withdrawal before presentation. Neither signal carries a timestamp,
    // so a late wake cannot qualify as a takeover before the fixed cutoff.
    let reason = tokio::select! {
        biased;
        _ = finished => return None,
        _ = stop.cancelled() => ReceiveDrainEnd::Shutdown,
        _ = withdrawn => ReceiveDrainEnd::Revoked,
        _ = membership => ReceiveDrainEnd::Revoked,
        _ = presented.cancelled() => ReceiveDrainEnd::Takeover,
        _ = tokio::time::sleep_until(until) => ReceiveDrainEnd::Expired,
    };
    // The host timer can run before Core's timer. Record expiry through the
    // same one-shot stop so the Session always sees the winning reason.
    Some(if Instant::now() >= until {
        ReceiveDrainEnd::Expired
    } else {
        reason
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn host_expiry_cannot_lose_the_drain_reason_or_accept_a_late_presentation() {
        let until = Instant::now() + Duration::from_millis(500);
        let done = CancellationToken::new();
        let idle = CancellationToken::new();
        let presented = CancellationToken::new();
        let observe = || {
            end_signal(
                until,
                done.cancelled(),
                &idle,
                &presented,
                idle.cancelled(),
                idle.cancelled(),
            )
        };
        // The host timer fires while Core has yet to report a winner.
        assert_eq!(observe().await, Some(ReceiveDrainEnd::Expired));
        assert!(Instant::now() >= until);
        presented.cancel();
        assert_eq!(observe().await, Some(ReceiveDrainEnd::Expired));
        // A completed Core observation always wins, including over expiry.
        done.cancel();
        assert_eq!(observe().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn original_overlap_wait_uses_latched_events_and_never_renews_the_core_deadline() {
        let until = Instant::now() + Duration::from_millis(500);
        let signals: [CancellationToken; 5] = std::array::from_fn(|_| CancellationToken::new());
        let [done, stop, revoked, membership, presented] = &signals;
        let observe = || {
            end_signal(
                until,
                done.cancelled(),
                stop,
                presented,
                revoked.cancelled(),
                membership.cancelled(),
            )
        };
        for (signal, expected) in [
            (presented, Some(ReceiveDrainEnd::Takeover)),
            (membership, Some(ReceiveDrainEnd::Revoked)),
            (stop, Some(ReceiveDrainEnd::Shutdown)),
            (done, None),
        ] {
            signal.cancel();
            assert_eq!(observe().await, expected);
            assert!(Instant::now() < until);
        }
        let fresh = CancellationToken::new();
        let untouched = || {
            end_signal(
                until,
                fresh.cancelled(),
                &fresh,
                presented,
                revoked.cancelled(),
                fresh.cancelled(),
            )
        };
        revoked.cancel();
        assert_eq!(untouched().await, Some(ReceiveDrainEnd::Revoked));
        tokio::time::advance(Duration::from_millis(500)).await;
        assert_eq!(
            untouched().await,
            Some(ReceiveDrainEnd::Expired),
            "a late observer cannot replace Core expiry"
        );
    }
}
