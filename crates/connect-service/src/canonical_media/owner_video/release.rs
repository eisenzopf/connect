//! The new receiver's first eligible public frame is an actual native write
//! beyond the sealed OLD floor. The signed delivery and the durable result
//! both carry that same frame, incarnation, cut and original operation.
use super::{NativeMove, Video};
use connect_protocol::{
    replacement_receiver_video_release::{
        OriginalFrameFloor, PresentationFloor, ReceiverVideoRelease, PROFILE,
    },
    Error, Result,
};
use rvoip_core::staged_streams::receive_drain::{ReceiveDrainControl, ReceiveDrainEnd};
use rvoip_uctp::v2::auth_dispatch::AuthorityLease;
use std::sync::{atomic::Ordering, Arc};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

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
        let lease = AuthorityLease::checking(Arc::new(binding.clone()), deadline, move || {
            epoch.current()
                && !physical_stop.is_cancelled()
                && !stop.is_cancelled()
                && matches!(warm.scopes().as_slice(),[s] if s.is_current() && s.is_published() && s.target().physical_writer_incarnation==writer)
        });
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
    until: Instant,
    drain: ReceiveDrainControl,
    presented: CancellationToken,
}

impl Overlap {
    pub(in crate::canonical_media) async fn wait(self, stop: &CancellationToken) {
        tokio::select! {
            _=stop.cancelled()=>{},
            _=self.drain.finished()=>{},
            _=tokio::time::sleep_until(self.until)=>{},
            _=self.presented.cancelled()=>{let _=self.drain.stop(ReceiveDrainEnd::Takeover);}
        }
    }
}
