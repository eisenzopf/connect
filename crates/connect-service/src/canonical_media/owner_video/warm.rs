//! B packet admission is bound to one authorized source and the exact
//! warm scope Core created. A preview grant alone cannot feed another B.
use super::super::owner_program::Routes;
use crate::canonical_media::{owner_continuation::Invocation, owner_start::Start, *};
use crate::session_runtime::replace_participant_control::HeldPhase;
use rvoip_core::staged_streams::{direct_subscriptions::PostCutPublicVideoScope, PacketEpoch};

// B is already a separate physical receiver while A is showing a preview.
// Bind its queued generation once, before adoption. Neither the preview nor
// any subsequent replacement may stand in for the original public receiver.
pub(super) struct QueuedReceiver {
    scope: std::sync::Weak<PostCutPublicVideoScope>,
    routes: crate::back_reference::BackRef<Routes>,
    original: connect_session_runtime::OriginalId,
    before: Arc<dyn PacketEpoch>,
    deadline: tokio::time::Instant,
    expires: chrono::DateTime<chrono::Utc>,
}

impl QueuedReceiver {
    fn expired(&self) -> bool {
        tokio::time::Instant::now() >= self.deadline || chrono::Utc::now() >= self.expires
    }
}

impl PacketEpoch for QueuedReceiver {
    fn current(&self) -> bool {
        let Some(scope) = self.scope.upgrade() else {
            return false;
        };
        if self.expired() || !scope.is_current() {
            return false;
        }
        if scope.is_published() {
            return self
                .routes
                .upgrade()
                .is_some_and(|routes| routes.receiver_generation(&self.original, &scope, false));
        }
        self.before.current() && !scope.is_published()
    }

    // This may only defer the same queued packet, never authorize a write.
    fn queued_public_video_pending(&self, scope: &PostCutPublicVideoScope) -> bool {
        if self.expired()
            || !std::ptr::eq(self.scope.as_ptr(), scope)
            || !(scope.adoption_pending() || (scope.is_published() && scope.is_current()))
        {
            return false;
        }
        self.routes
            .upgrade()
            .is_some_and(|routes| routes.receiver_generation(&self.original, scope, true))
            || self.current() // Publication won between observations. Retry with all guards.
    }
}

impl Start {
    pub(in crate::canonical_media) fn bind_warm(
        &self,
        scope: &MediaScope<'_>,
        warm: &PostCutPublicVideoScope,
        held: Option<&(dyn Any + Send + Sync)>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let deny = || StreamControlError::Authority;
        let root = self.root.upgrade().ok_or_else(deny)?;
        let handle = root.prepared.get().ok_or_else(deny)?;
        let video = root.video.as_ref().ok_or_else(deny)?;
        let reserved = video.resources.reserved.get().ok_or_else(deny)?;
        let MediaPurpose::Receive { source } = scope.purpose else {
            return Err(deny());
        };
        if !warm.is_current()
            || warm.is_published()
            || !root.video_selected()
            || warm.original_intent() != handle.intent()
            || warm.target() != reserved.target()
            || warm.frontier().operation_id() != self.record
            || scope.connection != &root.candidate
            || scope.conversation != warm.conversation()
            || scope.session != warm.session()
            || !crate::canonical_replacement::continuation::same_public_video_source(
                source,
                warm.source(),
            )
        {
            return Err(deny());
        }
        if let Some(held) = held {
            let invocation = held.downcast_ref::<Invocation>().ok_or_else(deny)?;
            let HeldPhase::WarmVideo(plan) = &invocation.phase else {
                return Err(deny());
            };
            if !std::ptr::eq(self, Arc::as_ptr(&invocation.started()?.start))
                || plan.media().request().operation_id != self.record
            {
                return Err(deny());
            }
            // Control admission precedes installation of the warm scope.
            return self.lease(scope, None, true);
        }
        let cut = video.public.cut.get().ok_or_else(deny)?;
        let exact = cut
            .warm
            .only_scope()
            .filter(|s| std::ptr::eq(Arc::as_ptr(s), warm))
            .ok_or_else(deny)?;
        let mut lease = self.private_lease(scope, None, true)?;
        if root.private.is_none() {
            let deadline = warm
                .deadline()
                .ok_or(StreamControlError::NotReady)?
                .min(root.deadline);
            let expires = lease.expires_at().ok_or_else(deny)?;
            let generation = video.public.queued_receiver.get_or_init(|| {
                Arc::new(QueuedReceiver {
                    scope: Arc::downgrade(exact),
                    routes: Arc::downgrade(&self.routes).into(),
                    original: root.original.clone(),
                    before: lease.epoch.clone(),
                    deadline,
                    expires,
                })
            });
            if generation.expires != expires
                || !Arc::ptr_eq(&generation.before, &lease.epoch)
                || !std::ptr::eq(generation.scope.as_ptr(), warm)
            {
                return Err(deny());
            }
            lease.epoch = generation.clone();
        }
        Ok(Box::new(lease))
    }
}

impl Start {
    pub(in crate::canonical_media) fn bind_bridge(
        &self,
        scope: &MediaScope<'_>,
        bridge: &rvoip_core::staged_streams::direct_subscriptions::PreCutPublicVideoBridgeScope,
        held: Option<&(dyn Any + Send + Sync)>,
    ) -> ControlResult<Box<dyn MediaAuthorityLease>> {
        let deny = || StreamControlError::Authority;
        let root = self.root.upgrade().ok_or_else(deny)?;
        let handle = root.prepared.get().ok_or_else(deny)?;
        let original = root
            .video
            .as_ref()
            .and_then(|v| v.bridge.as_ref())
            .ok_or_else(deny)?;
        let token = original.ownership.get().ok_or_else(deny)?;
        let MediaPurpose::Receive { source } = scope.purpose else {
            return Err(deny());
        };
        if !bridge.is_current()
            || !root.video_selected()
            || bridge.original_intent() != handle.intent()
            || !bridge.matches_ownership(token)
            || bridge.target() != token.target()
            || scope.connection != &root.candidate
            || scope.conversation != bridge.conversation()
            || scope.session != bridge.session()
            || !crate::canonical_replacement::continuation::same_public_video_source(
                source,
                bridge.source(),
            )
        {
            return Err(deny());
        }
        if let Some(held) = held {
            let invocation = held.downcast_ref::<Invocation>().ok_or_else(deny)?;
            let HeldPhase::BridgeVideo(plan) = &invocation.phase else {
                return Err(deny());
            };
            if !std::ptr::eq(self, Arc::as_ptr(&invocation.started()?.start))
                || !bridge.matches_original_plan(plan.media())
                || plan.media().request().operation_id != self.record
            {
                return Err(deny());
            }
        } else if !original
            .scope
            .get()
            .is_some_and(|s| std::ptr::eq(bridge, Arc::as_ptr(s)))
        {
            return Err(deny());
        }
        self.lease(scope, None, true)
    }
}
