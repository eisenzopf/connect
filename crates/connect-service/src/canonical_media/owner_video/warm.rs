//! B packet admission is bound to one authorized source and the exact
//! warm scope Core created. A preview grant alone cannot feed another B.
use crate::canonical_media::{owner_continuation::Invocation, owner_start::Start, *};
use crate::session_runtime::replace_participant_control::HeldPhase;
use rvoip_core::staged_streams::direct_subscriptions::PostCutPublicVideoScope;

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
        } else {
            let cut = video.public.cut.get().ok_or_else(deny)?;
            if !matches!(cut.warm.scopes().as_slice(),[s] if std::ptr::eq(*s,warm)) {
                return Err(deny());
            }
        }
        self.lease(scope, None, true)
    }
}
