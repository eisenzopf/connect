//! SAME installed B/native custody through atomic Completed+Activated commit.
use super::super::start::StartedReplacement;
use super::*;
use crate::canonical_receiver_video_release::PublicationAuthority;
use connect_store::{NativeReplacementInstallationGuard, NativeReplacementPublicVideoPublication};
use rvoip_uctp::v2::auth_dispatch::ReceiverVideoReleaseOrigin;

pub(super) struct ReleaseOrigin {
    pub(super) track_digest: Option<String>,
    pub(super) physical: crate::back_reference::BackRef<crate::canonical_runtime::Physical>,
    pub(super) dispatch: Arc<ReceiverVideoReleaseOrigin>,
    pub(super) reservation: crate::canonical_receiver_video_release::Reservation,
}

pub(in crate::canonical_replacement) struct Guard<'a> {
    pub inner: Box<dyn NativeReplacementInstallationGuard + 'a>,
    pub root: &'a Arc<PreparedReplacement>,
    pub started: &'a Arc<StartedReplacement>,
}
fn release_refusal(leaf: &'static str) -> Error {
    tracing::debug!(target:"connect_service::original_replacement_terminal",
        boundary="receiver-video-release",leaf,"Installed receiver release refused");
    Error::forbidden()
}

impl Preparation {
    fn require_published_current(&self, root: &PreparedReplacement) -> Result<()> {
        if !self.required()
            || !self.ready_recorded.load(Ordering::Acquire)
            || !root.handle.is_committed()
        {
            return Err(release_refusal("commit-and-ready"));
        }
        let cut = self.cut.get().ok_or_else(|| release_refusal("cut"))?;
        let warm = self.warm.get().ok_or_else(|| release_refusal("warm"))?;
        let scopes = warm.scopes();
        // Successful Core adoption intentionally invalidates the WARM owner.
        // The SAME scope now owns its ordinary Published floor, independent of
        // preparation expiry and OLD lifetime. No warm.is_current check here.
        if !warm.matches_original_plan(&cut.plan)
            || scopes.len() != 1
            || !scopes[0].is_published()
            || !scopes[0].is_current()
            || !std::ptr::eq(scopes[0].frontier(), Arc::as_ref(&cut.frontier))
            || scopes[0].target() != self.reserved()?.target()
            || scopes[0].original_intent() != root.handle.intent()
            || self.ready.get().is_none()
        {
            tracing::debug!(target:"connect_service::original_replacement_terminal",
                boundary="receiver-video-release",leaf="published-scope",
                matching_plan=warm.matches_original_plan(&cut.plan),scope_count=scopes.len(),
                published=scopes.first().is_some_and(|s|s.is_published()),
                current=scopes.first().is_some_and(|s|s.is_current()),
                "Published scope failed its original receiver binding");
            return Err(Error::forbidden());
        }
        self.require_native_keyframe_submission().inspect_err(|_| {
            release_refusal("native-keyframe-submission");
        })?;
        self.require_final_keyframe_submission().inspect_err(|_| {
            release_refusal("final-keyframe-submission");
        })
    }

    /// Send the actual installed public receive floor on the original signed
    /// peer. The durable completion retains exactly the same release later.
    /// No temporary scene Read or SQL owner enters this delivery.
    pub(in crate::canonical_replacement) fn enqueue_receiver_video_release(
        &self,
        root: &PreparedReplacement,
        adoption: &crate::canonical_media::replacement::ReplacementAdoption,
        commit_effect: &str,
        stop: &tokio_util::sync::CancellationToken,
    ) -> Result<()> {
        self.require_published_current(root)?;
        let owner = self
            .release_origin
            .get()
            .ok_or_else(|| release_refusal("signed-ready-origin"))?;
        let physical = owner
            .physical
            .upgrade()
            .ok_or_else(|| release_refusal("original-physical-peer"))?;
        let release = self
            .receiver_video_boundary(root, true)
            .ok_or_else(|| release_refusal("installed-floor"))?;
        let warm = self.warm.get().ok_or_else(|| release_refusal("warm"))?;
        let scopes = warm.scopes();
        let [scope] = scopes.as_slice() else {
            return Err(release_refusal("single-public-scope"));
        };
        let selected = adoption
            .published_receiver_video(scope.target(), scope.source())
            .map(Arc::new)
            .map_err(release_refusal)?;
        let binding = selected.binding().clone();
        let now = tokio::time::Instant::now();
        let remaining = (selected.expires_at() - chrono::Utc::now())
            .to_std()
            .map_err(|_| release_refusal("selected-lease-expiry"))?;
        let deadline = (now
            + remaining.min(crate::canonical_receiver_video_release::DELIVERY_LIFETIME))
        .min(owner.dispatch.deadline());
        let writer = scope.target().physical_writer_incarnation;
        let warm = Arc::downgrade(warm);
        let physical_stop = physical.lifetime.clone();
        let stop = stop.clone();
        let original_stop = root.handle.cancellation();
        let valid = selected.clone();
        let lease = PublicationAuthority::checking(selected, deadline, move || {
            valid.current()
                && !physical_stop.is_cancelled()
                && !stop.is_cancelled()
                && !original_stop.is_cancelled()
                && warm.upgrade().is_some_and(|warm| {
                    let scopes = warm.scopes();
                    matches!(scopes.as_slice(), [current] if
                            current.target().physical_writer_incarnation == writer
                                && current.is_published() && current.is_current())
                })
        });
        owner
            .dispatch
            .record_publication_effect(commit_effect)
            .map_err(super::super::readiness::admission::authority_error)?;
        owner
            .reservation
            .publish(
                owner.dispatch.clone(),
                binding,
                serde_json::to_value(release).map_err(|_| Error::storage())?,
                lease,
                now,
            )
            .inspect_err(|error| {
                tracing::debug!(target:"connect_service::original_replacement_terminal",
                boundary="receiver-video-release",leaf="signed-physical-delivery",?error,
                "Original signed receiver release could not be enqueued")
            })
            .map_err(super::super::readiness::admission::authority_error)
    }
}
impl NativeReplacementInstallationGuard for Guard<'_> {
    fn require_public_video_ready(
        &self,
        expected: &NativeReplacementPublicVideoPublication<'_>,
    ) -> Result<()> {
        let p = &self.root.public_video;
        p.require_published_current(self.root)?;
        let cut = p.cut.get().ok_or_else(Error::forbidden)?;
        let private_nonce = self
            .started
            .policy
            .readiness
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .challenge()["nonce"]
            .as_str()
            .ok_or_else(Error::forbidden)?
            .to_owned();
        if !p.reservation()?.same_original(expected.reservation())
            || expected.operation_id() != self.root.origin.request().operation_id
            || expected.binding() != &p.binding()?
            || expected.source_cut_id() != cut.id
            || expected.public_readiness_nonce() != cut.nonce
            || expected.private_readiness_nonce() != private_nonce
        {
            return Err(Error::forbidden());
        }
        p.ready.get().ok_or_else(Error::forbidden)?.validate(
            &p.context(self.root, &private_nonce, true)?,
            &p.phase(self.root, &private_nonce, true)?,
        )?;
        Ok(())
    }
    fn released_receiver_video(
        &self,
    ) -> Result<Option<connect_protocol::replacement_receiver_video_release::ReceiverVideoRelease>>
    {
        let p = &self.root.public_video;
        p.require_published_current(self.root)?;
        let release = p
            .receiver_video_boundary(self.root, true)
            .ok_or_else(Error::forbidden)?;
        Ok(Some(release))
    }
    fn publish(&self, commit: Box<dyn FnOnce() -> Result<()> + '_>) -> Result<()> {
        self.inner.publish(Box::new(|| {
            if self.root.public_video.required() {
                self.root
                    .public_video
                    .require_published_current(self.root)?;
            }
            // Original installed Service/native guards remain held through
            // this very SQL transaction. No post-completion metadata repair.
            commit()
        }))
    }
}
