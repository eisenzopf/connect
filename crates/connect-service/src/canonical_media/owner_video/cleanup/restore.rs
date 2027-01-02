//! Releasing frozen OLD output is a fresh observation of an existing
//! directed programme. Cancelled candidate credentials grant no media.
use super::*;
use rvoip_core::staged_streams::{
    old_video_freeze::{FrozenOldVideoFrontier, OldVideoFreezeResourceState, OldVideoRestoreScope},
    MediaActivation,
};
use rvoip_webrtc::canonical::{
    CanonicalWebRtcAdapter, ClosedOriginalCandidate, WebRtcPhysicalBinding,
};

impl Discard {
    pub(super) async fn restore(
        &self,
        closed: ClosedOriginalCandidate,
        physical: Arc<WebRtcPhysicalBinding>,
        adapter: Arc<CanonicalWebRtcAdapter>,
    ) -> Result<()> {
        let plan = &self.snapshot().ok_or_else(Error::forbidden)?.plan;
        let custody = self
            .unstarted(|| self.host.core.staged_old_video_freeze_custody(plan))
            .await?;
        match custody.resource_state() {
            OldVideoFreezeResourceState::Unstarted | OldVideoFreezeResourceState::Terminal => {
                return Ok(())
            }
            OldVideoFreezeResourceState::Acquiring => {
                return Err(Error::new(
                    "cleanup-unconfirmed",
                    "Original freeze has no final witness",
                ))
            }
            OldVideoFreezeResourceState::Frozen => {}
        }
        let frontier = custody.frontier().cloned().ok_or_else(Error::forbidden)?;
        let root = &self.root;
        if root.current_pair(&self.host).is_err() || !root.edges.video_from_remote() {
            // A stale OLD or withdrawn edge stays fenced. Never recreate
            // the edge or bind the newcomer to an old declaration.
            return Ok(());
        }
        let readiness = self
            .unstarted(|| self.host.core.staged_old_video_restore_readiness(plan))
            .await?;
        let [source] = readiness.sources() else {
            return Err(Error::forbidden());
        };
        let held = Restore {
            original: self.clone(),
            closed: Arc::new(closed),
            adapter,
            physical,
            frontier,
            source: Arc::new(source.clone()),
        };
        // Core takes the retained freeze only after every check. A lock that
        // somebody else holds is met before that, so the freeze is still
        // there and this waits for the lock. Once taken, a further call finds
        // nothing to restore: the effect never happens twice.
        self.unstarted(|| {
            self.host
                .core
                .restore_staged_device_replacement_video_with_held(plan, &held)
        })
        .await
        .map_err(|_| {
            Error::new(
                "cleanup-unconfirmed",
                "The exact frozen OLD video route could not be restored",
            )
        })
    }
}

#[derive(Clone)]
pub(in crate::canonical_media) struct Restore {
    original: Discard,
    closed: Arc<ClosedOriginalCandidate>,
    adapter: Arc<CanonicalWebRtcAdapter>,
    physical: Arc<WebRtcPhysicalBinding>,
    frontier: Arc<FrozenOldVideoFrontier>,
    source: Arc<MediaSource>,
}
impl Restore {
    fn active(entry: &Connection) -> bool {
        !entry.physical_retirement.peer_ended()
            && entry
                .principal
                .expires_at
                .is_some_and(|at| at > chrono::Utc::now())
            && entry.origin.runtime_successor_current().unwrap_or_else(|| {
                entry.lifetime.snapshot().is_ok_and(|live| {
                    live.as_ref()
                        .as_ref()
                        .is_some_and(|l| l.observe_original(&entry.origin).is_ok())
                })
            })
    }

    fn owner(&self, route: bool) -> ControlResult<MediaOwner> {
        let root = &self.original.root;
        let handle = root.prepared.get().ok_or(StreamControlError::Authority)?;
        let old = root.source.device()?;
        if self.original.host.stop.is_cancelled()
            || Instant::now() >= self.original.deadline
            || handle.is_committed()
            || !self.closed.matches_preparation(handle)
            || !self
                .closed
                .matches_original_binding(&self.adapter, &self.physical)
            || !root.edges.video_from_remote()
            || !Self::active(old)
            || !root.retained.device().is_ok_and(|kept| Self::active(kept))
        {
            return Err(StreamControlError::Authority);
        }
        let retained = root.retained.device()?;
        let publisher = retained.owner(&retained.original_view, &retained.principal, false)?;
        let publisher = retained
            .activation()?
            .ok_or(StreamControlError::NotReady)?
            .current(publisher)?;
        source_descriptor_matches(&self.source, retained, &retained.original_view, &publisher)?;
        if !publisher.send_media.contains(&Medium::Video) {
            return Err(StreamControlError::Authority);
        }
        let target = old.owner(&old.original_view, &old.principal, route)?;
        let target = old
            .activation()?
            .ok_or(StreamControlError::NotReady)?
            .current(target)?;
        if !target.receive_media.contains(&Medium::Video) {
            return Err(StreamControlError::Authority);
        }
        Ok(target)
    }

    pub(in crate::canonical_media) fn control(
        &self,
        policy: &Policy,
        scope: &MediaScope<'_>,
        original: &OldVideoRestoreScope,
    ) -> ControlResult<MediaControl> {
        let root = &self.original.root;
        let handle = root.prepared.get().ok_or(StreamControlError::Authority)?;
        if !std::ptr::eq(policy, Arc::as_ptr(&self.original.host.media))
            || !matches!(scope.purpose, MediaPurpose::Control)
            || !original.matches_original_preparation(handle)
            || original.original_intent() != handle.intent()
            || !std::ptr::eq(original.frontier(), Arc::as_ptr(&self.frontier))
            || scope.connection != &handle.intent().source
            || scope.session != original.session()
            || scope.conversation != original.conversation()
            || !same_credential(scope.principal, &root.source.principal)
            || !matches!(original.selected_sources(),[s] if self.matches(s.source()))
        {
            return Err(StreamControlError::Authority);
        }
        let lease = Lease {
            current: self.clone(),
            owner: self.owner(false)?,
        };
        MediaControl::new(
            Box::new(lease),
            self.original.host.stop.clone(),
            self.original.deadline,
        )
    }

    fn matches(&self, source: &MediaSource) -> bool {
        crate::canonical_replacement::continuation::same_public_video_source(source, &self.source)
    }
}

struct Lease {
    current: Restore,
    owner: MediaOwner,
}
impl MediaAuthorityLease for Lease {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        self.current.owner(false).map(Box::new)
    }
    fn control_receive(&self, source: &MediaSource) -> ControlResult<Box<MediaOwner>> {
        if !self.current.matches(source) {
            return Err(StreamControlError::Authority);
        }
        self.current.owner(true).map(Box::new)
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        let root = &self.current.original.root;
        Some(
            root.source
                .principal
                .expires_at?
                .min(root.retained.device().ok()?.principal.expires_at?),
        )
    }
}
