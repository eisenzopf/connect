//! The reserved RTC binding and its transport worker share one lifetime.
//! Before a cut the signed target and controller must still be current.
//! After adoption only the installed successor owns this physical source.
use super::*;
use crate::canonical_media::owner_custody::End;
use crate::{
    canonical_media::owner_move::NativeMove,
    canonical_native_lifecycle::PreparedReplacementLifecycle,
    canonical_webrtc::{ReplacementAttempt, ReplacementOffer, ReplacementSource},
};
use rvoip_webrtc::canonical::WebRtcPhysicalBinding;
use std::sync::OnceLock;
use tokio_util::sync::CancellationToken;

pub(in crate::canonical_media) enum Lifecycle {
    Native(PreparedReplacementLifecycle),
    WebRtc(Arc<Source>),
}

impl Lifecycle {
    pub(in crate::canonical_media) fn closing(&self) -> bool {
        matches!(self, Self::WebRtc(source) if source.retirement.closing.is_cancelled())
    }

    /// Only the driver that owns the original reserved physical binding can
    /// certify its retirement. A missing route cannot stand in for its join.
    pub(in crate::canonical_media) async fn stop_rtc(
        &self,
        stop: &CancellationToken,
        deadline: Instant,
    ) -> Option<bool> {
        match self {
            Self::Native(_) => None,
            Self::WebRtc(source) => Some(source.retirement.join(stop, deadline).await),
        }
    }

    pub(in crate::canonical_media) fn start_moving(&self, root: &Arc<NativeMove>) -> Result<()> {
        match self {
            Self::Native(n) => n.start_moving(root),
            // A browser peer connection has its own picture mapping.
            Self::WebRtc(_) => Ok(()),
        }
    }
    #[cfg(feature = "test-support")]
    pub(in crate::canonical_media) fn registration_for_test(
        &self,
    ) -> Option<std::sync::Weak<dyn std::any::Any + Send + Sync>> {
        match self {
            Self::Native(n) => Some(n.registration_for_test()),
            Self::WebRtc(_) => None,
        }
    }
    pub(in crate::canonical_media) fn stop_moving(&self) {
        if let Self::Native(n) = self {
            n.stop_moving()
        }
    }
    /// The Session saved the switch: the device may speak for itself.
    pub(in crate::canonical_media) fn announce(&self) -> Result<()> {
        match self {
            Self::Native(n) => n.announce(),
            Self::WebRtc(_) => Ok(()),
        }
    }
    pub(in crate::canonical_media) fn activate(&self, entry: Arc<Connection>) -> Result<()> {
        match self {
            Self::Native(n) => n.adopt(entry),
            Self::WebRtc(source) => {
                let origin = &entry.origin;
                if source.retirement.closing.is_cancelled()
                    || origin.offer_record_id() != source.record
                    || origin.runtime_connection_id() != source.id.as_str()
                    || origin.generation() != source.generation
                    || origin.runtime_successor_current() != Some(true)
                {
                    return Err(Error::forbidden());
                }
                source
                    .installed
                    .set(Arc::downgrade(&entry).into())
                    .map_err(|_| Error::forbidden())?;
                if let Some(root) = source.root.upgrade() {
                    if let Some(receipt) =
                        super::ReadyReceipt::installed(&root, &entry, source.markers.clone())
                    {
                        let _ = source.receipt.set(Arc::new(receipt));
                    }
                }
                source.adopted.cancel();
                Ok(())
            }
        }
    }
}

pub(in crate::canonical_media) struct Source {
    id: ConnectionId,
    record: String,
    generation: u64,
    root: crate::back_reference::BackRef<NativeMove>,
    offer: ReplacementOffer,
    video: Option<Arc<crate::canonical_webrtc::ReservedReplacementVideo>>,
    installed: OnceLock<crate::back_reference::BackRef<Connection>>,
    pub(super) markers: Arc<super::receipt::Markers>,
    pub(super) receipt: OnceLock<Arc<super::ReadyReceipt>>,
    adopted: CancellationToken,
    retirement: super::retirement::Retirement,
}

impl ReplacementSource for Source {
    fn reserved_public_video(
        &self,
    ) -> Option<Arc<crate::canonical_webrtc::ReservedReplacementVideo>> {
        self.video.clone()
    }
    fn offer(&self) -> Result<ReplacementOffer> {
        self.current()?;
        Ok(self.offer.clone())
    }
    fn current(&self) -> Result<()> {
        if self.retirement.closing.is_cancelled() {
            return Err(Error::forbidden());
        }
        if let Some(installed) = self.installed.get() {
            let entry = installed.upgrade().ok_or_else(Error::forbidden)?;
            return if entry.origin.runtime_successor_current() == Some(true) {
                Ok(())
            } else {
                Err(Error::forbidden())
            };
        }
        let root = self.root.upgrade().ok_or_else(Error::forbidden)?;
        let pending = root.prepared.get().ok_or_else(Error::forbidden)?;
        if pending.is_committed() {
            return Err(Error::new(
                "handoff-pending",
                "Awaiting the original physical adoption",
            ));
        }
        let reserved = root.allocated.get().ok_or_else(Error::forbidden)?;
        if root.cancel.is_cancelled()
            || pending.cancellation().is_cancelled()
            || Instant::now() >= root.deadline
            || !root.controller.current()
            || !reserved.session.current()
            || !reserved.credentials.current()
            || root.endpoint.withdrawn()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
    fn release_invocation(&self) {}
}

pub(in crate::canonical_media) struct Custody {
    pub(super) source: Arc<Source>,
    pub(super) binding: Arc<WebRtcPhysicalBinding>,
    pub(super) driver: Option<Arc<dyn ReplacementAttempt>>,
    pub(in crate::canonical_media) answered: bool,
    pub(in crate::canonical_media) before_activation: Option<crate::canonical_native::Reply>,
    cancel: CancellationToken,
    physical: CancellationToken,
    endpoint: crate::back_reference::BackRef<Physical>,
    deadline: Instant,
}

impl Drop for Custody {
    fn drop(&mut self) {
        self.source.retirement.finish(false);
        // Seal even a cancelled pre-adoption worker. A late activation
        // cannot publish an inbox with no physical owner left to receive it.
        if let Some(entry) = self
            .source
            .installed
            .get_or_init(Default::default)
            .upgrade()
        {
            entry.physical_retirement.end.close();
        }
    }
}

impl Custody {
    pub(in crate::canonical_media) fn new(
        root: &Arc<NativeMove>,
        start: &Start,
        physical: &Arc<Physical>,
        binding: Arc<WebRtcPhysicalBinding>,
        deadline: Instant,
        before_activation: Option<crate::canonical_native::Reply>,
    ) -> Self {
        let source = Arc::new(Source {
            id: root.candidate.clone(),
            record: start.record.clone(),
            generation: start.pending.generation(),
            root: Arc::downgrade(root).into(),
            video: root.allocated.get().and_then(|a| a.video.clone()),
            offer: ReplacementOffer {
                participant_id: start.target.connection.participant_id.clone(),
                offer: start.target.offer.clone(),
            },
            installed: OnceLock::new(),
            markers: Default::default(),
            receipt: OnceLock::new(),
            adopted: CancellationToken::new(),
            retirement: Default::default(),
        });
        Self {
            source,
            binding,
            driver: None,
            answered: false,
            before_activation,
            cancel: root.cancel.clone(),
            physical: physical.lifetime.clone(),
            endpoint: Arc::downgrade(physical).into(),
            deadline,
        }
    }
    async fn lifetime(
        &self,
        runtime: &Arc<Runtime>,
        driver: &dyn ReplacementAttempt,
    ) -> Option<End> {
        let terminal = async {
            tokio::select! { biased;
                _=runtime.stop.cancelled()=>{},
                _=self.physical.cancelled()=>{},
                _=driver.closed()=>{},
                _=self.source.retirement.closing.cancelled()=>{},
            }
        };
        tokio::pin!(terminal);
        let entry = tokio::select! {biased;
            _=&mut terminal=>return None,
            resolved = super::adoption::resolve(
                &self.source.installed,
                &self.source.adopted,
                &self.cancel,
                self.deadline,
            )=>resolved?,
        };
        let endpoint = self.endpoint.upgrade()?;
        // The new browser is a physical connection of its own. Its first
        // real audio is observed apart from the predecessor's.
        tokio::select! { biased;
            end = runtime.await_successor_end(&self.source.id, &entry, &endpoint, terminal) => end,
            never = runtime.follow_rtc_flow(
                &self.source.id, &entry.physical_retirement, &endpoint.lifetime
            ) => match never {},
        }
    }
    pub(in crate::canonical_media) async fn finish(
        self,
        runtime: &Arc<Runtime>,
        started: bool,
    ) -> Result<()> {
        let explicit = match &self.driver {
            Some(driver) if started => self.lifetime(runtime, driver.as_ref()).await,
            _ => None,
        };
        self.source.retirement.closing.cancel();
        let installed = self.source.installed.get_or_init(Default::default);
        if let Some(entry) = installed.upgrade() {
            entry.physical_retirement.end.close();
        } else if started {
            if let Some(root) = self.source.root.upgrade().filter(|plan| {
                !plan.cancel.is_cancelled()
                    && plan.prepared.get().is_some_and(|p| !p.is_committed())
            }) {
                // Only this original may end. An old physical completion
                // cannot detach a reallocated candidate by public name.
                root.discard();
                if let Some(owner) = runtime.session_owner.get() {
                    let _ = owner.turn(root.slot, |s| ((), s.prepare_refused(&root.original)));
                }
            }
        }
        let result = match &self.driver {
            Some(driver) => driver.shutdown().await,
            None => self.binding.shutdown().await.map_err(|_| {
                Error::new("cleanup-unconfirmed", "Original RTC binding did not close")
            }),
        };
        let host = runtime.webrtc.get().ok_or_else(Error::forbidden)?;
        let id = &self.source.id;
        let route = host
            .adapter()
            .end_original_binding(
                id.clone(),
                &self.binding,
                rvoip_core::adapter::EndReason::Normal,
            )
            .await
            .map_err(|_| Error::new("cleanup-unconfirmed", "Original RTC route did not retire"));
        let joined = result.and(route);
        // Publish the original join before waiting on projection. The
        // projecting owner can itself be waiting for this exact result.
        self.source.retirement.finish(joined.is_ok());
        if let Some(entry) = installed.upgrade() {
            entry.physical_retirement.before_detach(&runtime.stop).await;
            if let Some(positive) = explicit.filter(|_| joined.is_ok()) {
                positive.release(runtime, id, &entry);
            } else {
                // Losing either original receipt drops any started claim
                // as uncertain, even when the adapter route has vanished.
                runtime
                    .media
                    .remove_physical(id, &entry.physical_retirement);
            }
        }
        joined
    }
}
