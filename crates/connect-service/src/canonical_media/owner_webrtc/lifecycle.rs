//! The reserved RTC binding and its transport worker share one lifetime.
//! Before a cut the signed target and controller must still be current.
//! After adoption only the installed successor owns this physical source.
use super::*;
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
    pub(in crate::canonical_media) fn begin_movement(&self) {
        if let Self::Native(n) = self {
            n.begin_movement()
        }
    }
    pub(in crate::canonical_media) fn activate(&self, entry: Arc<Connection>) -> Result<()> {
        match self {
            Self::Native(n) => n.activate(entry),
            Self::WebRtc(source) => {
                let origin = &entry.origin;
                if origin.offer_record_id() != source.record
                    || origin.runtime_connection_id() != source.id.as_str()
                    || origin.generation() != source.generation
                    || origin.runtime_successor_current() != Some(true)
                {
                    return Err(Error::forbidden());
                }
                source
                    .installed
                    .set(Arc::downgrade(&entry))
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
    root: Weak<NativeMove>,
    offer: ReplacementOffer,
    video: Option<Arc<crate::canonical_webrtc::ReservedReplacementVideo>>,
    installed: OnceLock<Weak<Connection>>,
    pub(super) markers: Arc<super::receipt::Markers>,
    pub(super) receipt: OnceLock<Arc<super::ReadyReceipt>>,
    adopted: CancellationToken,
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
    endpoint: Weak<Physical>,
    deadline: Instant,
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
            root: Arc::downgrade(root),
            video: root.allocated.get().and_then(|a| a.video.clone()),
            offer: ReplacementOffer {
                participant_id: start.target.connection.participant_id.clone(),
                offer: start.target.offer.clone(),
            },
            installed: OnceLock::new(),
            markers: Default::default(),
            receipt: OnceLock::new(),
            adopted: CancellationToken::new(),
        });
        Self {
            source,
            binding,
            driver: None,
            answered: false,
            before_activation,
            cancel: root.cancel.clone(),
            physical: physical.lifetime.clone(),
            endpoint: Arc::downgrade(physical),
            deadline,
        }
    }
    async fn lifetime(&self, runtime: &Runtime, driver: &dyn ReplacementAttempt) {
        let adopted = async {
            tokio::select! {biased;
                _=self.source.adopted.cancelled()=>{},
                _=self.cancel.cancelled()=>return,
                _=tokio::time::sleep_until(self.deadline)=>return,
            }
            // The move's deadline and initiating credential cannot expire
            // an adopted peer. Its own transport and origin now fence it.
            let Some(endpoint) = self.endpoint.upgrade() else {
                return;
            };
            let Some(entry) = self.source.installed.get().and_then(Weak::upgrade) else {
                return;
            };
            runtime
                .follow_installed_successor(&self.source.id, &entry, &endpoint)
                .await;
        };
        tokio::select! {biased;
            _=runtime.stop.cancelled()=>{},
            _=self.physical.cancelled()=>{},
            _=driver.closed()=>{},
            _=adopted=>{},
        }
    }
    pub(in crate::canonical_media) async fn finish(
        self,
        runtime: &Runtime,
        started: bool,
    ) -> Result<()> {
        if let Some(driver) = &self.driver {
            if started {
                self.lifetime(runtime, driver.as_ref()).await
            }
        }
        if started && self.source.installed.get().is_none() {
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
        if let Some(entry) = self.source.installed.get().and_then(Weak::upgrade) {
            entry.physical_retirement.before_detach(&runtime.stop).await;
            runtime
                .media
                .remove_physical(id, &entry.physical_retirement);
        }
        result.and(route)
    }
}
