//! Retained WebRTC allocation evidence and its original recording job.
use super::*;
use crate::canonical_runtime::Physical;
use rvoip_uctp::v2::auth_dispatch::AuthorizedEnvelope;
use std::sync::Weak;

pub(super) struct AllocatedReplacement {
    pub receipt: Arc<connect_store::NativeReplacementAllocated>,
    pub physical: crate::back_reference::BackRef<Physical>,
    pub(super) webrtc: Option<Arc<rvoip_webrtc::canonical::WebRtcPhysicalBinding>>,
    pub(super) reserved_video: Option<Arc<crate::canonical_webrtc::ReservedReplacementVideo>>,
    pub(super) intent: connect_protocol::connection_control::OfferIntent,
    pub(super) recorded: AtomicBool,
    pub(super) failed_start:
        std::sync::Mutex<Option<Arc<connect_store::NativeReplacementStartUncertain>>>,
    pub(super) started: std::sync::Mutex<Option<Arc<super::start::StartedReplacement>>>,
}

pub(super) fn retire_replacement_authority(a: Arc<AuthorizedEnvelope>) -> Result<()> {
    let original = Arc::try_unwrap(a).map_err(|_| {
        Error::new(
            "conflict",
            "Original replacement capture invocation is still shared",
        )
    })?;
    original
        .retire_replacement_authority()
        .map_err(|_| Error::forbidden())
}

impl Runtime {
    pub(super) async fn record_allocated_replacement(
        &self,
        allocated: &AllocatedReplacement,
    ) -> Result<()> {
        // Captured metadata can be recorded after cancellation/revocation.
        // Repeated recording never invokes Core or recreates a physical route.
        retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let receipt = allocated.receipt.clone();
            self.owned_store_call(move || store.record_native_replacement_allocated(&receipt))
        })
        .await?;
        allocated.recorded.store(true, Ordering::Release);
        Ok(())
    }
}
