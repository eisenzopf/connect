//! Evidence retained by the WebRTC and movement observers.
use super::{media::TargetPolicy, *};
use rvoip_core::staged_streams::StreamController;
use std::sync::OnceLock;

pub(super) struct StartedReplacement {
    pub receipt: Arc<connect_store::NativeReplacementStarted>,
    pub policy: Arc<TargetPolicy>,
    pub controller: Arc<StreamController>,
    pub resource_streams: Vec<String>,
    pub lifecycle: super::webrtc::ReplacementLifecycle,
    pub(super) intent: connect_protocol::connection_control::OfferIntent,
    pub commit: std::sync::Mutex<Option<super::movement::Capture>>,
    pub phases: std::sync::Mutex<Vec<Arc<connect_store::NativeReplacementMediaCapture>>>,
    pub preparation: OnceLock<Arc<dyn std::any::Any + Send + Sync>>,
}

impl Runtime {
    pub(super) async fn record_started_replacement(
        &self,
        started: &StartedReplacement,
    ) -> Result<()> {
        retry_metadata(&self.media.store, &self.stop, || {
            let store = self.media.store.clone();
            let receipt = started.receipt.clone();
            self.owned_store_call(move || store.record_native_replacement_started(&receipt))
        })
        .await
    }
}
