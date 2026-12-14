//! Native controls retain exact wire intent and owned effect custody.
mod codecs;
pub(crate) mod control;
pub(crate) mod end;
mod gates;
mod quality;
mod selection;
mod subscription_resources;
use connect_protocol::{
    native_streams::{Command, Intent},
    Error, Result,
};
use rvoip_uctp::v2::{Envelope, Scope};

mod ledger;
mod projection;
mod recording;
pub(crate) mod subscription_observation;
mod wire;

use crate::canonical_media::streams::Plan;
use crate::{
    canonical_runtime::{Physical, Runtime},
    StoreInvocationAuthority,
};
use connect_protocol::transitions::OperationState;
pub(crate) use projection::{captured_projection, codec_bindings, gate_streams};
use recording::settle_completed_native_end;
pub(crate) use recording::{stream_recording_retryable, CapturedStreamOutcome};
use rvoip_core::{ids::ConnectionId, ConnectionAdapter};
use rvoip_uctp::v2::auth_dispatch::AuthorizedEnvelope;
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
pub(crate) use wire::intent;

fn proof(a: &AuthorizedEnvelope) -> Result<&connect_store::PeerAuthorityGuard> {
    a.authority::<StoreInvocationAuthority>()
        .and_then(|h| h.peer_guard())
        .ok_or_else(Error::forbidden)
}
impl Runtime {
    pub(crate) async fn native_stream(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
    ) -> Result<crate::canonical_native::Reply> {
        if physical.binding.transport() == rvoip_core::Transport::WebSocket {
            return self.webrtc_stream(a, physical, credential).await;
        }
        if a.envelope().original()["payload"]["action"] == "ice-restart" {
            return Err(Error::new(
                "unsupported-media-profile",
                "ICE restart requires the original WebRTC peer",
            ));
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let runtime = self.clone();
        self.spawn_native_control(async move {
            runtime.stream_worker(a, physical, credential, tx).await;
        })?;
        rx.await.map_err(|_| Error::storage())?
    }
    async fn stream_worker(
        self: Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
        tx: tokio::sync::oneshot::Sender<Result<crate::canonical_native::Reply>>,
    ) {
        if proof(&a).is_ok_and(|proof| proof.offer_record().is_some()) {
            let outcome = match a.envelope().kind() {
                "connection.end" => self.session_end(a, physical, &credential).await,
                "connection.update"
                    if intent(a.envelope()).is_ok_and(|w| w.quality_interval_ms().is_some()) =>
                {
                    self.session_quality(a, physical, &credential).await
                }
                "connection.update"
                    if connect_protocol::native_gates::is_gate(
                        &a.envelope().original()["payload"],
                    ) =>
                {
                    self.session_gates(a, physical, &credential).await
                }
                "connection.update" if intent(a.envelope()).is_ok_and(|w| w.codec_update()) => {
                    self.session_codecs(a, physical, &credential).await
                }
                "stream.subscribe" | "stream.unsubscribe" => {
                    self.session_selection(a, physical, &credential).await
                }
                _ => Err(Error::forbidden()),
            };
            let _ = tx.send(outcome);
            return;
        }
        self.ledger_stream_worker(a, physical, credential, tx).await;
    }
}
