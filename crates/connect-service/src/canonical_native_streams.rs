//! Native controls retain exact wire intent and owned effect custody.
mod catalog;
pub(crate) mod control;
pub(crate) mod end;
mod engine;
mod selection;
#[cfg(feature = "test-support")]
pub(crate) mod selection_probe;
mod subscription_resources;
mod update;
use connect_protocol::{
    native_streams::{Command, Intent},
    Error, Result,
};
use rvoip_uctp::v2::{Envelope, Scope};

mod ledger;
pub(crate) mod metadata;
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
pub(crate) use projection::{codec_bindings, committed_projection, gate_streams};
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
            // The signed grant names the connection's one owner, for the first
            // attempt and for every repeat. An ICE restart keeps its private
            // journal under either owner.
            let session = proof(&a).is_ok_and(|proof| proof.offer_record().is_some());
            if !session || intent(a.envelope())?.is_ice_restart() {
                return self.webrtc_stream(a, physical, credential).await;
            }
            Self::rtc_command_installed(&a)?;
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
            let mut answer = end::Answer::new(tx);
            let outcome = match a.envelope().kind() {
                "capability.advertise" => self.session_catalog(a, physical, &credential).await,
                "connection.end" => {
                    self.session_end(a, physical, &credential, &mut answer)
                        .await
                }
                "connection.update" => self.session_update(a, physical, &credential).await,
                "stream.subscribe" | "stream.unsubscribe" => {
                    self.session_selection(a, physical, &credential).await
                }
                _ => Err(Error::forbidden()),
            };
            answer.send(outcome);
            return;
        }
        if a.envelope().kind() == "capability.advertise" {
            // Declaring a capability requires an exact, live Session offer.
            let _ = tx.send(Err(Error::forbidden()));
            return;
        }
        self.ledger_stream_worker(a, physical, credential, tx).await;
    }
}
