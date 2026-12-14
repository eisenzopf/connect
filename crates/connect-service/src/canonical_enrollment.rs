//! Immutable enrollment constraints compose with the original owned peer proof.
use crate::{canonical_runtime::Physical, StoreInvocationAuthority};
use connect_protocol::{enrollment::EnrollmentTransport, Error, Result};
use connect_store::Store;
use rvoip_core::Transport;
use std::sync::Arc;

pub(crate) async fn admit(
    store: Arc<Store>,
    physical: Option<&Arc<Physical>>,
    authority: &StoreInvocationAuthority,
) -> Result<()> {
    let transport = physical.map(|p| p.binding.transport());
    let origin = physical.and_then(|p| p.browser_origin.clone());
    let owned = authority.retained();
    tokio::task::spawn_blocking(move || {
        let proof = owned.peer_guard().ok_or_else(Error::forbidden)?;
        // Installation file checks stay on the blocking worker. Enrollment
        // was validated by the admitted credential lookup under this fence.
        if let Some(binding) = store.held_peer_enrollment(proof, owned.binding().credential_id())? {
            let expected = match binding.transport {
                EnrollmentTransport::Quic => Transport::Quic,
                EnrollmentTransport::Webtransport => Transport::WebTransport,
                EnrollmentTransport::WssWebrtc => Transport::WebSocket,
            };
            if transport != Some(expected) || origin != binding.browser_origin {
                return Err(Error::forbidden());
            }
        }
        if !proof.current() {
            return Err(Error::forbidden());
        }
        Ok(())
    })
    .await
    .map_err(|_| Error::storage())?
}
