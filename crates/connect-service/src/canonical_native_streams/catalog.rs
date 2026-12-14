//! A Session declaration has one adapter call. A delayed callback may
//! advertise only the catalog committed by this exact physical origin.
use super::*;
use crate::{canonical_native::Reply, canonical_native_capabilities::Received};
use connect_session_runtime::connection::{ControlEffect, OfferOutcome};
use control::Start;
use rvoip_uctp::v2::native_negotiation::NativeOfferError;

impl Runtime {
    pub(super) async fn session_catalog(
        self: &Arc<Self>,
        signed: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: &str,
    ) -> Result<Reply> {
        let native = self.native_adapter(physical.binding.transport())?;
        let mut armed = match self.start_control(&signed, &physical, credential).await? {
            Start::Reply(reply) => return Ok(reply),
            Start::Dispatch(armed) => armed,
        };
        let deadline = armed.deadline();
        let prepare = || {
            armed.check(self, &signed, &physical)?;
            let received = Received::prepare(
                self,
                signed.clone(),
                metadata::Source::Session(&armed.prepared),
                &physical,
                deadline,
            )?;
            armed.check(self, &signed, &physical)?;
            Ok::<_, Error>(received)
        };
        let Ok(received) = prepare() else {
            let refusal = armed.refused();
            return armed.fail(self, refusal).await;
        };
        let id = ConnectionId::from_string(armed.prepared.origin().runtime_connection_id());
        if !received.current()
            || armed
                .committing(self, ControlEffect::RecordCapabilityCatalog)
                .is_err()
        {
            let refusal = armed.refused();
            return armed.fail(self, refusal).await;
        }
        let store = self.media.store.clone();
        let attempt = native
            .prepare_native_capabilities_on_release(&self.core, &id, &signed, &received, deadline);
        #[cfg(feature = "test-support")]
        let attempt = armed.open.observe_catalog_call_for_test(self, attempt);
        let submitted = tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(NativeOfferError::Cancelled),
            _ = physical.lifetime.cancelled() => Err(NativeOfferError::Cancelled),
            _ = armed.stop.cancelled() => Err(NativeOfferError::Cancelled),
            submitted = attempt => submitted,
        };
        let staged = match submitted {
            Ok(observed) => observed,
            // A refused reservation never stages or publishes a catalog.
            Err(NativeOfferError::Conflict) => {
                let pending = armed.open.advertisement_conflict(store)?;
                return armed.finish(self, pending).await;
            }
            Err(_) => {
                let refusal = armed.refused();
                return armed.fail(self, refusal).await;
            }
        };
        let Ok(pending) = armed
            .open
            .advertised(store, &armed.prepared, staged.payload())
        else {
            return armed.fail(self, OfferOutcome::Unknown).await;
        };
        let entry = received.entry();
        drop(received);
        let (reply, published) = armed.settle(self, pending, Some(staged)).await?;
        let declared = published.ok_or_else(Error::storage)?;
        self.publish_capability(Arc::new(declared), entry, reply.record.record_id.clone())
            .await;
        Ok(reply)
    }
}
