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
        answer: &Answer,
    ) -> Result<Reply> {
        let native = self.native_adapter(physical.binding.transport())?;
        // A declaration is judged by the adapter in the one call that also
        // records it, so there is nothing to ask beforehand.
        let mut armed = match self
            .start_control(&signed, &physical, credential, answer, |_| Ok(()))
            .await?
        {
            Start::Reply(reply) => return Ok(reply),
            Start::Settle(settling) => {
                drop(signed);
                return settling.finish(self).await;
            }
            Start::Refused(armed, _) => {
                let refusal = armed.refused();
                drop(signed);
                return armed.fail(self, refusal).await;
            }
            Start::Dispatch(armed) => armed,
        };
        let prepare = || {
            armed.check(self, &signed, &physical)?;
            let received = Received::prepare(
                self,
                signed.clone(),
                &armed.prepared,
                &physical,
                armed.deadline(),
            )?;
            armed.check(self, &signed, &physical)?;
            Ok::<_, Error>(received)
        };
        let Ok(received) = prepare() else {
            let refusal = armed.refused();
            drop(signed);
            return armed.fail(self, refusal).await;
        };
        let id = ConnectionId::from_string(armed.prepared.origin().runtime_connection_id());
        if !received.current()
            || armed
                .committing(self, ControlEffect::RecordCapabilityCatalog)
                .is_err()
        {
            let refusal = armed.refused();
            drop((received, signed));
            return armed.fail(self, refusal).await;
        }
        let store = self.media.store.clone();
        #[cfg(feature = "test-support")]
        armed.open.observe_catalog_call_for_test(self);
        let staged = match native.prepare_native_capabilities(&self.core, &id, &signed, &received) {
            Ok(observed) => observed,
            // All synchronous refusals precede the local adapter change.
            Err(NativeOfferError::Conflict) => {
                let pending = armed.open.advertisement_conflict(store)?;
                drop((received, signed));
                return armed.finish(self, pending).await;
            }
            Err(_) => {
                drop((received, signed));
                return armed.fail(self, OfferOutcome::Refused).await;
            }
        };
        // A save that has to wait must not keep the signed command's rights.
        let entry = received.entry();
        drop((received, signed));
        let Ok(pending) = armed
            .open
            .advertised(store, &armed.prepared, staged.payload())
        else {
            return armed.fail(self, OfferOutcome::Unknown).await;
        };
        let (reply, published) = armed.settle(self, pending, Some(staged)).await?;
        let declared = published.ok_or_else(Error::storage)?;
        self.publish_capability(Arc::new(declared), entry, reply.record.record_id.clone())
            .await;
        Ok(reply)
    }
}
