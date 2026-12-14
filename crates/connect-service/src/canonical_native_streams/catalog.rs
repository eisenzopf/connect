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
        let prepare = || {
            armed.check(self, &signed, &physical)?;
            let received = Received::prepare(
                self,
                signed.clone(),
                metadata::Source::Session(&armed.prepared),
                &physical,
                armed.deadline(),
            )?;
            armed.check(self, &signed, &physical)?;
            Ok::<_, Error>(received)
        };
        let prepared = prepare();
        #[cfg(feature = "test-support")]
        if let Err(error) = &prepared {
            eprintln!("pcma-0ddfe5d1b preparation failed {}", error.code);
        }
        let Ok(received) = prepared else {
            let refusal = armed.refused();
            return armed.fail(self, refusal).await;
        };
        let id = ConnectionId::from_string(armed.prepared.origin().runtime_connection_id());
        if !received.current()
            || armed
                .committing(self, ControlEffect::RecordCapabilityCatalog)
                .is_err()
        {
            #[cfg(feature = "test-support")]
            eprintln!("pcma-0ddfe5d1b pre-dispatch grant or transition failed");
            let refusal = armed.refused();
            return armed.fail(self, refusal).await;
        }
        let store = self.media.store.clone();
        let submit = || native.prepare_native_capabilities(&self.core, &id, &signed, &received);
        #[cfg(not(feature = "test-support"))]
        let submitted = submit();
        #[cfg(feature = "test-support")]
        let submitted = {
            let occupied = armed.open.observe_catalog_call_for_test(self);
            let (result, lock) =
                rvoip_core::staged_streams::test_support::catalog_attempt(occupied, submit);
            if let Err(error) = &result {
                eprintln!(
                    "pcma-0ddfe5d1b dispatch failed {error} occupied={occupied} lock={lock:?}"
                );
            }
            result
        };
        let staged = match submitted {
            Ok(observed) => observed,
            // All synchronous refusals precede the local adapter change.
            Err(NativeOfferError::Conflict) => {
                let pending = armed.open.advertisement_conflict(store)?;
                return armed.finish(self, pending).await;
            }
            Err(_) => return armed.fail(self, OfferOutcome::Refused).await,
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
