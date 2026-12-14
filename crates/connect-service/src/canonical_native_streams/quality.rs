//! Apply the exact signed report cadence once on the installed adapter.
//! A retry can observe a receipt but cannot restore an older configuration.
use super::*;
use crate::{
    canonical_native::Reply,
    canonical_native_quality::{Invocation, Source},
};
use connect_session_runtime::connection::OfferOutcome;
use control::Start;
use rvoip_uctp::v2::native_negotiation::NativeOfferError;

impl Runtime {
    pub(super) async fn session_quality(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: &str,
    ) -> Result<Reply> {
        let native = self.native_adapter(physical.binding.transport())?;
        let mut armed = match self.start_control(&a, &physical, credential).await? {
            Start::Reply(reply) => return Ok(reply),
            Start::Dispatch(armed) => armed,
        };
        let id = ConnectionId::from_string(armed.prepared.origin().runtime_connection_id());
        let ready = (|| {
            let policy = Invocation::prepare(
                self,
                a.clone(),
                Source::Session(&armed.prepared),
                &physical,
                armed.deadline(),
            )?;
            armed.check(self, &a, &physical)?;
            armed.committing()?;
            Ok::<_, Error>(policy)
        })();
        let Ok(policy) = ready else {
            let refusal = armed.refused();
            return armed.fail(self, refusal).await;
        };

        // A returned error precedes the synchronous setter's sole mutation.
        // Losing the task itself leaves an acknowledged, uncertain attempt.
        let observed = native.configure_native_quality(&id, &a, &policy);
        drop(policy);
        let store = self.media.store.clone();
        let pending = match observed {
            Ok(interval) => armed.open.quality(store, &armed.prepared, interval),
            Err(NativeOfferError::Conflict) => armed.open.quality_conflict(store),
            Err(_) => return armed.fail(self, OfferOutcome::Refused).await,
        };
        match pending {
            Ok(pending) => armed.finish(self, pending).await,
            Err(_) => armed.fail(self, OfferOutcome::Unknown).await,
        }
    }
}
