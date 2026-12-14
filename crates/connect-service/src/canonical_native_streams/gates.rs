//! Native hold, resume, mute and unmute operate on one exact controller.
//! Completion requires its returned batch, never a later read of stream state.
use super::*;
use crate::canonical_native::Reply;
use connect_protocol::native_gates::GateObservation;
use connect_session_runtime::connection::OfferOutcome;
use control::Start;

impl Runtime {
    pub(super) async fn session_gates(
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
        let deadline = armed.deadline();
        let ready = (|| {
            armed.check(self, &a, &physical)?;
            let plan = native
                .plan_native_control(&id, &a)
                .map_err(|_| Error::forbidden())?;
            let invocation =
                self.media
                    .gate_invocation(a.clone(), plan, &armed.prepared, deadline)?;
            armed.check(self, &a, &physical)?;
            armed.committing()?;
            Ok::<_, Error>(invocation)
        })();
        let Ok(invocation) = ready else {
            let refusal = armed.refused();
            return armed.fail(self, refusal).await;
        };
        let result = tokio::select! {
            result = native.control_native_media(&id, a, invocation, deadline) => result.ok(),
            _ = self.stop.cancelled() => None,
        };
        let Some(outcome) = result else {
            return armed.fail(self, OfferOutcome::Unknown).await;
        };
        let plan = &armed.prepared;
        let captured = (|| {
            let origin = plan.origin();
            let observed = GateObservation {
                connection_id: origin.connection_id().to_owned(),
                connection_generation: origin.generation(),
                action: plan.intent().payload["action"]
                    .as_str()
                    .ok_or_else(Error::storage)?
                    .into(),
                stream_revision: outcome.revision,
                resources_changed: false,
                gate_streams: gate_streams(&outcome.streams, origin.generation())?,
            };
            armed.open.gates(self.media.store.clone(), plan, &observed)
        })();
        let Ok(receipt) = captured else {
            return armed.fail(self, OfferOutcome::Unknown).await;
        };
        let reply = armed.finish(self, receipt).await?;
        self.refresh_native_quic_routes(&id);
        Ok(reply)
    }
}
