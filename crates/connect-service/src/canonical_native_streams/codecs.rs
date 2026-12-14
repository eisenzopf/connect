//! Bind the signed codec exchange to the original Session controller and
//! capture only the ports actually returned by the completed negotiation.
use super::*;
use crate::canonical_native::Reply;
use connect_protocol::native_streams::CodecObservation;
use connect_session_runtime::connection::OfferOutcome;
use control::Start;

impl Runtime {
    pub(super) async fn session_codecs(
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
                .plan_native_codec_update(&id, &a)
                .map_err(|_| Error::forbidden())?;
            let invocation =
                self.media
                    .codec_invocation(a.clone(), plan.clone(), &armed.prepared, deadline)?;
            crate::peer_authority::bind_native_stream_plan(
                &a,
                &plan,
                physical.binding.transport(),
            )?;
            armed.check(self, &a, &physical)?;
            invocation.selection_current()?;
            armed.committing()?;
            Ok::<_, Error>(invocation)
        })();
        let Ok(invocation) = ready else {
            let refusal = armed.refused();
            return armed.fail(self, refusal).await;
        };

        let result = tokio::select! {
            result = native.renegotiate_native_codecs(&id, a, invocation.clone(), deadline) => result.ok(),
            _ = self.stop.cancelled() => None,
        };
        let Some(outcome) = result else {
            return armed.fail(self, OfferOutcome::Unknown).await;
        };
        invocation.remember_confirmed_selection();
        drop(invocation);
        let captured = (|| {
            let observed = CodecObservation {
                connection_id: armed.prepared.origin().connection_id().into(),
                stream_revision: outcome.revision,
                resources_changed: true,
                codec_bindings: codec_bindings(&outcome.bindings)?,
            };
            armed
                .open
                .codecs(self.media.store.clone(), &armed.prepared, &observed)
        })();
        let Ok(receipt) = captured else {
            return armed.fail(self, OfferOutcome::Unknown).await;
        };
        let reply = armed.finish(self, receipt).await?;
        self.refresh_native_quic_routes(&id);
        Ok(reply)
    }
}
