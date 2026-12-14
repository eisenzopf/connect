//! A public Session owns the only subscription attempt. The adapter
//! performs the actual selection. Retrying settlement never re-enters it.
use super::*;
use crate::canonical_media::streams::StreamInvocation;
use crate::canonical_native::Reply;
use connect_protocol::native_streams::SelectionObservation;
use connect_session_runtime::connection::OfferOutcome;
use control::{Armed, Start};
use rvoip_uctp::v2::{
    native::CanonicalNativeAdapter,
    native_negotiation::NativeOfferError,
    native_subscriptions::{NativeSubscriptionOutcome, NativeSubscriptionPlan},
};
mod resources;

fn refused(error: NativeOfferError) -> Error {
    match error {
        NativeOfferError::NotReady => Error::new("not-found", "Selected source is unavailable"),
        NativeOfferError::Unsupported => Error::new(
            "incompatible-capabilities",
            "Subscription capabilities have no usable intersection",
        ),
        NativeOfferError::RevisionConflict { .. } | NativeOfferError::Conflict => {
            Error::new("conflict", "Selection revision or catalog changed")
        }
        NativeOfferError::NegotiationBusy => Error::new("busy", "Media negotiation in progress"),
        _ => Error::forbidden(),
    }
}

struct Selection<'a> {
    runtime: &'a Arc<Runtime>,
    native: Arc<CanonicalNativeAdapter>,
    physical: Arc<Physical>,
    armed: Armed,
    id: ConnectionId,
    deadline: Instant,
    attempted: bool,
}

impl Runtime {
    pub(super) async fn session_selection(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: &str,
    ) -> Result<Reply> {
        let native = self.native_adapter(physical.binding.transport())?;
        let armed = match self.start_control(&a, &physical, credential).await? {
            Start::Reply(reply) => return Ok(reply),
            Start::Dispatch(armed) => armed,
        };
        let deadline = armed.deadline();
        let id = ConnectionId::from_string(armed.prepared.origin().runtime_connection_id());
        let mut selection = Selection {
            runtime: self,
            native,
            physical,
            armed,
            id,
            attempted: false,
            deadline,
        };
        let result = selection.perform(a).await;
        let Selection {
            armed,
            id,
            attempted,
            ..
        } = selection;
        let outcome = match result {
            Ok(result) => result,
            Err(error) => {
                tracing::debug!(code=%error.code,attempted,"Session subscription stopped");
                let outcome = if attempted {
                    OfferOutcome::Unknown
                } else {
                    armed.refused()
                };
                if matches!(outcome, OfferOutcome::Refused) {
                    let pending = armed.open.selection_refused(
                        self.media.store.clone(),
                        &armed.prepared,
                        &error.code,
                    )?;
                    return armed.finish(self, pending).await;
                }
                return armed.fail(self, outcome).await;
            }
        };
        let plan = &armed.prepared;
        #[cfg(feature = "test-support")]
        let observer = super::selection_probe::watch(self, plan);
        let observed = SelectionObservation {
            connection_id: plan.origin().connection_id().to_owned(),
            command_type: plan.intent().command,
            connection_generation: plan.origin().generation(),
            expected_revision: plan.stream_revision(),
            stream_revision: outcome.revision,
            resources_changed: outcome.resources_changed,
            stream_bindings: captured_projection(self, &id, outcome.revision),
        };
        let receipt = match armed
            .open
            .selection(self.media.store.clone(), plan, &observed)
        {
            Ok(receipt) => receipt,
            Err(_) => return armed.fail(self, OfferOutcome::Unknown).await,
        };
        let reply = armed.finish(self, receipt).await?;
        self.refresh_native_quic_routes(&id);
        #[cfg(feature = "test-support")]
        if let Some(probe) = observer {
            probe.pause(&reply.record).await;
        }
        Ok(reply)
    }
}

impl Selection<'_> {
    fn committing(&mut self) -> Result<()> {
        if Instant::now() >= self.deadline
            || self.physical.lifetime.is_cancelled()
            || self.runtime.stop.is_cancelled()
            || self.armed.stop.is_cancelled()
        {
            return Err(Error::forbidden());
        }
        self.armed.committing(
            self.runtime,
            connect_session_runtime::connection::ControlEffect::ReplaceProgram,
        )?;
        self.attempted = true;
        Ok(())
    }

    async fn perform(&mut self, a: Arc<AuthorizedEnvelope>) -> Result<NativeSubscriptionOutcome> {
        self.armed.check(self.runtime, &a, &self.physical)?;
        let plan = self
            .native
            .plan_native_subscriptions(&self.runtime.core, &self.id, &a)
            .map_err(refused)?;
        let invocation = self.runtime.media.selection_invocation(
            &self.runtime.core,
            a.clone(),
            plan.clone(),
            &self.armed.prepared,
            self.deadline,
            None,
        )?;
        crate::peer_authority::bind_native_stream_plan(
            &a,
            plan.media(),
            self.physical.binding.transport(),
        )?;
        if plan.changes_resources() {
            return self.exchange(a, plan, invocation).await;
        }
        self.armed.check(self.runtime, &a, &self.physical)?;
        invocation.selection_current()?;
        self.committing()?;
        let result = self
            .native
            .subscribe_native_media(
                &self.runtime.core,
                &self.id,
                a,
                invocation.clone(),
                self.deadline,
            )
            .await
            .map_err(refused)?;
        invocation.remember_confirmed_selection();
        Ok(result)
    }
}
