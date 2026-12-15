//! A public Session owns the only subscription attempt. The adapter
//! performs the actual selection. Retrying settlement never re-enters it.
use super::*;
use crate::canonical_media::streams::{PendingFormats, StreamInvocation};
use crate::canonical_native::Reply;
use connect_protocol::native_streams::SelectionObservation;
use connect_session_runtime::connection::OfferOutcome;
use control::{Armed, Start};
use rvoip_uctp::v2::{
    native::CanonicalNativeAdapter,
    native_negotiation::NativeOfferError,
    native_subscriptions::{NativeSubscriptionOutcome, NativeSubscriptionPlan},
};
mod disclosure;
mod resources;
use disclosure::Disclosure;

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
    formats: Option<PendingFormats>,
    disclosure: Disclosure,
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
            formats: None,
            disclosure: Disclosure::Original,
            deadline,
        };
        let result = selection.perform(a).await;
        selection.finish(result).await
    }
}

impl Selection<'_> {
    async fn finish(mut self, result: Result<NativeSubscriptionOutcome>) -> Result<Reply> {
        let plan = &self.armed.prepared;
        let open = &self.armed.open;
        let store = &self.runtime.media.store;
        let pending = match result {
            Ok(outcome) => {
                let observed = SelectionObservation {
                    connection_id: plan.origin().connection_id().to_owned(),
                    command_type: plan.intent().command,
                    connection_generation: plan.origin().generation(),
                    expected_revision: plan.stream_revision(),
                    stream_revision: outcome.revision,
                    resources_changed: outcome.resources_changed,
                    stream_bindings: captured_projection(self.runtime, &self.id, outcome.revision),
                };
                open.selection(store.clone(), plan, &observed)
                    .or_else(|_| open.settle(store.clone(), OfferOutcome::Unknown))?
            }
            Err(error) => {
                tracing::debug!(code=%error.code,attempted=self.attempted,"Session subscription stopped");
                let outcome = if self.attempted {
                    OfferOutcome::Unknown
                } else {
                    self.armed.refused()
                };
                if matches!(outcome, OfferOutcome::Refused) {
                    open.selection_refused(store.clone(), plan, &error.code)?
                } else {
                    open.settle(store.clone(), outcome)?
                }
            }
        };
        let (reply, _) = self.armed.settle_held(self.runtime, pending, None).await?;
        if reply.record.state == OperationState::Completed {
            if let Some(formats) = self.formats.take() {
                formats.publish();
            }
            self.runtime.refresh_native_quic_routes(&self.id);
        }
        #[cfg(feature = "test-support")]
        if let Some(probe) = super::selection_probe::watch(self.runtime, &self.armed.prepared) {
            probe.pause(&reply.record).await;
        }
        self.authorize_reply(&reply).await?;
        Ok(reply)
    }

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
        self.formats = invocation.pending_formats();
        Ok(result)
    }
}
