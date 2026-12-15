//! Policy acceptance does not assert that a device applied the change.
//! Reserve each physical child on its offer's journal slot before exposure.
//! Only a confirmed local setter may publish new bindings or a revision.
use super::*;
use connect_protocol::native_streams::CodecObservation;
use connect_session_runtime::connection::{ControlEffect, OfferOutcome};
use connect_store::RuntimeCodecTarget;
use rvoip_uctp::v2::native_session_codecs::NativeSessionCodecActivation;

use super::aggregate::{Batch, Disposition};

/// One adapter invocation, bound to the frozen peer and the independently
/// authorized manager policy. Resource preparation never borrows a reader
/// across its wait and activation cannot submit another operation.
struct Current {
    runtime: Weak<Runtime>,
    domain: Arc<()>,
    entry: Arc<Connection>,
    job: RuntimeCodecTarget,
    descriptor: serde_json::Value,
    stop: CancellationToken,
}

impl Current {
    fn lease(
        &self,
        scope: &NativeRequestScope,
        plan: &NativeSessionCodecPlan,
        operation: &str,
    ) -> Result<AuthorityLease, DispatchError> {
        let runtime = self.runtime.upgrade().ok_or(DispatchError::Closed)?;
        if operation != self.job.operation()
            || !self.job.current()
            || self.stop.is_cancelled()
            || runtime.stop.is_cancelled()
            || !plan.changes_resources()
        {
            return Err(DispatchError::Authority);
        }
        let source = Arc::new(
            runtime
                .media
                .store
                .read_runtime_codec(&self.job)
                .map_err(current_codec_error)?,
        );
        let grant = runtime.media.codec_grant(
            self.domain.clone(),
            self.entry.clone(),
            scope,
            source,
            plan,
            operation.into(),
            self.stop.child_token(),
        )?;
        if grant.descriptor()? != self.descriptor || !grant.current() {
            return Err(DispatchError::Authority);
        }
        Ok(canonical_media::reconciliation::lease(grant))
    }
}

#[async_trait]
impl NativeSessionCodecPolicy for Current {
    async fn authorize_codec(
        &self,
        scope: &NativeRequestScope,
        plan: &NativeSessionCodecPlan,
        operation: &str,
    ) -> Result<AuthorityLease, DispatchError> {
        self.lease(scope, plan, operation)
    }

    async fn authorize_codec_activation(
        &self,
        original: &NativeSessionCodecActivation,
    ) -> Result<AuthorityLease, DispatchError> {
        if !original.current() {
            return Err(DispatchError::Closed);
        }
        self.lease(original.scope(), original.plan(), original.operation())
    }
}

#[async_trait]
impl NativeRequestPolicy for Current {
    async fn authorize(
        &self,
        scope: &NativeRequestScope,
        proposal: &Envelope,
        held: Option<&AuthorityLease>,
    ) -> Result<AuthorityLease, DispatchError> {
        let held = held.ok_or(DispatchError::Authority)?;
        let grant = held
            .authority::<Arc<Grant>>()
            .ok_or(DispatchError::Authority)?;
        if !held.current()
            || !self.job.current()
            || !Arc::ptr_eq(&grant.domain, &self.domain)
            || grant.operation != self.job.operation()
            || grant.source.codec().is_err()
        {
            return Err(DispatchError::Authority);
        }
        grant.authorize_proposal(scope, proposal)?;
        Ok(held.retained())
    }
}

pub(super) async fn apply(
    runtime: &Arc<Runtime>,
    job: RuntimeCodecTarget,
    plan: NativeSessionCodecPlan,
    batch: Arc<Batch>,
) -> connect_protocol::Result<Disposition> {
    if !job.current() {
        return Ok(Disposition::Refused);
    }
    let unavailable = || Error::new("unavailable", "Live codec peer unavailable");
    let physical = runtime
        .codec_origins
        .get(job.origin().connection_id())
        .filter(|physical| physical.current())
        .ok_or_else(unavailable)?;
    let id = physical.request_scope(0).origin.media.connection.clone();
    let entry = runtime.media.entry(&id).map_err(|_| unavailable())?;
    if !Arc::ptr_eq(&entry.origin, job.origin()) {
        return Err(Error::forbidden());
    }
    let native = runtime
        .connection_native_adapter(&id)
        .map_err(|_| unavailable())?;
    if let Some(reason) = batch.interruption() {
        return Ok(reason);
    }
    if plan.expected_revision() != job.frozen_scope().1
        || plan.scope().connection_generation != job.origin().generation()
    {
        return Ok(Disposition::Superseded);
    }
    if !plan.changes_resources()
        || !Arc::ptr_eq(&physical.request_scope(0).origin, &plan.scope().origin)
    {
        return Ok(Disposition::Refused);
    }
    let store = &runtime.media.store;
    let stop = runtime.stop.child_token();
    let domain = Arc::new(());
    let operation = job.operation().to_owned();
    let selected = batch.selection(&operation)?;
    let (armed, descriptor) = {
        let source = Arc::new(store.read_runtime_codec(&job)?);
        if source.stream_revision() != plan.expected_revision() {
            return Ok(Disposition::Superseded);
        }
        let grant = runtime
            .media
            .codec_grant(
                domain.clone(),
                entry.clone(),
                plan.scope(),
                source.clone(),
                &plan,
                operation.clone(),
                stop.child_token(),
            )
            .map_err(|_| Error::forbidden())?;
        let descriptor = grant.descriptor().map_err(|_| Error::forbidden())?;
        let (prepared, slot) = store.prepare_runtime_codec(&job, &source)?;
        if let Some(reason) = batch.interruption() {
            return Ok(reason);
        }
        let mut armed = runtime
            .start_codec_control(prepared, slot, &source, stop.clone())
            .await?;
        let dispatch = {
            let _guard = batch.boundary.lock().await;
            let permitted = batch.available()
                && grant.current()
                && job.current()
                && armed
                    .open
                    .bind_codec_selection(&operation, selected)
                    .is_ok()
                && armed
                    .committing(runtime, ControlEffect::PrepareParameters)
                    .is_ok();
            if permitted {
                batch.issued(runtime);
            }
            permitted
        };
        if !dispatch {
            let blocked = batch.interruption().unwrap_or(Disposition::Refused);
            let reason = if blocked == Disposition::Cancelled {
                OfferOutcome::Cancelled
            } else {
                armed.refused()
            };
            armed.fail(runtime, reason).await?;
            return Ok(blocked);
        }
        (armed, descriptor)
    };
    let policy = Arc::new(Current {
        runtime: Arc::downgrade(runtime),
        domain,
        entry: entry.clone(),
        job,
        descriptor,
        stop,
    });
    let result = tokio::select! {
        outcome=native.execute_native_session_codecs(&id,plan,operation.clone(),policy)=>Some(outcome),
        _=runtime.stop.cancelled()=>None,
        _=tokio::time::sleep_until(armed.deadline().min(batch.deadline()))=>None,
    };
    let outcome = match result {
        Some(Ok(outcome)) if outcome.resources_changed() && outcome.operation() == operation => {
            outcome
        }
        failure => {
            if let Some(Err(error)) = failure {
                if let Ok(pending) = armed.open.codec_refused(store.clone(), &operation, &error) {
                    return Ok(match armed.finish(runtime, pending).await {
                        Ok(reply)
                            if reply.record.state
                                == connect_protocol::transitions::OperationState::Failed =>
                        {
                            Disposition::Refused
                        }
                        _ => Disposition::Unknown,
                    });
                }
            }
            let _ = armed.fail(runtime, OfferOutcome::Unknown).await;
            return Ok(Disposition::Unknown);
        }
    };
    let observed =
        crate::canonical_native_streams::codec_bindings(outcome.bindings()).and_then(|bindings| {
            let receipt = CodecObservation {
                connection_id: entry.origin.connection_id().into(),
                stream_revision: outcome.revision(),
                resources_changed: true,
                codec_bindings: bindings,
            };
            armed.open.codecs(store.clone(), &armed.prepared, &receipt)
        });
    let Ok(pending) = observed else {
        let _ = armed.fail(runtime, OfferOutcome::Unknown).await;
        return Ok(Disposition::Unknown);
    };
    let Ok(reply) = armed.finish(runtime, pending).await else {
        return Ok(Disposition::Unknown);
    };
    let Ok(confirmed) = batch.confirmed(runtime.durable.ids(), &operation, reply.record) else {
        return Ok(Disposition::Unknown);
    };
    entry.remember_bindings(outcome.bindings());
    runtime.refresh_native_quic_routes(&id);
    Ok(confirmed)
}
