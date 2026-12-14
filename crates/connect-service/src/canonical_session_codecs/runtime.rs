//! Policy acceptance does not assert that a device applied the change.
//! Reserve each physical child on its offer's journal slot before exposure.
//! Only a confirmed local setter may publish new bindings or a revision.
use super::*;
use connect_protocol::native_streams::CodecObservation;
use connect_session_runtime::connection::{ControlEffect, OfferOutcome};
use connect_store::{RuntimeCodecTarget, RuntimeSessionAdmission};
use rvoip_uctp::v2::native_session_codecs::NativeSessionCodecActivation;

impl Runtime {
    /// Called for a newly committed decision only. The original reader
    /// survives just long enough to name the physical owners and is never
    /// retained over negotiation.
    pub(crate) fn issue_codec_jobs(self: &Arc<Self>, admission: Arc<RuntimeSessionAdmission>) {
        let runtime = self.clone();
        let scheduled = self.spawn_native_control(async move {
            let targets = runtime.media.store.runtime_codec_targets(&admission);
            drop(admission);
            let mut targets = match targets {
                Ok(targets) => targets.into_iter(),
                Err(error) => {
                    tracing::warn!(code=%error.code, "Committed codec policy has no current target grant");
                    return;
                }
            };
            // The worker already owns a bounded slot. Apply one target here
            // so one caller and one target fit even at the smallest capacity.
            let Some(first) = targets.next() else { return };
            for job in targets {
                let owner = runtime.clone();
                let scheduled = runtime.spawn_native_control(async move {
                    apply_target(&owner, job).await;
                });
                if let Err(error) = scheduled {
                    tracing::warn!(code=%error.code, "Session codec target was not dispatched");
                }
            }
            apply_target(&runtime, first).await;
        });
        if let Err(error) = scheduled {
            tracing::warn!(code=%error.code, "Session codec work was not admitted");
        }
    }
}

async fn apply_target(runtime: &Arc<Runtime>, job: RuntimeCodecTarget) {
    if let Err(error) = apply(runtime, job).await {
        tracing::warn!(code=%error.code, "Session codec adapter did not confirm the change");
    }
}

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

async fn apply(runtime: &Arc<Runtime>, job: RuntimeCodecTarget) -> connect_protocol::Result<()> {
    let physical = runtime
        .codec_origins
        .get(job.origin().connection_id())
        .ok_or_else(Error::forbidden)?;
    if !job.current() || !physical.current() {
        return Err(Error::forbidden());
    }
    let id = physical.request_scope(0).origin.media.connection.clone();
    let entry = runtime.media.entry(&id).map_err(|_| Error::forbidden())?;
    if !Arc::ptr_eq(&entry.origin, job.origin()) {
        return Err(Error::forbidden());
    }
    let native = runtime
        .connection_native_adapter(&id)
        .map_err(|_| Error::forbidden())?;
    let plan = native
        .plan_native_session_codecs(&id, &physical, job.preferences())
        .map_err(|_| Error::forbidden())?;
    // A plan with no changed resources needs neither a setter nor a
    // connection.update receipt. Policy alone never advances the stream.
    if !plan.changes_resources() {
        return Ok(());
    }
    let store = &runtime.media.store;
    let stop = runtime.stop.child_token();
    let domain = Arc::new(());
    let operation = job.operation().to_owned();
    let (armed, descriptor) = {
        let source = Arc::new(store.read_runtime_codec(&job)?);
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
        let mut armed = runtime
            .start_codec_control(prepared, slot, &source, stop.clone())
            .await?;
        if !grant.current()
            || !job.current()
            || armed
                .committing(runtime, ControlEffect::PrepareParameters)
                .is_err()
        {
            let reason = armed.refused();
            armed.fail(runtime, reason).await?;
            return Err(Error::forbidden());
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
        _=tokio::time::sleep_until(armed.deadline())=>None,
    };
    let outcome = match result {
        Some(Ok(outcome)) if outcome.resources_changed() && outcome.operation() == operation => {
            outcome
        }
        failure => {
            let status = if matches!(failure,Some(Err(ref e)) if !e.effect_possible) {
                OfferOutcome::Refused
            } else {
                OfferOutcome::Unknown
            };
            armed.fail(runtime, status).await?;
            return Err(Error::forbidden());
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
        armed.fail(runtime, OfferOutcome::Unknown).await?;
        return Err(Error::storage());
    };
    armed.finish(runtime, pending).await?;
    entry.remember_bindings(outcome.bindings());
    runtime.refresh_native_quic_routes(&id);
    Ok(())
}
