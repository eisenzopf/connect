//! Policy acceptance does not assert that a device applied the change.
//! Reserve each physical child on its offer's journal slot before exposure.
//! Only a confirmed local setter may publish new bindings or a revision.
use super::*;
use connect_protocol::native_streams::CodecObservation;
use connect_session_runtime::connection::{ControlEffect, OfferOutcome};
use connect_store::RuntimeCodecTarget;
use rvoip_uctp::v2::native_session_codecs::NativeSessionCodecActivation;
use std::sync::OnceLock;
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::Instant;

use super::aggregate::{Batch, Disposition};

/// Both directions of a selected route depend on the other endpoint's
/// physical port. Concurrent setters can each capture the incumbent and
/// retire it underneath the other's install. Keep the peer exchanges
/// independent, then take one turn for the fresh read and local setter.
/// The adapter owns this turn only until it returns its binding witness.
struct Activation {
    turns: Arc<Mutex<()>>,
    held: OnceLock<OwnedMutexGuard<()>>,
}

impl Activation {
    fn new(turns: Arc<Mutex<()>>) -> Self {
        Self {
            turns,
            held: OnceLock::new(),
        }
    }

    async fn enter(
        &self,
        stop: &CancellationToken,
        deadline: Instant,
        current: impl Fn() -> bool,
    ) -> Result<(), DispatchError> {
        if self.held.get().is_some() || !current() {
            return Err(DispatchError::Closed);
        }
        let turn = tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(DispatchError::Closed),
            _ = tokio::time::sleep_until(deadline) => return Err(DispatchError::Closed),
            turn = self.turns.clone().lock_owned() => turn,
        };
        if stop.is_cancelled() || Instant::now() >= deadline || !current() {
            return Err(DispatchError::Closed);
        }
        self.held.set(turn).map_err(|_| DispatchError::Closed)
    }
}

/// Transfer the original live reader to the adapter once. Dropping the
/// staged invocation releases it before the parameter exchange. No alias
/// stays here while the adapter waits for the authenticated peer answer.
struct Admission(std::sync::Mutex<Option<AuthorityLease>>);

impl Admission {
    fn new(lease: AuthorityLease) -> Self {
        Self(std::sync::Mutex::new(Some(lease)))
    }

    fn take(
        &self,
        matches: impl FnOnce(&AuthorityLease) -> Result<bool, DispatchError>,
    ) -> Result<AuthorityLease, DispatchError> {
        let lease = self
            .0
            .try_lock()
            .map_err(|_| DispatchError::Authority)?
            .take()
            .ok_or(DispatchError::Authority)?;
        if !lease.current() || !matches(&lease)? {
            return Err(DispatchError::Authority);
        }
        Ok(lease)
    }
}

/// One adapter invocation, bound to the frozen peer and the independently
/// authorized manager policy. Resource preparation never borrows a reader
/// across its wait and activation cannot submit another operation.
struct Current {
    runtime: crate::back_reference::BackRef<Runtime>,
    domain: Arc<()>,
    entry: Arc<Connection>,
    job: RuntimeCodecTarget,
    descriptor: serde_json::Value,
    stop: CancellationToken,
    admission: Admission,
    activation: Activation,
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
        self.admission.take(|lease| {
            let grant = lease
                .authority::<Arc<Grant>>()
                .ok_or(DispatchError::Authority)?;
            let admitted = grant.media();
            let peer = admitted.remote_capabilities();
            let requested = plan.media().remote_capabilities();
            Ok(operation == self.job.operation()
                && operation == grant.operation
                && !self.stop.is_cancelled()
                && self.job.current()
                && Arc::ptr_eq(&grant.domain, &self.domain)
                && Arc::ptr_eq(&grant.connection, &self.entry)
                && grant.source.codec().is_ok()
                && grant.matches(scope)
                && grant.matches(plan.scope())
                && grant.resources
                && plan.changes_resources()
                && admitted.selected() == plan.media().selected()
                && admitted.rejected() == plan.media().rejected()
                && peer.send == requested.send
                && peer.receive == requested.receive
                && peer.max_streams == requested.max_streams
                && peer.renegotiation == requested.renegotiation
                && grant.descriptor()? == self.descriptor)
        })
    }

    async fn authorize_codec_activation(
        &self,
        original: &NativeSessionCodecActivation,
    ) -> Result<AuthorityLease, DispatchError> {
        self.activation
            .enter(&self.stop, original.deadline(), || {
                original.current() && self.job.current()
            })
            .await?;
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
    turns: Arc<Mutex<()>>,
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
    let (armed, descriptor, admission) = {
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
            drop(grant);
            drop(source);
            let blocked = batch.interruption().unwrap_or(Disposition::Refused);
            let reason = if blocked == Disposition::Cancelled {
                OfferOutcome::Cancelled
            } else {
                armed.refused()
            };
            armed.fail(runtime, reason).await?;
            return Ok(blocked);
        }
        (
            armed,
            descriptor,
            Admission::new(canonical_media::reconciliation::lease(grant)),
        )
    };
    let policy = Arc::new(Current {
        runtime: Arc::downgrade(runtime).into(),
        domain,
        entry: entry.clone(),
        job,
        descriptor,
        stop,
        admission,
        activation: Activation::new(turns),
    });
    let result = tokio::select! {
        outcome=native.execute_native_session_codecs(&id,plan,operation.clone(),policy.clone())=>Some(outcome),
        _=runtime.stop.cancelled()=>None,
        _=tokio::time::sleep_until(armed.deadline().min(batch.deadline()))=>None,
    };
    // Release the physical turn before either outcome is journalled.
    drop(policy);
    let outcome = match result {
        Some(Ok(outcome)) if outcome.resources_changed() && outcome.operation() == operation => {
            outcome
        }
        failure => {
            if let Some(Err(error)) = failure {
                tracing::debug!(effect_possible=error.effect_possible, failure=?error.error, "Live Session codec adapter returned without a binding witness");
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
        tracing::debug!("Live Session codec bindings failed observation validation");
        let _ = armed.fail(runtime, OfferOutcome::Unknown).await;
        return Ok(Disposition::Unknown);
    };
    let Ok(reply) = armed.finish(runtime, pending).await else {
        tracing::debug!("Live Session codec child receipt could not be confirmed");
        return Ok(Disposition::Unknown);
    };
    let Ok(confirmed) = batch.confirmed(runtime.durable.ids(), &operation, reply.record) else {
        return Ok(Disposition::Unknown);
    };
    entry.remember_bindings(outcome.bindings());
    runtime.refresh_native_quic_routes(&id);
    Ok(confirmed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn codec_admission_moves_one_live_reader_to_staging_and_releases_before_exchange() {
        let reader = Arc::new(());
        let held = Arc::downgrade(&reader);
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let until = Instant::now() + std::time::Duration::from_secs(2);
        let admission = Admission::new(AuthorityLease::checking(reader, until, move || {
            !cancelled.is_cancelled()
        }));
        let staged = admission
            .take(|lease| {
                Ok(lease
                    .authority::<Arc<()>>()
                    .is_some_and(|r| Weak::ptr_eq(&Arc::downgrade(r), &held)))
            })
            .unwrap();
        assert!(admission.take(|_| Ok(true)).is_err());
        assert_eq!(staged.deadline(), Some(until));
        assert_eq!(held.strong_count(), 1);
        stop.cancel();
        assert!(!staged.current());
        drop(staged);
        assert!(held.upgrade().is_none());
        assert!(admission.take(|_| Ok(true)).is_err());
    }

    #[test]
    fn stale_or_mismatched_codec_admission_cannot_be_reused_for_another_call() {
        let until = Instant::now() + std::time::Duration::from_secs(2);
        for (deadline, current, expected) in [
            (Instant::now(), true, "A"),
            (until, false, "A"),
            (until, true, "B"),
        ] {
            let admission =
                Admission::new(AuthorityLease::checking("A", deadline, move || current));
            assert!(admission
                .take(|lease| Ok(lease.authority::<&str>().copied() == Some(expected)))
                .is_err());
            assert!(admission.take(|_| Ok(true)).is_err());
        }
    }

    #[tokio::test]
    async fn confirmed_codec_peers_serialize_activation_without_blocking_other_batches() {
        let turns = Arc::new(Mutex::new(()));
        let first = Activation::new(turns.clone());
        let second = Activation::new(turns.clone());
        let stop = CancellationToken::new();
        let deadline = Instant::now() + std::time::Duration::from_secs(2);
        first.enter(&stop, deadline, || true).await.unwrap();
        let pending = second.enter(&stop, deadline, || true);
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("peer could retire a port during route preparation"),
            _ = std::future::ready(()) => {}
        }
        // An unrelated Session proceeds while this pair is in flight.
        Activation::new(Arc::new(Mutex::new(())))
            .enter(&stop, deadline, || true)
            .await
            .unwrap();
        drop(first);
        pending.await.unwrap();
        assert!(turns.try_lock().is_err());
        assert!(second.enter(&stop, deadline, || true).await.is_err());
    }

    #[tokio::test]
    async fn queued_codec_activation_honors_withdrawal_stop_and_original_cutoff() {
        let turns = Arc::new(Mutex::new(()));
        let first = turns.lock().await;
        let peer = Activation::new(turns.clone());
        let stop = CancellationToken::new();
        let deadline = Instant::now() + std::time::Duration::from_secs(2);
        let current = AtomicBool::new(true);
        let pending = peer.enter(&stop, deadline, || current.load(Ordering::Acquire));
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("entered an occupied route turn"),
            _ = std::future::ready(()) => {}
        }
        current.store(false, Ordering::Release);
        drop(first);
        assert!(pending.await.is_err());
        assert!(peer.enter(&stop, Instant::now(), || true).await.is_err());
        let first = turns.try_lock().unwrap();
        let pending = peer.enter(&stop, deadline, || true);
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("entered an occupied route turn"),
            _ = std::future::ready(()) => {}
        }
        stop.cancel();
        assert!(pending.await.is_err());
        drop(first);
        assert!(turns.try_lock().is_ok());
    }
}
