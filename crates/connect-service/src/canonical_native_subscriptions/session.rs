//! The journal worker owns the reservation across policy cancellation.
//! Before exposure a dropped ticket proves no invocation took place. After
//! exposure a missing observation is uncertain and cannot authorize retry.
use super::*;
#[cfg(test)]
mod tests;
use crate::{
    canonical_native_streams::control::Armed, canonical_reconciliation_delivery::Listener,
};
use connect_protocol::native_streams::{CodecBinding, Command, SelectionObservation};
use connect_session_runtime::connection::OfferOutcome;
use tokio::sync::oneshot;

use crate::session_runtime::offer_journal::Confirmation;

pub(super) struct Observer {
    tx: oneshot::Sender<Report>,
    pub(super) answer: Option<Confirmation>,
}
pub(super) enum Report {
    NotExposed,
    Observed(Arc<Recording>, Option<Vec<CodecBinding>>),
}

pub(super) struct Ticket(Option<Observer>);

impl Ticket {
    pub(super) fn expose(mut self) -> Result<Observer, DispatchError> {
        self.0
            .take()
            .filter(|observer| !observer.tx.is_closed())
            .ok_or(DispatchError::Closed)
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.tx.send(Report::NotExposed);
        }
    }
}

pub(super) fn capture(
    observer: Observer,
    recording: Arc<Recording>,
    bindings: Option<Vec<CodecBinding>>,
) -> Result<(), DispatchError> {
    observer
        .tx
        .send(Report::Observed(recording, bindings))
        .map_err(|_| DispatchError::SubmissionUnknown)
}

impl Policy {
    pub(super) async fn reserve(
        &self,
        runtime: &Arc<Runtime>,
        grant: Arc<Grant>,
        stop: CancellationToken,
    ) -> Result<Ticket, DispatchError> {
        let (tx, rx) = oneshot::channel();
        let host = runtime.clone();
        let listener = self.listener.clone();
        runtime
            .spawn_native_control(async move {
                let (armed, answer) = match prepare(&host, grant, stop).await {
                    Ok(armed) => armed,
                    Err(error) => {
                        let _ = tx.send(Err(error));
                        return;
                    }
                };
                let (sender, outcome) = oneshot::channel();
                let observer = Observer { tx: sender, answer };
                // If the original waiter is gone, dropping the undeliverable
                // ticket signals a definite pre-adapter refusal to the worker.
                let _ = tx.send(Ok(Ticket(Some(observer))));
                let report = tokio::select! {
                    biased;
                    observed = outcome => observed.ok(),
                    _ = host.stop.cancelled() => {
                        armed.stop.cancel();
                        None
                    },
                };
                if let Err(error) = record(&host, armed, &listener, report).await {
                    host.retirement_failed.store(true, Ordering::Release);
                    tracing::error!(code=%error.code, "Session reoffer journal settlement failed");
                }
            })
            .map_err(|_| DispatchError::Capacity)?;
        rx.await.map_err(|_| DispatchError::Closed)?
    }
}

async fn prepare(
    runtime: &Runtime,
    grant: Arc<Grant>,
    stop: CancellationToken,
) -> Result<(Armed, Option<Confirmation>), DispatchError> {
    let source = grant.source.subscription()?;
    let (plan, slot) = runtime
        .media
        .store
        .prepare_session_reconciliation(
            &grant.connection.origin,
            source,
            &grant.operation,
            grant.descriptor()?,
        )
        .map_err(deferred)?;
    let mut armed = runtime
        .start_reconciliation(plan, slot, source, stop)
        .await
        .map_err(deferred)?;
    if grant.current() {
        if let Ok(answer) = armed.dispatch_reconciliation(runtime, source) {
            return Ok((armed, answer));
        }
    }
    let outcome = armed.refused();
    armed.fail(runtime, outcome).await.map_err(deferred)?;
    Err(DispatchError::Authority)
}

fn deferred(error: connect_protocol::Error) -> DispatchError {
    match error.code.as_str() {
        "storage-unavailable" | "authority-busy" => DispatchError::StorageUnavailable,
        "busy" | "capacity" => DispatchError::Capacity,
        _ => DispatchError::Authority,
    }
}

async fn record(
    runtime: &Runtime,
    armed: Armed,
    listener: &Arc<Listener>,
    report: Option<Report>,
) -> connect_protocol::Result<()> {
    let (recording, bindings) = match report {
        Some(Report::Observed(recording, bindings)) => (recording, bindings),
        missing => {
            let status = if missing.is_some() {
                OfferOutcome::Refused
            } else {
                OfferOutcome::Unknown
            };
            armed.fail(runtime, status).await?;
            return Ok(());
        }
    };
    let reply = match recording.captured {
        Captured::Success(..) if bindings.is_none() => {
            // The effect happened but cannot be described completely.
            armed.fail(runtime, OfferOutcome::Unknown).await?;
            return Ok(());
        }
        Captured::Success(revision, resources_changed) => {
            let plan = &armed.prepared;
            let observed = SelectionObservation {
                connection_id: plan.origin().connection_id().into(),
                command_type: Command::Reconcile,
                connection_generation: plan.origin().generation(),
                expected_revision: plan.stream_revision(),
                stream_revision: revision,
                resources_changed,
                stream_bindings: bindings,
            };
            let id = ConnectionId::from_string(plan.origin().runtime_connection_id());
            if plan.intent().payload["plan"]["resources_changed"] != resources_changed {
                armed.fail(runtime, OfferOutcome::Unknown).await?;
                return Ok(());
            }
            let pending = match armed
                .open
                .selection(runtime.media.store.clone(), plan, &observed)
            {
                Ok(pending) => pending,
                Err(_) => {
                    armed.fail(runtime, OfferOutcome::Unknown).await?;
                    return Ok(());
                }
            };
            let reply = armed.finish(runtime, pending).await?;
            runtime.refresh_native_quic_routes(&id);
            reply
        }
        Captured::NoEffect(_) => armed.fail(runtime, OfferOutcome::Refused).await?,
        Captured::Unknown(_) => armed.fail(runtime, OfferOutcome::Unknown).await?,
    };
    recording.committed();
    listener.recorded(&reply.record);
    Ok(())
}
