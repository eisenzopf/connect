//! Durable outbound SIP worker for accepted Connect Sessions.

use crate::media_lifecycle::MediaRegistrar;
use connect_service::StoreSessionBindingResolver;
use connect_store::{SipLegAction, Store};
use rvoip_core::{
    adapter::{EndReason, OriginateRequest},
    capability::CapabilityDescriptor,
    connection::{Direction, Transport},
    ids::{ConnectionId, ParticipantId},
    Orchestrator,
};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
mod activation;

pub(crate) struct Worker {
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
}

#[derive(Debug, PartialEq, Eq)]
enum OriginationOutcome {
    Active,
    Cancelled,
    CleanupUncertain,
}

impl Worker {
    pub(crate) fn start(
        store: Arc<Store>,
        readiness: Arc<connect_service::readiness::OperationalReadiness>,
        orchestrator: Arc<Orchestrator>,
        resolver: Arc<StoreSessionBindingResolver>,
        registrar: MediaRegistrar,
    ) -> anyhow::Result<Self> {
        store.recover_sip_legs()?;
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let task = crate::worker::spawn(readiness, "sip-outbound", stop.clone(), async move {
            loop {
                if cancelled.is_cancelled() {
                    return Ok(());
                }
                let claim_store = store.clone();
                let job = tokio::task::spawn_blocking(move || claim_store.claim_sip_leg_job())
                    .await
                    .map_err(|_| anyhow::anyhow!("SIP leg claim task failed"))??;
                let Some(job) = job else {
                    tokio::select! {
                        _ = cancelled.cancelled() => return Ok(()),
                        ready = store.sip_work_ready() => ready?,
                    }
                    continue;
                };
                match job.action {
                    SipLegAction::Start => {
                        let result: anyhow::Result<OriginationOutcome> = async {
                            let session = resolver
                                .project_credential(&job.credential_id, &job.leg.session_id)?;
                            let deadline = ring_deadline(store.clone(), job.clone()).await?;
                            let prepared = orchestrator
                                .prepare_outbound_connection(
                                    OriginateRequest::new(
                                        session,
                                        ParticipantId::from_string(job.actor_id.clone()),
                                        job.leg.destination.clone(),
                                        Direction::Outbound,
                                        CapabilityDescriptor::default(),
                                    )
                                    .with_transport(Transport::Sip)
                                    .with_context(
                                        connect_service::invite_expiry::ringing_until(deadline),
                                    ),
                                )
                                .await?;
                            let connection_id = prepared.connection_id().clone();
                            store.prepare_sip_leg(&job, connection_id.as_str())?;
                            registrar
                                .register_outbound(
                                    connection_id.clone(),
                                    job.credential_id.clone(),
                                    job.leg.session_id.clone(),
                                    job.leg.id.clone(),
                                )
                                .await?;
                            if !check_authority(store.clone(), job.clone()).await? {
                                return Ok(OriginationOutcome::Cancelled);
                            }
                            let outcome = activation::wait(
                                prepared.commit(),
                                store.clone(),
                                job.clone(),
                                cancelled.clone(),
                                || {
                                    orchestrator
                                        .end_connection(connection_id.clone(), EndReason::Cancelled)
                                },
                            )
                            .await?;
                            if outcome == OriginationOutcome::Active {
                                registrar.activate_outbound(connection_id).await?;
                            }
                            Ok(outcome)
                        }
                        .await;
                        let write_store = store.clone();
                        let write_job = job.clone();
                        tokio::task::spawn_blocking(move || {
                            finish_origination(&write_store, &write_job, result)
                        })
                        .await
                        .map_err(|_| connect_protocol::Error::storage())??;
                    }
                    SipLegAction::End => {
                        if !check_authority(store.clone(), job.clone()).await? {
                            continue;
                        }
                        let result = match job.leg.connection_id.as_deref() {
                            Some(id) => {
                                orchestrator
                                    .end_connection(
                                        ConnectionId::from_string(id),
                                        EndReason::Cancelled,
                                    )
                                    .await
                            }
                            None => Err(rvoip_core::RvoipError::InvalidState(
                                "active SIP leg has no connection",
                            )),
                        };
                        let write_store = store.clone();
                        tokio::task::spawn_blocking(move || {
                            write_store.finish_sip_leg_job(
                                &job,
                                if result.is_ok() { "ended" } else { "uncertain" },
                                Some(if result.is_ok() {
                                    "local-hangup"
                                } else {
                                    "sip-hangup-uncertain"
                                }),
                            )
                        })
                        .await
                        .map_err(|_| connect_protocol::Error::storage())??;
                    }
                }
            }
        });
        Ok(Self {
            stop,
            task: Some(task),
        })
    }

    pub(crate) async fn shutdown(mut self) -> anyhow::Result<()> {
        self.stop.cancel();
        crate::worker::drain(
            self.task.take().into_iter().collect(),
            Duration::from_secs(5),
        )
        .await
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

// Keep SQLite off the async executor, including after asynchronous preparation.
async fn check_authority(store: Arc<Store>, job: connect_store::SipLegJob) -> anyhow::Result<bool> {
    tokio::task::spawn_blocking(move || store.sip_dispatch_allowed(&job))
        .await
        .map_err(|_| connect_protocol::Error::storage())?
        .map_err(Into::into)
}

// A call that may no longer be placed has no time left. The admission check
// before commit records that refusal, so nothing is sent for it.
async fn ring_deadline(
    store: Arc<Store>,
    job: connect_store::SipLegJob,
) -> anyhow::Result<tokio::time::Instant> {
    let until = tokio::task::spawn_blocking(move || store.sip_deadline(&job))
        .await
        .map_err(|_| connect_protocol::Error::storage())??;
    let left = until.map_or(0, |until| {
        until
            .saturating_mul(1000)
            .saturating_sub(chrono::Utc::now().timestamp_millis())
            .max(0) as u64
    });
    let now = tokio::time::Instant::now();
    Ok(now
        .checked_add(Duration::from_millis(left))
        .unwrap_or(now + connect_store::ringing::LONGEST_RING))
}

// A resolver translates storage faults to its protocol-facing 503 error. Keep
// that distinction instead of acknowledging an origination rejection.
fn durable_failure(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<connect_protocol::Error>()
        .is_some_and(|e| matches!(e.code.as_str(), "storage-unavailable" | "capacity-exceeded"))
        || error
            .downcast_ref::<rvoip_uctp::state::ResourceBindingError>()
            .is_some_and(|e| e.code == 503)
}

fn finish_origination(
    store: &Store,
    job: &connect_store::SipLegJob,
    result: anyhow::Result<OriginationOutcome>,
) -> anyhow::Result<()> {
    let (state, reason) = match result {
        Ok(OriginationOutcome::Active) => ("active", None),
        Ok(OriginationOutcome::Cancelled) => ("cancelled", Some("local-cancel-before-answer")),
        Ok(OriginationOutcome::CleanupUncertain) => {
            ("uncertain", Some("sip-cancellation-uncertain"))
        }
        Err(error) if durable_failure(&error) => return Err(error),
        Err(_) => ("failed", Some("sip-origination-failed")),
    };
    store.finish_sip_leg_job(job, state, reason)?;
    Ok(())
}

#[cfg(test)]
mod tests;
