//! Observe current authority during activation without resubmitting signaling.
use super::OriginationOutcome;
use connect_store::{SipLegJob, Store};
use std::{future::Future, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);

/// Cancellation owns connection cleanup. A failed or stalled cleanup cannot
/// manufacture a cancelled remote outcome. Dropping activation also releases
/// the rvoip preparation's supervisor-owned cleanup path.
pub(super) async fn wait<F, T, E, C, CF>(
    activation: F,
    store: Arc<Store>,
    job: SipLegJob,
    stopping: CancellationToken,
    cleanup: C,
) -> anyhow::Result<OriginationOutcome>
where
    F: Future<Output = Result<T, E>>,
    E: Into<anyhow::Error>,
    C: FnOnce() -> CF,
    CF: Future<Output = rvoip_core::Result<()>>,
{
    // The observer registers before reading the current deadline. If the
    // observer fails, cleanup still owns the possibly submitted INVITE.
    // Keep the preparation alive through explicit cleanup. Dropping the
    // future early also starts the supervisor's fallback cleanup.
    tokio::pin!(activation);
    let authority = tokio::select! {
        biased;
        _ = stopping.cancelled() => Ok(()),
        observed = store.wait_for_sip_activation(&job, &mut activation) => match observed {
            Ok(Some(result)) => {
                result.map_err(Into::into)?;
                return Ok(OriginationOutcome::Active);
            }
            Ok(None) => Ok(()),
            Err(error) => Err(error),
        },
    };
    let outcome = match tokio::time::timeout(CLEANUP_TIMEOUT, cleanup()).await {
        Ok(Ok(())) => OriginationOutcome::Cancelled,
        _ => OriginationOutcome::CleanupUncertain,
    };
    authority?;
    Ok(outcome)
}
