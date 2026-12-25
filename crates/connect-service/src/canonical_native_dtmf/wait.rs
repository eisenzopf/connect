//! Only a contended lock can authorize another attempt at the original
//! metadata. A failed statement has no guaranteed wake and may have committed.
//! Neither a timer nor a new Store commit is evidence that an IO may be retried.
use connect_protocol::Result;
use connect_store::NativeRecoveryWait;
use rvoip_core::{
    dtmf::DtmfWriteError,
    orchestrator::participant_control::ParticipantControlError,
    staged_streams::{metadata_release, StreamControlError},
};
use std::time::Duration;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(crate) fn expiry(seconds: i64) -> Instant {
    let remaining = chrono::DateTime::from_timestamp(seconds, 0)
        .and_then(|end| (end - chrono::Utc::now()).to_std().ok())
        .unwrap_or(Duration::ZERO);
    Instant::now()
        .checked_add(remaining)
        .unwrap_or_else(Instant::now)
}

pub(crate) async fn released(
    wake: &mut NativeRecoveryWait,
    stop: &CancellationToken,
    deadline: Instant,
) -> bool {
    wake.blocked() && before_deadline(wake.released(), stop, deadline).await
}

async fn before_deadline(
    release: impl std::future::Future<Output = ()>,
    stop: &CancellationToken,
    deadline: Instant,
) -> bool {
    if stop.is_cancelled() || Instant::now() >= deadline {
        return false;
    }
    tokio::select! {
        biased;
        _ = stop.cancelled() => false,
        _ = tokio::time::sleep_until(deadline) => false,
        _ = release => !stop.is_cancelled() && Instant::now() < deadline,
    }
}

/// Record a captured fact even if shutdown races the end of the physical
/// write. Only wait while the original attempt remains in local custody.
/// A failed append leaves its durable reservation for uncertainty recovery.
pub(crate) async fn record<T>(
    stop: &CancellationToken,
    expires_at: i64,
    mut capture: impl FnMut(&mut NativeRecoveryWait) -> Result<T>,
) -> Result<T> {
    let deadline = expiry(expires_at);
    loop {
        let mut wake = NativeRecoveryWait::default();
        let result = capture(&mut wake);
        if !result.as_ref().is_err_and(|e| e.code == "authority-busy")
            || !released(&mut wake, stop, deadline).await
        {
            return result;
        }
    }
}

/// Only look up metadata for the already sealed observation. Core reports
/// both lost readiness and a contended try-lock as NotReady. Only the
/// latter records the exact release event that permits another lookup.
/// The physical route, attempt append and write are outside this loop.
pub(crate) async fn metadata<T>(
    stop: &CancellationToken,
    physical: &CancellationToken,
    deadline: Instant,
    mut lookup: impl FnMut() -> std::result::Result<T, DtmfWriteError>,
) -> std::result::Result<T, DtmfWriteError> {
    loop {
        if stop.is_cancelled() || physical.is_cancelled() {
            return Err(DtmfWriteError::Refused);
        }
        if Instant::now() >= deadline {
            return Err(DtmfWriteError::DeadlineBeforeWrite);
        }
        let (result, refused) = metadata_release::recording(&mut lookup);
        if !matches!(result, Err(DtmfWriteError::NotReady)) || refused.is_empty() {
            return result;
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(DtmfWriteError::Refused),
            _ = physical.cancelled() => return Err(DtmfWriteError::Refused),
            _ = tokio::time::sleep_until(deadline) => return Err(DtmfWriteError::DeadlineBeforeWrite),
            _ = refused.released() => {}
        }
    }
}

/// Core reports a contended try-lock on the audience as not ready. Any
/// other refusal is final.
pub(crate) fn audience_refused(error: ParticipantControlError) -> DtmfWriteError {
    match error {
        ParticipantControlError::Media(
            StreamControlError::NotReady | StreamControlError::MetadataBusy,
        ) => DtmfWriteError::NotReady,
        _ => DtmfWriteError::Refused,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn dtmf_wait_requires_release_before_the_original_deadline_or_shutdown() {
        let stop = CancellationToken::new();
        let deadline = Instant::now() + Duration::from_secs(4);
        assert!(before_deadline(std::future::ready(()), &stop, deadline).await);
        assert!(!before_deadline(std::future::pending(), &stop, deadline).await);
        assert!(Instant::now() >= deadline);
        assert!(!before_deadline(std::future::ready(()), &stop, deadline).await);
        let next = Instant::now() + Duration::from_secs(4);
        stop.cancel();
        assert!(!before_deadline(std::future::ready(()), &stop, next).await);
        assert!(Instant::now() < next);
    }

    #[tokio::test(start_paused = true)]
    async fn dtmf_recording_attempts_once_on_shutdown_and_never_retries_an_ambiguous_write() {
        let stop = CancellationToken::new();
        let expires = chrono::Utc::now().timestamp() + 30;
        let started = Instant::now();
        let mut calls = 0;
        for failure in [
            connect_protocol::Error::storage(),
            connect_protocol::Error::new("authority-busy", "no release armed"),
            connect_protocol::Error::forbidden(),
        ] {
            let result: Result<()> = record(&stop, expires, |_| {
                calls += 1;
                Err(failure.clone())
            })
            .await;
            assert_eq!(result, Err(failure));
        }
        stop.cancel();
        record(&stop, expires, |_| {
            calls += 1;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(calls, 4);
        assert_eq!(Instant::now(), started);
    }

    #[test]
    fn dtmf_workers_have_no_periodic_or_shared_polling_fallback() {
        for source in [
            include_str!("../canonical_native_dtmf.rs"),
            include_str!("gateways.rs"),
            include_str!("../canonical_received_dtmf.rs"),
        ] {
            for forbidden in ["sleep(", "interval(", ".native_preflight(", ".settle("] {
                assert!(
                    !source.contains(forbidden),
                    "DTMF polling fallback {forbidden}"
                );
            }
            // Receipt settlement outlives cancellation of the media lease.
            // Native, received and SIP writers all use the same per-target
            // release path. Only batch admission uses wait::record.
            assert!(source.contains("settle(move |wake|"));
            assert!(
                source.contains("_outcome_waiting(") || source.contains("_disposition_waiting(")
            );
            assert!(source.contains("wait::released("));
        }
    }
}
