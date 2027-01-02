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

pub(crate) async fn before_deadline(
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

/// Read what one tone needs before anything of it is recorded. A key press
/// meets other work at the Store and in Core all the time; the lock that
/// refused is free again within moments, so wait for exactly that release.
/// Every other refusal, and one that names no holder, is final.
pub(crate) async fn read<T>(
    stops: [&CancellationToken; 2],
    deadline: Instant,
    mut lookup: impl FnMut() -> Result<T>,
) -> Result<T> {
    loop {
        if stops.iter().any(|stop| stop.is_cancelled()) || Instant::now() >= deadline {
            return Err(connect_protocol::Error::forbidden());
        }
        let ((result, mut store), metadata) =
            metadata_release::recording(|| connect_store::Store::contended_attempt(&mut lookup));
        let busy = match result {
            Err(e) if e.code == "authority-busy" && (store.blocked() || !metadata.is_empty()) => e,
            result => return result,
        };
        tokio::select! {
            biased;
            _ = stops[0].cancelled() => return Err(connect_protocol::Error::forbidden()),
            _ = stops[1].cancelled() => return Err(connect_protocol::Error::forbidden()),
            _ = tokio::time::sleep_until(deadline) => return Err(busy),
            _ = store.released(), if store.blocked() => {}
            _ = metadata.released(), if !metadata.is_empty() => {}
        }
    }
}

/// Wait until the locks that refused a source capture are free. `false` when
/// none was named, and when the tone may not be tried again.
pub(crate) async fn freed(
    stops: [&CancellationToken; 2],
    deadline: Instant,
    refused: metadata_release::Refused,
) -> bool {
    if refused.is_empty() {
        return false;
    }
    tokio::select! {
        biased;
        _ = stops[0].cancelled() => false,
        _ = stops[1].cancelled() => false,
        _ = tokio::time::sleep_until(deadline) => false,
        _ = refused.released() => Instant::now() < deadline,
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

    #[tokio::test(start_paused = true)]
    async fn a_tone_reads_again_only_after_the_lock_that_refused_it_is_released() {
        let busy = || connect_protocol::Error::new("authority-busy", "held");
        let [stop, caller] = [CancellationToken::new(), CancellationToken::new()];
        let lock = metadata_release::ReleaseMutex::new(());
        let calls = std::cell::Cell::new(0);
        let lookup = || {
            calls.set(calls.get() + 1);
            lock.try_lock().map(drop).map_err(|_| busy())
        };
        let within = |ms| Instant::now() + Duration::from_millis(ms);

        let held = lock.lock().unwrap();
        let waiting = read([&stop, &caller], within(2000), lookup);
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(900), &mut waiting)
                .await
                .is_err()
        );
        assert_eq!(calls.get(), 1, "no timer asks again");
        drop(held);
        assert_eq!(waiting.await, Ok(()));
        assert_eq!(calls.get(), 2);

        // Still held at the deadline, or given up by the caller.
        let held = lock.lock().unwrap();
        assert_eq!(
            read([&stop, &caller], within(50), lookup).await,
            Err(busy())
        );
        let waiting = read([&stop, &caller], within(2000), lookup);
        tokio::pin!(waiting);
        assert!(tokio::time::timeout(Duration::from_millis(5), &mut waiting)
            .await
            .is_err());
        caller.cancel();
        assert_eq!(waiting.await, Err(connect_protocol::Error::forbidden()));
        drop(held);

        // A final refusal, and a busy one that names nobody to wait for.
        let caller = CancellationToken::new();
        for refusal in [connect_protocol::Error::forbidden(), busy()] {
            let started = Instant::now();
            let mut calls = 0;
            let result: Result<()> = read([&stop, &caller], within(2000), || {
                calls += 1;
                Err(refusal.clone())
            })
            .await;
            assert_eq!((result, calls), (Err(refusal), 1));
            assert_eq!(Instant::now(), started);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_source_is_captured_again_only_after_the_refusing_lock_is_released() {
        let [stop, caller] = [CancellationToken::new(), CancellationToken::new()];
        let lock = metadata_release::ReleaseMutex::new(());
        let refusal = || metadata_release::recording(|| lock.try_lock().is_ok());
        let within = |ms| Instant::now() + Duration::from_millis(ms);

        let held = lock.lock().unwrap();
        let (taken, refused) = refusal();
        assert!(!taken);
        let waiting = freed([&stop, &caller], within(250), refused);
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut waiting)
                .await
                .is_err()
        );
        drop(held);
        assert!(waiting.await);

        // Still held at the limit, given up by the caller, or nobody to wait for.
        let held = lock.lock().unwrap();
        let until = within(250);
        assert!(!freed([&stop, &caller], until, refusal().1).await);
        assert!(Instant::now() >= until);
        caller.cancel();
        let started = Instant::now();
        assert!(!freed([&stop, &caller], within(250), refusal().1).await);
        drop(held);
        let (taken, nobody) = refusal();
        assert!(taken);
        assert!(!freed([&stop, &CancellationToken::new()], within(250), nobody).await);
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
