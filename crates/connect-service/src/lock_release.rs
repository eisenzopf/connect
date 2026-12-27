//! Retry a control call only after the exact metadata lock that refused it
//! was released. Nothing is timed: the recorded release is the event, and
//! the caller's deadline and cancellation bound the wait.
use rvoip_core::{
    orchestrator::participant_control::ParticipantControlError,
    staged_streams::{metadata_release, StreamControlError},
    stream_lifecycle::MediaTransitionError,
};
use std::future::Future;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Why a wait ended without a value.
#[derive(Debug)]
pub(crate) enum Stop {
    /// The call refused for a reason a release cannot change.
    Refused(ParticipantControlError),
    /// Busy, but no lock recorded a release to wait for.
    NoSignal,
    Deadline,
    Cancelled,
    /// The caller's own currency check refused before an attempt.
    Current(connect_protocol::Error),
}

pub(crate) enum Step<T> {
    Ready(T),
    Wait(metadata_release::Refused),
    Refuse(ParticipantControlError),
}

/// Core's endpoint preparation reports a held scene, registry, state, port
/// or slot lock as `Conflict` rather than `MetadataBusy`. That is a Core
/// defect; until a Core patch reports `MetadataBusy`, a `Conflict` counts
/// as busy only when the call recorded the lock that refused it.
pub(crate) fn held_lock_conflict(error: &ParticipantControlError) -> bool {
    matches!(
        error,
        ParticipantControlError::Media(StreamControlError::Model(MediaTransitionError::Conflict))
    )
}

/// No refusal other than `MetadataBusy` and `Backpressure` is waitable.
pub(crate) fn only_busy(_: &ParticipantControlError) -> bool {
    false
}

/// One attempt, recording every lock that refused it.
pub(crate) fn attempt<T>(
    held_lock: impl Fn(&ParticipantControlError) -> bool,
    call: impl FnOnce() -> Result<T, ParticipantControlError>,
) -> Step<T> {
    let (result, refused) = metadata_release::recording(call);
    match result {
        Ok(value) => Step::Ready(value),
        Err(ParticipantControlError::Media(
            StreamControlError::MetadataBusy | StreamControlError::Backpressure,
        )) => Step::Wait(refused),
        Err(error) if !refused.is_empty() && held_lock(&error) => Step::Wait(refused),
        Err(error) => Step::Refuse(error),
    }
}

/// Wait for one of `refused`'s locks to be released.
pub(crate) async fn released(
    refused: metadata_release::Refused,
    cancels: &[&CancellationToken],
    deadline: Option<Instant>,
) -> Result<(), Stop> {
    if refused.is_empty() {
        tracing::warn!(
            stage = "metadata-release",
            "Missing replacement release signal"
        );
        return Err(Stop::NoSignal);
    }
    let cancelled = async {
        let mut waits: Vec<_> = cancels.iter().map(|c| Box::pin(c.cancelled())).collect();
        std::future::poll_fn(|cx| {
            if waits.iter_mut().any(|w| w.as_mut().poll(cx).is_ready()) {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await
    };
    let expired = async {
        match deadline {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! { biased;
        _ = cancelled, if !cancels.is_empty() => Err(Stop::Cancelled),
        _ = expired => Err(Stop::Deadline),
        _ = refused.released() => Ok(()),
    }
}

/// Attempt until a value, a refusal, the deadline or cancellation.
pub(crate) async fn until_released<T>(
    cancels: &[&CancellationToken],
    deadline: Option<Instant>,
    mut current: impl FnMut() -> connect_protocol::Result<()>,
    held_lock: impl Fn(&ParticipantControlError) -> bool,
    mut call: impl FnMut() -> Result<T, ParticipantControlError>,
) -> Result<T, Stop> {
    loop {
        current().map_err(Stop::Current)?;
        match attempt(&held_lock, &mut call) {
            Step::Ready(value) => return Ok(value),
            Step::Refuse(error) => return Err(Stop::Refused(error)),
            Step::Wait(refused) => released(refused, cancels, deadline).await?,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metadata_release::ReleaseMutex;
    use std::{cell::RefCell, time::Duration};

    fn conflict() -> ParticipantControlError {
        ParticipantControlError::Media(StreamControlError::Model(MediaTransitionError::Conflict))
    }
    fn locked(lock: &ReleaseMutex<()>) -> Result<(), ParticipantControlError> {
        lock.try_lock().map(drop).map_err(|_| conflict())
    }
    /// A missing deadline arm would wait forever; bound the test, not the code.
    async fn bounded<T>(wait: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .expect("the wait ended by itself")
    }

    #[tokio::test]
    async fn a_busy_lock_released_in_time_succeeds() {
        let lock = ReleaseMutex::new(());
        let held = RefCell::new(Some(lock.lock().unwrap()));
        let mut attempts = 0;
        let cancel = CancellationToken::new();
        let result = bounded(until_released(
            &[&cancel],
            Some(Instant::now() + Duration::from_secs(30)),
            || Ok(()),
            held_lock_conflict,
            || {
                attempts += 1;
                let result = locked(&lock);
                // The holder lets go after this attempt recorded the lock.
                drop(held.borrow_mut().take());
                result
            },
        ))
        .await;
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(attempts, 2);
    }

    #[tokio::test]
    async fn a_lock_held_past_the_deadline_ends_with_deadline() {
        let lock = ReleaseMutex::new(());
        let _held = lock.lock().unwrap();
        let cancel = CancellationToken::new();
        let result = bounded(until_released(
            &[&cancel],
            Some(Instant::now() + Duration::from_millis(50)),
            || Ok(()),
            held_lock_conflict,
            || locked(&lock),
        ))
        .await;
        assert!(matches!(result, Err(Stop::Deadline)), "{result:?}");
    }

    #[tokio::test]
    async fn a_conflict_that_recorded_no_lock_refuses_at_once() {
        let cancel = CancellationToken::new();
        let mut attempts = 0;
        let result = bounded(until_released(
            &[&cancel],
            Some(Instant::now() + Duration::from_secs(30)),
            || Ok(()),
            held_lock_conflict,
            || -> Result<(), _> {
                attempts += 1;
                Err(conflict())
            },
        ))
        .await;
        assert!(
            matches!(result, Err(Stop::Refused(ref e)) if held_lock_conflict(e)),
            "{result:?}"
        );
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn cancellation_ends_the_wait() {
        let lock = ReleaseMutex::new(());
        let _held = lock.lock().unwrap();
        let (other, cancel) = (CancellationToken::new(), CancellationToken::new());
        let stop = cancel.clone();
        let mut attempts = 0;
        let result = bounded(until_released(
            &[&other, &cancel],
            None,
            || Ok(()),
            held_lock_conflict,
            || {
                attempts += 1;
                stop.cancel();
                locked(&lock)
            },
        ))
        .await;
        assert!(matches!(result, Err(Stop::Cancelled)), "{result:?}");
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn only_busy_keeps_a_recorded_conflict_a_refusal() {
        let lock = ReleaseMutex::new(());
        let _held = lock.lock().unwrap();
        let cancel = CancellationToken::new();
        let result = bounded(until_released(
            &[&cancel],
            None,
            || Ok(()),
            only_busy,
            || locked(&lock),
        ))
        .await;
        assert!(matches!(result, Err(Stop::Refused(_))), "{result:?}");
    }
}
