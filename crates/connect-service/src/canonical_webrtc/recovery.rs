//! Park a refused Store attempt on the exact release its busy lock armed.
//! The attempt armed and rechecked that release before returning, so a
//! release between the refusal and this park is kept. No timer retries.
use connect_protocol::{Error, Result};
use connect_store::NativeRecoveryWait;
use rvoip_core::staged_streams::metadata_release;
use std::{future::Future, pin::Pin, task::Poll};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// True once the contended release happened. False on any stop or at the
/// original deadline; the caller then ends without another attempt.
pub(crate) async fn park(
    wake: &mut NativeRecoveryWait,
    stops: &[&CancellationToken],
    deadline: Option<Instant>,
) -> bool {
    if stops.iter().any(|stop| stop.is_cancelled()) {
        return false;
    }
    let mut stopped: Vec<Pin<Box<dyn Future<Output = ()> + Send + '_>>> = stops
        .iter()
        .map(|stop| Box::pin(stop.cancelled()) as Pin<Box<dyn Future<Output = ()> + Send>>)
        .collect();
    let stopped = std::future::poll_fn(|cx| {
        if stopped
            .iter_mut()
            .any(|stop| stop.as_mut().poll(cx).is_ready())
        {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    });
    let expired = async {
        match deadline {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! { biased;
        _ = stopped => false,
        _ = expired => false,
        _ = wake.released() => true,
    }
}

/// One synchronous Store attempt with the release it recorded.
pub(crate) fn recorded<T>(work: impl FnOnce() -> Result<T>) -> (Result<T>, NativeRecoveryWait) {
    let mut wake = NativeRecoveryWait::default();
    let result = wake.recording(work);
    (result, wake)
}

/// The last attempt starts this long before the deadline, because every attempt
/// checks that same deadline again before it commits.
const LAST_ATTEMPT: std::time::Duration = std::time::Duration::from_millis(100);

/// Repeat one whole attempt only after the release that refused it. Any stop
/// ends it as forbidden; the original deadline ends it with the last
/// refusal, or with `expired` when no attempt may start.
/// Nothing announces when storage returns, so a storage refusal waits for the
/// deadline it already has and gets one last attempt there, never a loop. Any
/// other refusal that recorded no contended lock ends the work at once.
pub(crate) async fn retry<T, F>(
    stops: &[&CancellationToken],
    deadline: Instant,
    expired: Error,
    mut attempt: impl FnMut() -> F,
) -> Result<T>
where
    F: Future<Output = (Result<T>, NativeRecoveryWait)>,
{
    let mut last = false;
    loop {
        if stops.iter().any(|stop| stop.is_cancelled()) {
            return Err(Error::forbidden());
        }
        if Instant::now() >= deadline {
            return Err(expired);
        }
        // The synchronous commit observes the live Core Session while the
        // Store holds its write proof. A busy Session read arms Core's lock,
        // not the Store's release listener. Capture it before constructing
        // the ready future. Always join the attempt, even after a stop.
        let (work, refused) = metadata_release::recording(&mut attempt);
        let (result, mut wake) = work.await;
        match result {
            Err(error)
                if error.code == "authority-busy" && (wake.blocked() || !refused.is_empty()) =>
            {
                let released = tokio::select! { biased;
                    ready = park(&mut wake, stops, Some(deadline)) => ready,
                    _ = refused.released() => true,
                };
                if !released {
                    if stops.iter().any(|stop| stop.is_cancelled()) {
                        return Err(Error::forbidden());
                    }
                    return Err(error);
                }
            }
            Err(error) if error.code == "storage-unavailable" && !last => {
                last = true;
                let mut never = NativeRecoveryWait::default();
                let at = deadline.checked_sub(LAST_ATTEMPT).unwrap_or(deadline);
                park(&mut never, stops, Some(at)).await;
            }
            result => return result,
        }
    }
}

/// Repeat a synchronous metadata publication after the release of whichever
/// lock refused it: Core's stream controller, the route table or a Store lock.
/// A refusal that recorded no lock is final. The caller owns every stop.
pub(super) async fn metadata<T>(
    deadline: Instant,
    mut attempt: impl FnMut() -> Result<T>,
) -> Result<T> {
    loop {
        let ((result, mut wake), refused) = metadata_release::recording(|| recorded(&mut attempt));
        let error = match result {
            Err(error)
                if error.code == "authority-busy" && (wake.blocked() || !refused.is_empty()) =>
            {
                error
            }
            result => return result,
        };
        tokio::select! { biased;
            _ = tokio::time::sleep_until(deadline) => return Err(error),
            _ = wake.released(), if wake.blocked() => {}
            _ = refused.released() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_store::Store;
    use std::{cell::Cell, time::Duration};

    fn store() -> (tempfile::TempDir, Store) {
        let directory = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&directory.path().join("state.sqlite3"), Default::default()).unwrap();
        (directory, store)
    }

    fn scope(mode: connect_store::AuthorityMode) -> connect_store::AuthorityScope {
        connect_store::AuthorityScope::identity("rtc-recovery-owner", mode).unwrap()
    }

    /// Another owner holds the identity; a reader excludes the writer.
    fn hold(store: &Store) -> std::sync::Arc<connect_store::AuthorityGuardSet> {
        store
            .try_acquire_authority(&[scope(connect_store::AuthorityMode::Read)])
            .unwrap()
    }

    /// A real refused Store attempt at the exact authority lock.
    fn refused(store: &Store) -> NativeRecoveryWait {
        let mut wake = NativeRecoveryWait::default();
        let result = wake.recording(|| {
            store
                .try_acquire_authority(&[scope(connect_store::AuthorityMode::Write)])
                .map(drop)
        });
        assert_eq!(result.unwrap_err().code, "authority-busy");
        assert!(wake.blocked(), "the busy lock must leave its release armed");
        wake
    }

    #[tokio::test]
    async fn a_release_wakes_the_parked_attempt_promptly() {
        let (_directory, store) = store();
        let held = hold(&store);
        let mut wake = refused(&store);
        let stop = CancellationToken::new();
        let stops = [&stop];
        let deadline = Instant::now() + Duration::from_secs(30);
        let parked = park(&mut wake, &stops, Some(deadline));
        tokio::pin!(parked);
        assert!(futures_poll(parked.as_mut()).await.is_pending());
        let released = Instant::now();
        drop(held);
        assert!(tokio::time::timeout(Duration::from_secs(5), parked)
            .await
            .unwrap());
        assert!(released.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn a_release_between_refusal_and_park_is_not_lost() {
        let (_directory, store) = store();
        let held = hold(&store);
        let mut wake = refused(&store);
        // Released before anyone parks: the armed listener keeps it.
        drop(held);
        let stop = CancellationToken::new();
        let stops = [&stop];
        let parked = park(
            &mut wake,
            &stops,
            Some(Instant::now() + Duration::from_secs(30)),
        );
        assert!(tokio::time::timeout(Duration::from_secs(5), parked)
            .await
            .unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn stop_or_deadline_ends_the_park_without_a_release() {
        let (_directory, store) = store();
        let held = hold(&store);
        let mut wake = refused(&store);
        let stop = CancellationToken::new();
        let stops = [&stop];
        let no_stops: [&CancellationToken; 0] = [];
        let parked = park(&mut wake, &stops, None);
        tokio::pin!(parked);
        assert!(futures_poll(parked.as_mut()).await.is_pending());
        stop.cancel();
        assert!(!parked.await);

        let mut wake = refused(&store);
        let started = Instant::now();
        let deadline = started + Duration::from_secs(7);
        assert!(!park(&mut wake, &no_stops, Some(deadline)).await);
        // Idle: nothing woke it before the real deadline.
        assert_eq!(Instant::now(), deadline);
        drop(held);
    }

    fn expired() -> Error {
        Error::new("authority-busy", "expired")
    }

    /// The real refused attempt, counted, as every retry site runs it.
    fn contend(store: &Store, calls: &Cell<usize>) -> (Result<()>, NativeRecoveryWait) {
        calls.set(calls.get() + 1);
        recorded(|| {
            store
                .try_acquire_authority(&[scope(connect_store::AuthorityMode::Write)])
                .map(drop)
        })
    }

    fn observe_session(
        session: &metadata_release::ReleaseRwLock<()>,
        calls: &Cell<usize>,
    ) -> (Result<()>, NativeRecoveryWait) {
        calls.set(calls.get() + 1);
        recorded(|| {
            session
                .try_read()
                .map(drop)
                .map_err(|_| Error::new("authority-busy", "Managed Session observation is busy"))
        })
    }

    #[tokio::test(start_paused = true)]
    async fn private_commit_waits_for_the_exact_core_session_release() {
        let session = metadata_release::ReleaseRwLock::new(());
        let other = metadata_release::ReleaseRwLock::new(());
        let held = session.write().unwrap();
        let calls = Cell::new(0);
        let deadline = Instant::now() + Duration::from_secs(30);
        let work = retry(&[], deadline, expired(), || {
            std::future::ready(observe_session(&session, &calls))
        });
        tokio::pin!(work);
        assert!(futures_poll(work.as_mut()).await.is_pending());
        drop(other.write().unwrap());
        tokio::time::advance(Duration::from_secs(20)).await;
        assert!(futures_poll(work.as_mut()).await.is_pending());
        assert_eq!(calls.get(), 1);
        let released = Instant::now();
        drop(held);
        work.await.unwrap();
        assert_eq!(calls.get(), 2);
        assert_eq!(Instant::now(), released);
    }

    #[tokio::test(start_paused = true)]
    async fn private_commit_cancellation_beats_a_simultaneous_core_release() {
        let session = metadata_release::ReleaseRwLock::new(());
        let held = session.write().unwrap();
        let calls = Cell::new(0);
        let stop = CancellationToken::new();
        let stops = [&stop];
        let deadline = Instant::now() + Duration::from_secs(30);
        let work = retry(&stops, deadline, expired(), || {
            std::future::ready(observe_session(&session, &calls))
        });
        tokio::pin!(work);
        assert!(futures_poll(work.as_mut()).await.is_pending());
        drop(held);
        stop.cancel();
        assert_eq!(work.await.unwrap_err().code, "forbidden");
        assert_eq!(calls.get(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_waits_for_the_release_and_never_for_a_timer() {
        let (_directory, store) = store();
        let held = hold(&store);
        let calls = Cell::new(0);
        let deadline = Instant::now() + Duration::from_secs(30);
        let work = retry(&[], deadline, expired(), || {
            std::future::ready(contend(&store, &calls))
        });
        tokio::pin!(work);
        // Idle for far longer than any retry period: exactly one attempt.
        tokio::select! { biased;
            result = &mut work => panic!("ended while its lock was held: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(20)) => {}
        }
        assert_eq!(calls.get(), 1);
        let released = Instant::now();
        drop(held);
        work.await.unwrap();
        assert_eq!(calls.get(), 2);
        assert_eq!(Instant::now(), released, "woken by the release");
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_keeps_a_release_made_before_it_parks() {
        let (_directory, store) = store();
        let held = Cell::new(Some(hold(&store)));
        let calls = Cell::new(0);
        let started = Instant::now();
        let deadline = started + Duration::from_secs(30);
        retry(&[], deadline, expired(), || {
            let refused = contend(&store, &calls);
            drop(held.take());
            std::future::ready(refused)
        })
        .await
        .unwrap();
        assert_eq!(calls.get(), 2);
        assert_eq!(Instant::now(), started);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_or_the_deadline_ends_a_retry_with_its_own_code() {
        let (_directory, store) = store();
        let held = hold(&store);
        let calls = Cell::new(0);
        let (first, second) = (CancellationToken::new(), CancellationToken::new());
        let stops = [&first, &second];
        let deadline = Instant::now() + Duration::from_secs(30);
        let work = retry(&stops, deadline, expired(), || {
            std::future::ready(contend(&store, &calls))
        });
        tokio::pin!(work);
        assert!(futures_poll(work.as_mut()).await.is_pending());
        second.cancel();
        assert_eq!(work.await.unwrap_err().code, "forbidden");
        assert_eq!(calls.get(), 1);

        let error = retry(&[], deadline, expired(), || {
            std::future::ready(contend(&store, &calls))
        })
        .await
        .unwrap_err();
        assert_eq!(error.code, "authority-busy");
        assert_eq!(Instant::now(), deadline);
        assert_eq!(calls.get(), 2);
        drop(held);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_without_a_recorded_lock_is_never_repeated() {
        let started = Instant::now();
        for code in ["conflict", "authority-busy"] {
            let calls = Cell::new(0);
            let error = retry(&[], started + Duration::from_secs(30), expired(), || {
                calls.set(calls.get() + 1);
                std::future::ready(recorded(|| Err::<(), _>(Error::new(code, "unrecorded"))))
            })
            .await
            .unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.message.as_str()),
                (code, "unrecorded")
            );
            assert_eq!((calls.get(), Instant::now()), (1, started));
        }
    }

    fn unavailable(calls: &Cell<u32>, until: u32) -> (Result<()>, NativeRecoveryWait) {
        calls.set(calls.get() + 1);
        let done = calls.get() > until;
        recorded(|| done.then_some(()).ok_or_else(Error::storage))
    }

    #[tokio::test(start_paused = true)]
    async fn unavailable_storage_gets_one_last_attempt_at_the_deadline() {
        for (returns_after, recovered) in [(1, true), (2, false)] {
            let started = Instant::now();
            let deadline = started + Duration::from_secs(30);
            let calls = Cell::new(0);
            let result = retry(&[], deadline, expired(), || {
                std::future::ready(unavailable(&calls, returns_after))
            })
            .await;
            assert_eq!(result.is_ok(), recovered);
            if let Err(error) = result {
                assert_eq!(error.code, "storage-unavailable");
            }
            assert_eq!(calls.get(), 2, "one attempt and one last attempt");
            assert_eq!(Instant::now(), deadline - LAST_ATTEMPT);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_ends_the_wait_for_the_last_storage_attempt() {
        let started = Instant::now();
        let calls = Cell::new(0);
        let stop = CancellationToken::new();
        let stops = [&stop];
        let work = retry(&stops, started + Duration::from_secs(30), expired(), || {
            std::future::ready(unavailable(&calls, 9))
        });
        tokio::pin!(work);
        assert!(futures_poll(work.as_mut()).await.is_pending());
        stop.cancel();
        assert_eq!(work.await.unwrap_err().code, "forbidden");
        assert_eq!((calls.get(), Instant::now()), (1, started));
    }

    #[tokio::test(start_paused = true)]
    async fn a_metadata_install_waits_for_the_core_lock_and_ends_at_its_deadline() {
        let lock = metadata_release::ReleaseMutex::new(());
        let calls = Cell::new(0);
        let install = || {
            calls.set(calls.get() + 1);
            lock.try_lock().map(drop).map_err(|_| expired())
        };
        let started = Instant::now();
        let deadline = started + Duration::from_secs(30);
        let held = lock.lock().unwrap();
        {
            let work = metadata(deadline, install);
            tokio::pin!(work);
            tokio::select! { biased;
                result = &mut work => panic!("ended while its lock was held: {result:?}"),
                _ = tokio::time::sleep(Duration::from_secs(20)) => {}
            }
            assert_eq!(calls.get(), 1, "an idle park never retries");
            drop(held);
            work.await.unwrap();
            assert_eq!(calls.get(), 2);
            assert_eq!(Instant::now(), started + Duration::from_secs(20));
        }
        let _held = lock.lock().unwrap();
        assert_eq!(
            metadata(deadline, install).await.unwrap_err().code,
            "authority-busy"
        );
        assert_eq!(Instant::now(), deadline);
        assert_eq!(calls.get(), 3);
    }

    /// No lock refused it, so nothing will announce a better moment.
    #[tokio::test(start_paused = true)]
    async fn a_metadata_refusal_without_a_lock_is_final() {
        let started = Instant::now();
        let calls = Cell::new(0);
        let result = metadata::<()>(started + Duration::from_secs(30), || {
            calls.set(calls.get() + 1);
            Err(expired())
        })
        .await;
        assert_eq!(result.unwrap_err().code, "authority-busy");
        assert_eq!((calls.get(), Instant::now()), (1, started));
    }

    async fn futures_poll<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
        std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
    }
}
