//! Park a refused Store attempt on the exact release its busy lock armed.
//! The attempt armed and rechecked that release before returning, so a
//! release between the refusal and this park is kept. No timer retries.
use connect_protocol::{Error, Result};
use connect_store::NativeRecoveryWait;
use std::{future::Future, pin::Pin, task::Poll};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// True once the contended release happened. False on any stop or at the
/// original deadline; the caller then ends without another attempt.
pub(super) async fn park(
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
pub(super) fn recorded<T>(work: impl FnOnce() -> Result<T>) -> (Result<T>, NativeRecoveryWait) {
    let mut wake = NativeRecoveryWait::default();
    let result = wake.recording(work);
    (result, wake)
}

/// Repeat one whole attempt only after the release that refused it. Any stop
/// ends it as forbidden; the original deadline ends it with the last
/// refusal, or with `expired` when no attempt may start.
/// `unsourced` names the refusals that have no release source: they keep
/// their previous short bounded retry.
pub(super) async fn retry<T, F>(
    stops: &[&CancellationToken],
    deadline: Instant,
    expired: Error,
    unsourced: impl Fn(&Error) -> bool,
    mut attempt: impl FnMut() -> F,
) -> Result<T>
where
    F: Future<Output = (Result<T>, NativeRecoveryWait)>,
{
    loop {
        if stops.iter().any(|stop| stop.is_cancelled()) {
            return Err(Error::forbidden());
        }
        if Instant::now() >= deadline {
            return Err(expired);
        }
        // Always join the attempt itself; a stop never detaches it.
        let (result, mut wake) = attempt().await;
        match result {
            Err(error) if error.code == "authority-busy" && wake.blocked() => {
                if !park(&mut wake, stops, Some(deadline)).await {
                    if stops.iter().any(|stop| stop.is_cancelled()) {
                        return Err(Error::forbidden());
                    }
                    return Err(error);
                }
            }
            Err(error) if unsourced(&error) && Instant::now() < deadline => {
                let pause = Instant::now() + std::time::Duration::from_millis(5);
                tokio::time::sleep_until(deadline.min(pause)).await;
            }
            result => return result,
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

    #[tokio::test(start_paused = true)]
    async fn a_retry_waits_for_the_release_and_never_for_a_timer() {
        let (_directory, store) = store();
        let held = hold(&store);
        let calls = Cell::new(0);
        let deadline = Instant::now() + Duration::from_secs(30);
        let work = retry(
            &[],
            deadline,
            expired(),
            |_| false,
            || std::future::ready(contend(&store, &calls)),
        );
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
        retry(
            &[],
            deadline,
            expired(),
            |_| false,
            || {
                let refused = contend(&store, &calls);
                drop(held.take());
                std::future::ready(refused)
            },
        )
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
        let work = retry(
            &stops,
            deadline,
            expired(),
            |_| false,
            || std::future::ready(contend(&store, &calls)),
        );
        tokio::pin!(work);
        assert!(futures_poll(work.as_mut()).await.is_pending());
        second.cancel();
        assert_eq!(work.await.unwrap_err().code, "forbidden");
        assert_eq!(calls.get(), 1);

        let error = retry(
            &[],
            deadline,
            expired(),
            |_| false,
            || std::future::ready(contend(&store, &calls)),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "authority-busy");
        assert_eq!(Instant::now(), deadline);
        assert_eq!(calls.get(), 2);
        drop(held);
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_named_unsourced_refusal_keeps_the_short_retry() {
        let deadline = Instant::now() + Duration::from_secs(30);
        for (named, attempts) in [(true, 3), (false, 1)] {
            let calls = Cell::new(0);
            let result = retry(
                &[],
                deadline,
                expired(),
                |error| named && error.code == "storage-unavailable",
                || {
                    calls.set(calls.get() + 1);
                    let last = calls.get() == 3;
                    std::future::ready(recorded(
                        || if last { Ok(()) } else { Err(Error::storage()) },
                    ))
                },
            )
            .await;
            assert_eq!(result.is_ok(), named);
            assert_eq!(calls.get(), attempts);
        }
        // A busy refusal that recorded no lock is not silently waited on.
        let error = retry(
            &[],
            deadline,
            expired(),
            |_| false,
            || {
                std::future::ready(recorded(|| {
                    Err::<(), _>(Error::new("authority-busy", "unrecorded"))
                }))
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.message, "unrecorded");
    }

    async fn futures_poll<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
        std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
    }
}
