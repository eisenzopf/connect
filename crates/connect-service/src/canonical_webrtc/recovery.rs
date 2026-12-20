//! Park a refused Store attempt on the exact release its busy lock armed.
//! The attempt armed and rechecked that release before returning, so a
//! release between the refusal and this park is kept. No timer retries.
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

#[cfg(test)]
mod tests {
    use super::*;
    use connect_store::Store;
    use std::time::Duration;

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

    async fn futures_poll<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
        std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
    }
}
