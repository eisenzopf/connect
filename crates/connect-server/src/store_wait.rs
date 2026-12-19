//! Contended Store attempts that park on the exact holder's release.
//!
//! An attempt runs once per signal. A busy primary SQL mutex or authority
//! guard set inside the attempt arms its holder's release listener before a
//! single recheck (`Store::contended_attempt`), so a release between the
//! refusal and the park is retained. There is no periodic retry: a refusal
//! without an in-process release owner (SQLite busy from another connection,
//! a cross-process holder, capacity) returns to the caller unchanged.
use connect_protocol::{Error, Result};
use connect_store::NativeRecoveryWait;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// How a park ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Parked {
    Released,
    Stopped,
    Deadline,
}

/// One nonblocking attempt on a blocking thread, with its release listener.
pub(crate) async fn attempt<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<(Result<T>, NativeRecoveryWait)> {
    tokio::task::spawn_blocking(move || connect_store::Store::contended_attempt(work))
        .await
        .map_err(|_| Error::storage())
}

/// Whether a refusal may be retried after `park`.
pub(crate) fn signalled<T>(result: &Result<T>, wake: &NativeRecoveryWait) -> bool {
    wake.blocked() && result.as_ref().is_err_and(|e| e.code == "authority-busy")
}

/// Wait for the armed release, the caller's stop or its real deadline.
pub(crate) async fn park(
    stop: &CancellationToken,
    deadline: Option<Instant>,
    wake: &mut NativeRecoveryWait,
) -> Parked {
    let expiry = async {
        match deadline {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {biased;
        _ = stop.cancelled() => Parked::Stopped,
        _ = expiry => Parked::Deadline,
        _ = wake.released() => Parked::Released,
    }
}

/// Repeat one prepared attempt only after its exact holder released. The
/// first attempt always runs. Ends with the attempt's own result, or with
/// the last busy refusal on stop or at the deadline.
pub(crate) async fn until_released<T, W>(
    stop: &CancellationToken,
    deadline: Option<Instant>,
    mut prepare: impl FnMut() -> W,
) -> Result<T>
where
    W: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    loop {
        let (result, mut wake) = attempt(prepare()).await?;
        if !signalled(&result, &wake) {
            return result;
        }
        match park(stop, deadline, &mut wake).await {
            Parked::Released => {}
            Parked::Stopped | Parked::Deadline => return result,
        }
    }
}

/// The same contract for a short synchronous read made on the caller's
/// thread. The read holds no guard across the park.
pub(crate) async fn until_released_inline<T>(
    stop: &CancellationToken,
    deadline: Instant,
    mut read: impl FnMut() -> Result<T>,
) -> Result<T> {
    loop {
        let (result, mut wake) = connect_store::Store::contended_attempt(&mut read);
        if !signalled(&result, &wake) {
            return result;
        }
        match park(stop, Some(deadline), &mut wake).await {
            Parked::Released => {}
            Parked::Stopped | Parked::Deadline => return result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use std::time::Duration;

    fn store() -> (tempfile::TempDir, Arc<connect_store::Store>) {
        let dir = tempfile::tempdir().unwrap();
        let store =
            connect_store::Store::initialize(&dir.path().join("state.sqlite3"), Default::default())
                .unwrap();
        (dir, Arc::new(store))
    }
    fn scopes() -> [connect_store::AuthorityScope; 2] {
        use connect_store::{AuthorityMode, AuthorityScope};
        [
            AuthorityScope::identity("store-wait", AuthorityMode::Read).unwrap(),
            AuthorityScope::identity("store-wait", AuthorityMode::Write).unwrap(),
        ]
    }

    #[tokio::test]
    async fn waiter_resumes_promptly_when_the_holder_releases() {
        let (_dir, store) = store();
        let [read, write] = scopes();
        let held = store.try_acquire_authority(&[read]).unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let waiter = {
            let (store, attempts) = (store.clone(), attempts.clone());
            tokio::spawn(async move {
                let stop = CancellationToken::new();
                let deadline = Instant::now() + Duration::from_secs(5);
                until_released(&stop, Some(deadline), || {
                    let (store, write, attempts) = (store.clone(), write.clone(), attempts.clone());
                    move || {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        store.try_acquire_authority(&[write]).map(drop)
                    }
                })
                .await
            })
        };
        while attempts.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        // Parked: no idle retries while the holder keeps its guard.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "no idle wakeups");
        let began = std::time::Instant::now();
        drop(held);
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("release wakes the waiter before its deadline")
            .unwrap()
            .unwrap();
        assert!(began.elapsed() < Duration::from_secs(1));
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn waiter_ends_on_stop_and_on_its_real_deadline() {
        let (_dir, store) = store();
        let [read, write] = scopes();
        let _held = store.try_acquire_authority(&[read]).unwrap();
        let prepare = || {
            let (store, write) = (store.clone(), write.clone());
            move || store.try_acquire_authority(&[write]).map(drop)
        };
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cancel.cancel();
        });
        let error =
            tokio::time::timeout(Duration::from_secs(1), until_released(&stop, None, prepare))
                .await
                .expect("stop wakes a parked waiter")
                .unwrap_err();
        assert_eq!(error.code, "authority-busy");
        let stop = CancellationToken::new();
        let began = std::time::Instant::now();
        let error = until_released(
            &stop,
            Some(Instant::now() + Duration::from_millis(50)),
            prepare,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "authority-busy");
        assert!(began.elapsed() >= Duration::from_millis(50));
    }

    #[tokio::test]
    async fn release_between_refusal_and_park_is_not_lost() {
        let (_dir, store) = store();
        let [read, write] = scopes();
        let held = store.try_acquire_authority(&[read]).unwrap();
        let (result, mut wake) = {
            let store = store.clone();
            let write = write.clone();
            attempt(move || store.try_acquire_authority(&[write]).map(drop))
                .await
                .unwrap()
        };
        assert!(signalled(&result, &wake));
        drop(held);
        let stop = CancellationToken::new();
        let parked = tokio::time::timeout(
            Duration::from_secs(1),
            park(
                &stop,
                Some(Instant::now() + Duration::from_secs(5)),
                &mut wake,
            ),
        )
        .await
        .expect("the retained release resumes immediately");
        assert_eq!(parked, Parked::Released);
        // The inline form follows the same contract on the caller's thread.
        let deadline = Instant::now() + Duration::from_secs(5);
        until_released_inline(&stop, deadline, || {
            store
                .try_acquire_authority(std::slice::from_ref(&write))
                .map(drop)
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_unowned_refusal_returns_without_parking() {
        let stop = CancellationToken::new();
        let calls = Arc::new(AtomicUsize::new(0));
        for code in ["storage-unavailable", "authority-busy", "capacity-exceeded"] {
            let error = until_released(&stop, None, || {
                let calls = calls.clone();
                move || -> Result<()> {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(Error::new(code, "no release owner"))
                }
            })
            .await
            .unwrap_err();
            assert_eq!(error.code, code);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }
}
