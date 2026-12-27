//! Retain one original retirement through contention, without timer retries.
//! A deadline is only a chance to re-observe, never an absence receipt.
use super::{wait_for, CancellationToken, Error, Instant, Result};
use connect_store::NativeRecoveryWait;
use std::future::Future;

#[derive(Default)]
pub(in crate::canonical_native) struct Cleanup {
    // Unsignalled failures may use the original lease once, never a new
    // relative timeout after every attempt. Shutdown keeps its own cutoff.
    lease: Option<Instant>,
}

impl Cleanup {
    pub(in crate::canonical_native) fn new(lease: Option<Instant>) -> Self {
        Self { lease }
    }

    pub(in crate::canonical_native) async fn wait(
        &mut self,
        progress: impl Future<Output = ()>,
        uncertain: bool,
        stop: &CancellationToken,
        cutoff: Option<Instant>,
    ) {
        let lease = self.lease.filter(|_| uncertain);
        tokio::select! {
            biased;
            _ = stop.cancelled(), if cutoff.is_none() => {},
            _ = wait_for(cutoff.map(tokio::time::sleep_until)) => {},
            _ = progress => {},
            _ = wait_for(lease.map(tokio::time::sleep_until)) => self.lease = None,
        }
    }

    pub(in crate::canonical_native) async fn failed_write(
        &mut self,
        error: Error,
        mut wake: NativeRecoveryWait,
        stop: &CancellationToken,
        cutoff: Option<Instant>,
    ) -> Result<()> {
        if error.code == "authority-busy" && wake.blocked() {
            self.wait(wake.released(), false, stop, cutoff).await;
            return Ok(());
        }
        // A storage outage has no release owner. Preserve a final attempt
        // at the existing lease boundary if it is still ahead. Otherwise
        // report the unresolved original to the tracked worker for recovery.
        if matches!(
            error.code.as_str(),
            "storage-unavailable" | "authority-busy" | "capacity-exceeded"
        ) && self.lease.is_some_and(|until| until > Instant::now())
        {
            self.wait(std::future::pending(), true, stop, cutoff).await;
            self.lease = None;
            return Ok(());
        }
        Err(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_store::{AuthorityMode, AuthorityScope, Store};
    use std::time::Duration;
    use tokio::time::advance;

    #[tokio::test(start_paused = true)]
    async fn an_observed_removal_has_no_periodic_retry_and_preserves_the_shutdown_deadline() {
        let mut cleanup = Cleanup::new(Some(Instant::now() + Duration::from_secs(5)));
        let stop = CancellationToken::new();
        let original = CancellationToken::new();
        {
            let waiting = cleanup.wait(original.cancelled(), false, &stop, None);
            tokio::pin!(waiting);
            tokio::select! {
                biased;
                _ = &mut waiting => panic!("unconfirmed removal"),
                _ = advance(Duration::from_secs(300)) => {}
            }
            tokio::select! {
                biased;
                _ = &mut waiting => panic!("periodic check"),
                _ = std::future::ready(()) => {}
            }
            original.cancel();
            waiting.await;
        }
        let end = Instant::now() + Duration::from_secs(3);
        stop.cancel();
        cleanup
            .wait(std::future::pending(), false, &stop, Some(end))
            .await;
        assert_eq!(Instant::now(), end);
    }

    #[tokio::test(start_paused = true)]
    async fn uncertain_storage_gets_only_the_remaining_lease_and_forbidden_never_retries() {
        let end = Instant::now() + Duration::from_secs(20);
        let mut cleanup = Cleanup::new(Some(end));
        let stop = CancellationToken::new();
        let error = cleanup
            .failed_write(Error::forbidden(), Default::default(), &stop, None)
            .await
            .unwrap_err();
        assert_eq!(error.code, "forbidden");
        advance(Duration::from_secs(12)).await;
        cleanup
            .failed_write(Error::storage(), Default::default(), &stop, None)
            .await
            .unwrap();
        assert_eq!(Instant::now(), end);
        assert!(cleanup
            .failed_write(Error::storage(), Default::default(), &stop, None)
            .await
            .is_err());
        assert_eq!(Instant::now(), end);
    }

    #[tokio::test(start_paused = true)]
    async fn busy_retirement_requires_its_exact_release_in_either_order() {
        let directory = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&directory.path().join("state.sqlite3"), Default::default()).unwrap();
        let mut cleanup = Cleanup::default();
        let stop = CancellationToken::new();
        let scope = |id: &str, mode| AuthorityScope::identity(id, mode).unwrap();
        for early in [false, true] {
            let mut held = Some(
                store
                    .try_acquire_authority(&[scope("original", AuthorityMode::Read)])
                    .unwrap(),
            );
            let (busy, wake) = Store::contended_attempt(|| {
                store
                    .try_acquire_authority(&[scope("original", AuthorityMode::Write)])
                    .map(drop)
            });
            assert!(wake.blocked());
            let start = Instant::now();
            if early {
                drop(held.take());
            }
            let waiting = cleanup.failed_write(busy.unwrap_err(), wake, &stop, None);
            tokio::pin!(waiting);
            if !early {
                drop(
                    store
                        .try_acquire_authority(&[scope("other", AuthorityMode::Read)])
                        .unwrap(),
                );
                tokio::select! { biased;
                    _ = &mut waiting => panic!("unrelated release woke retirement"),
                    _ = advance(Duration::from_secs(60)) => {}
                }
                tokio::select! { biased;
                    _ = &mut waiting => panic!("retirement retried on a timer"),
                    _ = std::future::ready(()) => {}
                }
                drop(held.take());
            }
            tokio::time::timeout(Duration::from_secs(1), waiting)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                start.elapsed(),
                if early {
                    Duration::ZERO
                } else {
                    Duration::from_secs(60)
                }
            );
        }
    }
}
