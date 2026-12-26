//! Background lifetime observations grant no operation or packet authority.
use connect_protocol::Result;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Instant,
};
use tokio_util::sync::CancellationToken;

/// Process-local join key for opt-in read admission diagnostics. It cannot
/// identify a request, credential, Device or authority scope outside this log.
pub(super) fn read_admission_trace(command: &'static str) -> Option<(usize, Instant)> {
    static OBSERVATIONS: AtomicUsize = AtomicUsize::new(0);
    if !matches!(command, "operation.get" | "auth.keepalive")
        || !tracing::enabled!(target: "connect_store::peer_admission", tracing::Level::DEBUG)
    {
        return None;
    }
    OBSERVATIONS
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            (n < 256).then_some(n + 1)
        })
        .ok()
        .map(|n| (n + 1, Instant::now()))
}

fn diagnostic(budget: &AtomicUsize) -> bool {
    tracing::enabled!(target: "connect_service::peer_authority_lifetime", tracing::Level::DEBUG)
        && budget
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < 2048).then_some(n + 1)
            })
            .is_ok()
}

/// Returns true when current authority could not be read, so the caller must
/// look again: no further change is owed for a fact that was never observed.
#[must_use]
pub(super) fn observe(
    signal: &CancellationToken,
    observation: Result<()>,
    budget: &AtomicUsize,
) -> bool {
    if let Err(error) = observation {
        if matches!(
            error.code.as_str(),
            "storage-unavailable" | "authority-busy" | "authority-unavailable"
        ) {
            // Missing metadata is not a negative lifetime fact. Fresh command
            // and packet grants still refuse unavailable current authority;
            // the separately owned credential/key expiry timer is unchanged.
            if diagnostic(budget) {
                tracing::debug!(target: "connect_service::peer_authority_lifetime", code=%error.code,
                    "Peer lifetime observation deferred");
            }
            return true;
        } else {
            signal.cancel();
            if diagnostic(budget) {
                tracing::debug!(target: "connect_service::peer_authority_lifetime", code=%error.code,
                    "Peer lifetime retired by current refusal");
            }
        }
    }
    false
}

/// A check that could not read current authority. It keeps every binding: a
/// failed read says nothing about the authority. It looks again when the lock
/// that refused it is released, when a Store guard is freed or when the Store
/// commits again, and once at the first known expiry: storage can recover
/// without any of these. It is not asked on a timer.
pub(super) struct Unread {
    pub(super) released: Option<connect_store::StoreReleaseWait>,
    pub(super) freed: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
    pub(super) expires: Option<tokio::time::Instant>,
}

/// An expiry that has already passed had its check.
pub(super) fn until(
    expires: Option<chrono::DateTime<chrono::Utc>>,
) -> Option<tokio::time::Instant> {
    (expires? - chrono::Utc::now())
        .to_std()
        .ok()
        .filter(|left| !left.is_zero())
        .map(|left| tokio::time::Instant::now() + left)
}

/// Pending forever when nothing is unread.
pub(super) async fn readable(
    unread: Option<Unread>,
    committed: &mut tokio::sync::watch::Receiver<u64>,
) {
    let Some(Unread {
        released,
        freed,
        expires,
    }) = unread
    else {
        return std::future::pending().await;
    };
    let released = async move {
        match released {
            Some(released) => released.await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {biased;
        _=released=>{},
        _=freed=>{},
        _=async { tokio::time::sleep_until(expires.unwrap_or_else(tokio::time::Instant::now)).await }, if expires.is_some()=>{},
        Ok(_)=committed.changed()=>{},
        else=>std::future::pending().await,
    }
}

// Explicit debug lane only. Payload::kind supplies a closed static wire tag.
// No request IDs, scopes, credentials, configuration or payloads are captured.
pub(super) struct CommandTiming {
    kind: &'static str,
    started: Instant,
    admitted: Option<Instant>,
    budget: Arc<AtomicUsize>,
}
impl CommandTiming {
    pub(super) fn start(kind: &'static str, budget: Arc<AtomicUsize>) -> Option<Self> {
        (tracing::enabled!(target: "connect_service::peer_authority_lifetime", tracing::Level::DEBUG)
            || tracing::enabled!(target: "connect_service::handoff_timing", tracing::Level::DEBUG))
            .then(|| Self {
                kind,
                started: Instant::now(),
                admitted: None,
                budget,
            })
    }
    pub(super) fn admitted(&mut self) {
        self.admitted = Some(Instant::now());
    }
}
impl Drop for CommandTiming {
    fn drop(&mut self) {
        let now = Instant::now();
        let admitted = self.admitted.unwrap_or(now);
        let held_ms = now.duration_since(admitted).as_millis();
        let admission_ms = admitted.duration_since(self.started).as_millis();
        let held_us = now.duration_since(admitted).as_micros() as u64;
        if held_us >= 1_000 {
            tracing::debug!(target: "connect_service::handoff_timing", command = self.kind,
                admission_us = admitted.duration_since(self.started).as_micros() as u64,
                held_us, "Peer command authority released");
        }
        if held_ms.max(admission_ms) < 100 {
            return;
        }
        // One shared per-policy cap; no unbounded diagnostic state or records.
        if !diagnostic(&self.budget) {
            return;
        }
        tracing::debug!(target: "connect_service::peer_authority_lifetime",
            command=self.kind, admission_ms=admission_ms as u64, held_ms=held_ms as u64,
            admitted=self.admitted.is_some(), "Peer command authority interval released");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_protocol::Error;

    fn unread(released: Option<connect_store::StoreReleaseWait>) -> Option<Unread> {
        Some(Unread {
            released,
            freed: Box::pin(std::future::pending()),
            expires: None,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn an_unreadable_check_waits_for_a_commit_and_never_for_time() {
        let (commits, mut seen) = tokio::sync::watch::channel(0u64);
        tokio::select! { biased;
            _ = readable(unread(None), &mut seen) => panic!("time restarted an unreadable check"),
            _ = tokio::time::sleep(std::time::Duration::from_secs(3600)) => {}
        }
        // Committed after the check began and before the wait was armed.
        seen.mark_unchanged();
        commits.send_modify(|n| *n += 1);
        tokio::select! { biased;
            _ = readable(unread(None), &mut seen) => {}
            _ = tokio::task::yield_now() => panic!("a commit during the check was lost"),
        }
        commits.send_modify(|n| *n += 1);
        tokio::select! { biased;
            _ = readable(None, &mut seen) => panic!("a readable check waited for storage"),
            _ = tokio::task::yield_now() => {}
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_unreadable_check_is_repeated_once_at_the_known_expiry() {
        let (_commits, mut seen) = tokio::sync::watch::channel(0u64);
        let expiry = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        let mut pending = unread(None);
        pending.as_mut().unwrap().expires = Some(expiry);
        readable(pending, &mut seen).await;
        assert_eq!(tokio::time::Instant::now(), expiry);
        let past = chrono::Utc::now() - chrono::Duration::seconds(1);
        assert_eq!(until(Some(past)), None, "an expired check repeated again");
        assert!(until(Some(chrono::Utc::now() + chrono::Duration::seconds(60))).is_some());
    }

    #[tokio::test]
    async fn a_contended_check_keeps_a_release_that_precedes_its_wait() {
        let temp = tempfile::tempdir().unwrap();
        let store = connect_store::Store::initialize(
            &temp.path().join("state.sqlite3"),
            Default::default(),
        )
        .unwrap();
        let scope = |mode| connect_store::AuthorityScope::identity("contended", mode).unwrap();
        let (_commits, mut seen) = tokio::sync::watch::channel(0u64);
        for early in [true, false] {
            let held = store
                .try_acquire_authority(&[scope(connect_store::AuthorityMode::Write)])
                .unwrap();
            let notice = store.release_notice();
            let error = store
                .try_acquire_authority(&[scope(connect_store::AuthorityMode::Read)])
                .err()
                .unwrap();
            assert_eq!(error.code, "authority-busy");
            // The holder is another task's thread: a release by the attempt's
            // own thread is never taken for the holder's.
            let mut held = Some(held);
            let mut release = || {
                let held = held.take();
                std::thread::spawn(move || drop(held)).join().unwrap();
            };
            if early {
                release();
            }
            let pending = unread(Some(notice.busy()));
            let wait = readable(pending, &mut seen);
            tokio::pin!(wait);
            if !early {
                tokio::select! { biased;
                    _ = &mut wait => panic!("woke while the lock was held"),
                    _ = tokio::task::yield_now() => {}
                }
                release();
            }
            tokio::time::timeout(std::time::Duration::from_secs(1), wait)
                .await
                .expect("the holder's release wakes the check");
        }
    }

    #[test]
    fn unavailable_metadata_can_recover_then_definite_revocation_is_terminal() {
        let signal = CancellationToken::new();
        let budget = AtomicUsize::new(0);
        for code in [
            "storage-unavailable",
            "authority-busy",
            "authority-unavailable",
        ] {
            assert!(observe(
                &signal,
                Err(Error::new(code, "synthetic unavailable metadata")),
                &budget,
            ));
            assert!(!signal.is_cancelled());
        }
        assert!(!observe(&signal, Ok(()), &budget));
        assert!(!signal.is_cancelled());
        assert!(!observe(&signal, Err(Error::forbidden()), &budget));
        assert!(signal.is_cancelled());
        assert!(!observe(&signal, Ok(()), &budget));
        assert!(signal.is_cancelled());
    }

    #[test]
    fn nonavailability_refusals_and_unknown_errors_retire() {
        for code in [
            "unauthorized",
            "forbidden",
            "not-found",
            "conflict",
            "unexpected",
        ] {
            let signal = CancellationToken::new();
            assert!(!observe(
                &signal,
                Err(Error::new(code, "synthetic refusal")),
                &AtomicUsize::new(0),
            ));
            assert!(signal.is_cancelled(), "{code}");
        }
    }
}
