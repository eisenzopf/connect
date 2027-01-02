//! A committed movement leaves a single physical custodian. The original
//! command's deadline and controller cannot evict an installed successor.
use super::{owner_move::NativeMove, *};
use crate::canonical_runtime::{Physical, Runtime};
use connect_protocol::{Error, Result};
use rvoip_core::adapter::EndReason;
use std::sync::atomic::Ordering;
mod end;
pub(super) use end::End;

/// A fresh credential replaces the Connection Arc, but cannot transfer
/// cleanup to another physical worker or another Session registration.
fn same_registration<T>(
    prior: &Arc<PhysicalRetirement>,
    current: &Arc<PhysicalRetirement>,
    before: Option<&Arc<T>>,
    after: Option<&Arc<T>>,
) -> bool {
    Arc::ptr_eq(prior, current) && before.zip(after).is_some_and(|(a, b)| Arc::ptr_eq(a, b))
}

fn same_successor(original: &Arc<Connection>, current: &Arc<Connection>) -> bool {
    // The original worker may need to join before registration completes.
    Arc::ptr_eq(original, current)
        || same_registration(
            &original.physical_retirement,
            &current.physical_retirement,
            original.registered_attachment(),
            current.registered_attachment(),
        )
}

impl NativeMove {
    pub(super) fn follow_native_successor(&self, entry: Arc<Connection>) -> Result<()> {
        let runtime = self.runtime.upgrade().ok_or_else(Error::forbidden)?;
        let physical = self
            .allocated
            .get()
            .and_then(|a| a.physical.upgrade())
            .ok_or_else(Error::forbidden)?;
        let id = self.candidate.clone();
        let host = runtime.clone();
        runtime.spawn_native_control(async move {
            let explicit = host
                .await_successor_end(&id, &entry, &physical, std::future::pending())
                .await;
            entry.physical_retirement.before_detach(&host.stop).await;
            if let Some(positive) = explicit {
                positive.release(&host, &id, &entry);
                return;
            }
            // The projection wait may have outlived a complete credential
            // change. Check both registrations again before addressing Core.
            if !host
                .media
                .entry(&id)
                .is_ok_and(|live| same_successor(&entry, &live))
            {
                return;
            }
            if !host.end_successor(&id, &physical).await {
                host.retirement_failed.store(true, Ordering::Release);
                return;
            }
            // Recheck under the registry writer. An ID reused during the
            // adapter join cannot spend this physical owner's cleanup.
            host.media.remove_selected(&id, |live| {
                live.is_some_and(|live| same_successor(&entry, live))
            });
        })
    }
}

impl Runtime {
    /// Whether the moved connection's route is gone.
    async fn end_successor(&self, id: &ConnectionId, physical: &Physical) -> bool {
        // Taken before the call, so that a removal during it is not missed.
        let removed = self
            .native_adapter(physical.binding.transport())
            .ok()
            .and_then(|native| native.route_removal(id));
        if !self.native_connection_live(id) {
            return true;
        }
        let ended = self
            .core
            .end_connection(id.clone(), EndReason::Normal)
            .await;
        self.route_ended(ended, removed, || self.native_connection_live(id))
            .await
    }

    /// Core no longer knows a connection that somebody else is already
    /// ending, a moment before the adapter gives up its route. Wait for that
    /// removal, at most until the deadline of a stopping server. Any other
    /// refusal is final.
    async fn route_ended(
        &self,
        ended: rvoip_core::Result<()>,
        removed: Option<impl std::future::Future<Output = ()>>,
        live: impl Fn() -> bool,
    ) -> bool {
        let refused = match ended {
            Ok(()) => return true,
            Err(error) => error,
        };
        if !live() {
            return true;
        }
        let (rvoip_core::RvoipError::ConnectionNotFound(_), Some(removed)) = (refused, removed)
        else {
            return false;
        };
        tokio::pin!(removed);
        let mut cutoff = None;
        while self.check_custodian_stop_deadline(&mut cutoff).is_ok() {
            tokio::select! { biased;
                _ = &mut removed => return !live(),
                _ = self.stop.cancelled(), if cutoff.is_none() => {},
                _ = tokio::time::sleep_until(cutoff.unwrap_or_else(tokio::time::Instant::now)),
                    if cutoff.is_some() => {},
            }
        }
        false
    }

    pub(in crate::canonical_media) async fn follow_installed_successor(
        &self,
        id: &ConnectionId,
        entry: &Arc<Connection>,
        physical: &Physical,
    ) {
        // Core publishes before the outcome job commits. Wait for the
        // original receipt or a definitive loss without polling metadata.
        let original = &entry.origin;
        loop {
            let Some((deadline, wake)) = original.runtime_successor_change() else {
                return;
            };
            let removed = entry.physical_retirement.changed.notified();
            tokio::pin!(removed);
            removed.as_mut().enable();
            if !self
                .media
                .entry(id)
                .is_ok_and(|live| Arc::ptr_eq(&live, entry))
            {
                return;
            }
            // Core can publish a credential before the registry swaps the
            // Connection. Both installation and refusal signal this token.
            if self.media.credential_install_pending(id, entry) {
                tokio::select! {
                    _ = self.stop.cancelled() => return,
                    _ = physical.lifetime.cancelled() => return,
                    _ = &mut removed => continue,
                }
            }
            if original.runtime_successor_current() != Some(true) {
                return;
            }
            if original.session_offer_live() == Some(true) {
                break;
            }
            let remaining = deadline
                .saturating_mul(1000)
                .saturating_sub(chrono::Utc::now().timestamp_millis());
            if remaining <= 0 {
                return;
            }
            tokio::select! { biased;
                _=self.stop.cancelled()=>return,
                _=physical.lifetime.cancelled()=>return,
                _=&mut removed=>{},
                _=wake=>{},
                _=tokio::time::sleep(std::time::Duration::from_millis(remaining as u64))=>{},
            }
        }
        let native = self.native_adapter(physical.binding.transport()).ok();
        self.follow_live_offer(
            id,
            physical,
            None,
            &entry.physical_retirement,
            native.as_deref(),
            &|| {
                if !self.native_connection_live(id) {
                    return Ok(false);
                }
                // A new credential needs its own lifetime observation. The
                // custodian will re-arm it through the installed entry.
                if !self
                    .media
                    .entry(id)
                    .is_ok_and(|live| Arc::ptr_eq(&live, entry))
                {
                    return Ok(false);
                }
                entry.prepare_lifetime_snapshot(&self.media.store)?;
                Ok(true)
            },
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_core::RvoipError;
    use std::{sync::atomic::AtomicBool, time::Duration};
    use tokio::time::{advance, Instant};
    use tokio_util::sync::CancellationToken;

    #[test]
    fn renewed_credential_keeps_both_physical_and_session_custody() {
        let physical = Arc::new(PhysicalRetirement::default());
        let other = Arc::new(PhysicalRetirement::default());
        // Matching generation numbers never substitute for registration identity.
        let registered = Arc::new(17_u64);
        let stale = Arc::new(17_u64);
        let original = Some(&registered);
        assert!(same_registration(&physical, &physical, original, original));
        assert!(!same_registration(&physical, &other, original, original));
        assert!(!same_registration(
            &physical,
            &physical,
            original,
            Some(&stale)
        ));
        assert!(!same_registration(&physical, &physical, None, original));
        assert!(!same_registration(&physical, &physical, original, None));
    }

    fn runtime() -> (tempfile::TempDir, Arc<Runtime>) {
        let directory = tempfile::tempdir().unwrap();
        let store = connect_store::Store::initialize(
            &directory.path().join("state.sqlite3"),
            Default::default(),
        )
        .unwrap();
        (directory, Runtime::new(Arc::new(store)).unwrap())
    }

    fn already_ending() -> rvoip_core::Result<()> {
        Err(RvoipError::ConnectionNotFound(ConnectionId::from_string(
            "gone",
        )))
    }

    #[tokio::test(start_paused = true)]
    async fn an_end_that_somebody_else_began_waits_for_the_routes_removal() {
        let (_directory, runtime) = runtime();
        let (live, removed) = (AtomicBool::new(true), CancellationToken::new());
        let ended = runtime.route_ended(already_ending(), Some(removed.cancelled()), || {
            live.load(Ordering::Acquire)
        });
        tokio::pin!(ended);
        tokio::select! { biased;
            _ = &mut ended => panic!("the route is still there"),
            _ = advance(Duration::from_secs(600)) => {},
        }
        live.store(false, Ordering::Release);
        removed.cancel();
        assert!(ended.await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_route_that_never_goes_fails_at_the_shutdown_deadline() {
        let (_directory, runtime) = runtime();
        runtime.stop.cancel();
        let begun = Instant::now();
        let never = std::future::pending::<()>();
        assert!(
            !runtime
                .route_ended(already_ending(), Some(never), || true)
                .await
        );
        assert_eq!(begun.elapsed(), Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn any_other_refusal_fails_at_once() {
        let (_directory, runtime) = runtime();
        let begun = Instant::now();
        let refused = Err(RvoipError::InvalidState("native media cleanup unconfirmed"));
        let never = std::future::pending::<()>();
        assert!(!runtime.route_ended(refused, Some(never), || true).await);
        let unknown = None::<std::future::Pending<()>>;
        assert!(
            !runtime
                .route_ended(already_ending(), unknown, || true)
                .await
        );
        assert_eq!(begun.elapsed(), Duration::ZERO);
    }
}
