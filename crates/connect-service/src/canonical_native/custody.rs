//! Wait on the actual physical endpoint, lifetime publication and Core
//! selection. An unavailable projection keeps custody and retries with
//! backoff. Only confirmed retirement or withdrawal ends the original.
use super::*;
use crate::canonical_media::PhysicalRetirement;
use rvoip_core::staged_streams::metadata_release;
use rvoip_uctp::v2::native::CanonicalNativeAdapter;
use tokio_util::sync::CancellationToken;
mod cleanup;
pub(super) use cleanup::Cleanup;

const RECOVERY: Duration = Duration::from_secs(30);
const RETRY: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Retry(u32);

impl Retry {
    /// Signed membership, physical removal and selection are all latched.
    /// A settled owner with all three watches needs only the real expiry.
    fn next(
        &mut self,
        settled: bool,
        exact_route: bool,
        expires: Option<i64>,
        now: i64,
    ) -> Duration {
        if settled && exact_route {
            if let Some(at) = expires {
                self.0 = 0;
                return Duration::from_millis(at.saturating_sub(now).max(1) as u64);
            }
        }
        self.delay(settled, expires, now)
    }

    fn delay(&mut self, settled: bool, expires: Option<i64>, now: i64) -> Duration {
        if !settled {
            let delay = RETRY * (1 << self.0.min(4));
            self.0 = self.0.saturating_add(1);
            return delay;
        }
        self.0 = 0;
        expires.map_or(RECOVERY, |at| {
            let remaining = at.saturating_sub(now).max(1);
            Duration::from_millis(remaining as u64).min(RECOVERY)
        })
    }
}

async fn wait_for<T: std::future::Future<Output = ()>>(signal: Option<T>) {
    match signal {
        Some(signal) => signal.await,
        None => std::future::pending().await,
    }
}

async fn observe_registration(
    current: bool,
    attempt: impl std::future::Future<Output = bool>,
) -> (bool, metadata_release::Refused) {
    if !current {
        return (false, metadata_release::Refused::default());
    }
    let (registered, refused) = metadata_release::recording_async(attempt).await;
    if registered {
        // Ignore intermediate contention after a complete observation.
        (true, metadata_release::Refused::default())
    } else {
        (false, refused)
    }
}

impl Runtime {
    pub(super) async fn follow_native_offer(
        &self,
        native: &CanonicalNativeAdapter,
        id: &ConnectionId,
        physical: &Physical,
        cancel: Option<&CancellationToken>,
        retirement: Option<&Arc<PhysicalRetirement>>,
    ) {
        let Some(retirement) = retirement else { return };
        self.follow_live_offer(id, physical, cancel, retirement, Some(native), &|| {
            Ok(native.is_connection_live(id))
        })
        .await
    }

    /// Adapter liveness and the exact selected registry incarnation are
    /// independent checks. The WebRTC caller also awaits driver completion.
    pub(crate) async fn follow_live_offer(
        &self,
        id: &ConnectionId,
        physical: &Physical,
        cancel: Option<&CancellationToken>,
        retirement: &Arc<PhysicalRetirement>,
        adapter: Option<&CanonicalNativeAdapter>,
        live: &(dyn Fn() -> Result<bool> + Sync),
    ) {
        let mut reconciled = None;
        let mut retry = Retry::default();
        // Route removal, unlike cancellation, is published only after the
        // original adapter has actually erased that incarnation.
        let route = adapter.and_then(|a| a.route_removal(id));
        let latched = route.is_some();
        let removed = wait_for(route);
        tokio::pin!(removed);
        loop {
            // Arm first. A credential swap keeps the physical token and
            // replaces both the origin and its lifetime subscription.
            let replaced = retirement.changed.notified();
            tokio::pin!(replaced);
            replaced.as_mut().enable();
            let Ok(entry) = self.media.entry(id) else {
                return;
            };
            if !Arc::ptr_eq(&entry.physical_retirement, retirement) {
                return;
            }
            // The notification above was armed before checking the slot.
            // An arriving End cannot be lost while observing this route.
            if retirement.end.pending() {
                return;
            }
            let (offer_expiry, lifetime) = entry.observe_lifetime();
            let session = SessionId::from_string(entry.origin.session_id());
            let selection = self.core.staged_media_selection_clock(&session).ok();
            let mut changed = selection
                .as_ref()
                .map(|s| Box::pin(s.notifier().notified_owned()));
            if let Some(future) = &mut changed {
                future.as_mut().enable();
            }
            if self.stop.is_cancelled()
                || cancel.is_some_and(CancellationToken::is_cancelled)
                || physical.lifetime.is_cancelled()
            {
                return;
            }
            let current = match live().and_then(|active| {
                if active {
                    self.media.connection_custody_current(&entry.origin)
                } else {
                    Ok(false)
                }
            }) {
                Ok(false) => return,
                Err(error) if error.code == "forbidden" => {
                    // The Store may publish the verified successor before
                    // the service swaps entries. Never treat a credential
                    // handoff on this same physical as a request to end it.
                    if self.media.credential_install_pending(id, &entry) {
                        drop(entry);
                        tokio::select! {
                            biased;
                            _ = self.stop.cancelled() => return,
                            _ = physical.lifetime.cancelled() => return,
                            _ = &mut removed => return,
                            _ = wait_for(cancel.map(CancellationToken::cancelled)) => return,
                            _ = &mut replaced => reconciled = None,
                        }
                        continue;
                    }
                    if self.media.entry(id).is_ok_and(|installed| {
                        Arc::ptr_eq(&installed.physical_retirement, retirement)
                            && !Arc::ptr_eq(&installed, &entry)
                    }) {
                        reconciled = None;
                        continue;
                    }
                    return;
                }
                Err(_) => false,
                Ok(true) => true,
            };
            let expires = entry
                .principal
                .expires_at
                .map(|t| t.timestamp_millis())
                .into_iter()
                .chain(offer_expiry)
                .min();
            if expires.is_some_and(|until| until <= chrono::Utc::now().timestamp_millis()) {
                return;
            }
            // A sleeping task retains no old credential view or SQL reader.
            drop(entry);
            // A busy Core metadata lock arms its own release epoch during
            // this observation. A prior release cannot satisfy a newer pass.
            let (registered, refused) = observe_registration(
                current,
                self.reconcile_connection_role_generation(id, &mut reconciled),
            )
            .await;
            let settled = registered && lifetime.is_some() && changed.is_some();
            let delay = retry.next(
                settled,
                latched && offer_expiry.is_some(),
                expires,
                chrono::Utc::now().timestamp_millis(),
            );
            tokio::select! {
                biased;
                _=self.stop.cancelled()=>return,
                _=physical.lifetime.cancelled()=>return,
                _=&mut removed=>return,
                _=wait_for(cancel.map(CancellationToken::cancelled))=>return,
                // A replacement and a role wake can arrive together. A
                // selected replacement also needs a fresh role observation.
                _=&mut replaced=>reconciled=None,
                // A role-only change withdraws packet permissions while
                // leaving the physical lifetime publication unchanged.
                _=wait_for(lifetime)=>reconciled=None,
                _=wait_for(changed)=>{},
                _=refused.released(),if !settled=>{},
                _=tokio::time::sleep(delay)=>{},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pending_registration_tracks_only_its_refused_resource() {
        use metadata_release::ReleaseMutex;
        let current = ReleaseMutex::new(());
        let other = ReleaseMutex::new(());
        let original = current.lock().unwrap();
        let (_, pending) = observe_registration(true, async { current.try_lock().is_ok() }).await;
        assert_eq!(pending.len(), 1);
        let released = pending.released();
        tokio::pin!(released);
        drop(other.lock().unwrap());
        tokio::select! {biased;
            _=&mut released=>panic!("unrelated metadata woke the attempt"),
            _=tokio::task::yield_now()=>{},
        }
        let (_, early) = observe_registration(true, async { current.try_lock().is_ok() }).await;
        drop(original);
        tokio::time::timeout(Duration::from_millis(100), released)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_millis(100), early.released())
            .await
            .unwrap();
        let (settled, none) =
            observe_registration(true, async { current.try_lock().is_ok() }).await;
        assert!(settled && none.is_empty());
        let (settled, none) =
            observe_registration(false, async { panic!("invalidated owner") }).await;
        assert!(!settled && none.is_empty());
    }

    #[test]
    fn complete_signed_watches_wait_for_the_real_expiry() {
        let mut retry = Retry::default();
        let deadline = Some(3_600_000);
        assert_eq!(
            retry.next(true, true, deadline, 0),
            Duration::from_secs(3600)
        );
        assert_eq!(retry.next(true, false, deadline, 0), RECOVERY);
        assert_eq!(retry.next(false, true, deadline, 0), RETRY);
        assert_eq!(
            retry.next(true, true, deadline, 3_599_952),
            Duration::from_millis(48)
        );
        assert_eq!(retry.next(false, true, deadline, 0), RETRY);
    }

    #[test]
    fn only_pending_reconciliation_uses_short_retries_and_expiry_precedes_recovery() {
        let mut retry = Retry::default();
        assert_eq!(retry.delay(true, None, 0), RECOVERY);
        assert_eq!(retry.delay(true, Some(900), 829), Duration::from_millis(71));
        assert_eq!(retry.delay(false, None, 0), RETRY);
        assert_eq!(retry.delay(false, None, 0), RETRY * 2);
        for _ in 0..100 {
            assert!(retry.delay(false, None, 0) <= RETRY * 16);
        }
        assert_eq!(retry.delay(true, Some(i64::MAX), 0), RECOVERY);
        assert_eq!(retry.delay(false, None, 0), RETRY);
    }

    #[tokio::test(start_paused = true)]
    async fn physical_refresh_and_selection_changes_during_reconciliation_are_not_lost() {
        let physical = PhysicalRetirement::default();
        let changed = physical.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let clock = rvoip_core::staged_streams::subscription_plan::SelectionChangeSignal::default();
        let mut selected = Box::pin(clock.notifier().notified_owned());
        selected.as_mut().enable();
        let start = tokio::time::Instant::now();
        physical.changed.notify_waiters();
        clock.notify_waiters();
        tokio::time::timeout(RETRY, changed).await.unwrap();
        tokio::time::timeout(RETRY, wait_for(Some(selected)))
            .await
            .unwrap();
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
}
