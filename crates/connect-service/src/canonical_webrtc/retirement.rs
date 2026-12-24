//! The original physical owner and terminal receipt must both join before
//! any durable observation of retirement. A reused connection ID is inert.
use super::*;
use connect_store::{AuthorityWait, NativeRecoveryWait};

fn unconfirmed() -> Error {
    Error::new(
        "shutdown-incomplete",
        "Original RTC retirement is not confirmed",
    )
}

impl Owned {
    async fn join_original(&mut self, runtime: &Runtime) -> Result<()> {
        // Release the quarantine permit before the controller drains.
        drop(self.quarantined.take());
        let driver = match &self.attempt {
            Some(original) => original.shutdown().await,
            None => Ok(()),
        };
        let physical = match &self.binding {
            Some(binding) => binding.shutdown().await.map_err(|_| unconfirmed()),
            None => Ok(()),
        };
        // Preserve an earlier failure while still joining the exact route.
        // An unreserved attempt cannot claim another owner's adapter entry.
        if self.reserved {
            let host = runtime.webrtc.get().ok_or_else(unconfirmed)?;
            let id = self.id.as_ref().ok_or_else(unconfirmed)?;
            let binding = self.binding.as_ref().ok_or_else(unconfirmed)?;
            host.adapter()
                .end_original_binding(id.clone(), binding, EndReason::Normal)
                .await
                .map_err(|_| unconfirmed())?;
            if host.adapter().is_connection_live(id) {
                return Err(unconfirmed());
            }
        }
        driver.and(physical).map_err(|_| unconfirmed())
    }
}

fn unrecorded(id: Option<&ConnectionId>, cause: &str, retries: u64) {
    tracing::warn!(
        target: "connect_service::runtime_retention",
        stage = "durable-retirement-unrecorded",
        connection = ?id,
        cause,
        retries,
        "RTC media is released but its retirement is not recorded; the next start settles it"
    );
}

// Retirement retains only the original attempt identity after physical close.
// A quarantined resource plan is single-owner Send state and must not be shared
// merely to record an already observed retirement.
struct Retired {
    lease: Arc<NativeOfferLease>,
    id: Option<ConnectionId>,
}
struct Closed<'a>(&'a Retired);
impl NativeOfferRuntimeObservation for Closed<'_> {
    fn observe(&self) -> Result<NativeOfferObservation> {
        let a = &self.0.lease;
        Ok(NativeOfferObservation::Retired {
            runtime_connection_id: a.runtime_connection_id().into(),
            generation: a.generation(),
        })
    }
}

impl Runtime {
    pub(super) async fn retire_webrtc(
        &self,
        mut owned: Owned,
        explicit_end: Option<Box<dyn crate::canonical_native_streams::end::Claim>>,
    ) -> Result<()> {
        owned.join_original(self).await?;
        if let (Some(id), Some(entry)) = (&owned.id, &owned.entry) {
            entry.physical_retirement.before_detach(&self.stop).await;
            self.media.remove_physical(id, &entry.physical_retirement);
        }
        let Some(lease) = owned.lease.take() else {
            return Ok(());
        };
        let retirement = owned.entry.as_ref().map(|e| e.physical_retirement.clone());
        let lease = match lease {
            OfferAttempt::Session(operation) => {
                // The exact ticket, never a fresh ID lookup, identifies the
                // retired attachment. A failed preparation may have none.
                let (fact, settlement) = owned
                    .transport
                    .take()
                    .map(|offer| offer.released(self))
                    .transpose()?
                    .unwrap_or_default();
                // An end command waits in its own worker, never here.
                operation.released(self, fact.as_ref(), None).await?;
                if let Some(token) = retirement {
                    token.committed();
                }
                if let (Some(claim), Some(fact)) = (explicit_end, fact) {
                    claim.released(fact);
                }
                if let Some(held) = settlement {
                    held.committed();
                }
                return Ok(());
            }
            OfferAttempt::Private(lease) => lease,
        };
        let retired = Retired {
            lease,
            id: owned.id.take(),
        };
        // Physical shutdown and absence were checked above. Drop any remaining
        // unactivated plan before sharing immutable retirement custody.
        drop(owned);
        let owned = Arc::new(retired);
        let store = self.media.store.clone();
        let id = owned.id.clone();
        self.record_retirement(id.as_ref(), move |wait, wake| {
            store.settle_native_offer_cleanup_recovering(&owned.lease, &Closed(&owned), wait, wake)
        })
        .await?;
        if let Some(token) = &retirement {
            token.committed();
        }
        Ok(())
    }

    /// Keep one original settlement until it is recorded, refused for good or
    /// cut off by a stop. `settle` is one whole bounded Store attempt.
    async fn record_retirement<F>(&self, id: Option<&ConnectionId>, settle: F) -> Result<()>
    where
        F: Fn(&AuthorityWait, &mut NativeRecoveryWait) -> Result<()> + Send + Sync + 'static,
    {
        let settle = Arc::new(settle);
        let mut cleanup_cutoff = None;
        let cleanup_started = Instant::now();
        let mut cleanup_retries = 0_u64;
        let mut previous_code: Option<String> = None;
        let mut retry_diagnostics = 0_u8;
        loop {
            if let Err(error) = self.check_custodian_stop_deadline(&mut cleanup_cutoff) {
                tracing::debug!(
                    target: "connect_service::runtime_retention",
                    stage = "durable-retirement-stop-cutoff",
                    connection = ?id,
                    code = %error.code,
                    retries = cleanup_retries,
                    previous_code = previous_code.as_deref().unwrap_or("none"),
                    elapsed_ms = cleanup_started.elapsed().as_millis(),
                    "RTC offer cleanup stage"
                );
                return Err(error);
            }
            let settle = settle.clone();
            let budget = Duration::from_millis(500);
            let cutoff = cleanup_cutoff;
            let settled = crate::runtime_retention::spawn_blocking(
                crate::runtime_retention::Kind::WebRtcRetirement,
                move || {
                    // The bounded wait covers SQL and authority admission. It
                    // starts here, so a queued blocking pool cannot use it up,
                    // and it never renews the original stop cutoff.
                    let wait = AuthorityWait::new(cutoff.map_or(budget, |cutoff| {
                        cutoff.saturating_duration_since(Instant::now()).min(budget)
                    }));
                    let mut wake = NativeRecoveryWait::default();
                    let settled = settle(&wait, &mut wake);
                    (settled, wake)
                },
            )
            .await;
            let mut wake;
            let code = match settled {
                Ok((Ok(()), _)) => {
                    tracing::debug!(
                        target: "connect_service::runtime_retention",
                        stage = "durable-retirement-recorded",
                        connection = ?id,
                        retries = cleanup_retries,
                        elapsed_ms = cleanup_started.elapsed().as_millis(),
                        "RTC offer cleanup stage"
                    );
                    return Ok(());
                }
                // A forbidden or invalid settlement cannot become valid by
                // waiting: end this custodian and report it.
                Ok((Err(error), _))
                    if matches!(error.code.as_str(), "forbidden" | "invalid-request") =>
                {
                    tracing::debug!(
                        target: "connect_service::runtime_retention",
                        stage = "durable-retirement-refused",
                        connection = ?id,
                        code = %error.code,
                        retries = cleanup_retries,
                        elapsed_ms = cleanup_started.elapsed().as_millis(),
                        "RTC offer cleanup stage"
                    );
                    return Err(error);
                }
                // Busy: the attempt left the release it lost to.
                Ok((Err(error), released))
                    if error.code == "authority-busy" && released.blocked() =>
                {
                    wake = released;
                    error.code
                }
                // Nothing announces when storage returns, or when any other
                // refusal without a release would end. The media and local
                // custody are already released, so claim no retirement: the
                // leg stays fenced and the next start settles it.
                Ok((Err(error), _)) => {
                    unrecorded(id, &error.code, cleanup_retries);
                    return Err(error);
                }
                Err(_) => {
                    unrecorded(id, "join-error", cleanup_retries);
                    return Err(Error::storage());
                }
            };
            cleanup_retries = cleanup_retries.saturating_add(1);
            // Diagnose the first refusal and code changes, at most eight rows
            // per original owner. This cap bounds logging only, never custody.
            if previous_code.as_ref() != Some(&code) && retry_diagnostics < 8 {
                tracing::debug!(
                    target: "connect_service::runtime_retention",
                    stage = "durable-retirement-retry",
                    connection = ?id,
                    code = %code,
                    retries = cleanup_retries,
                    "RTC offer cleanup stage"
                );
                retry_diagnostics += 1;
            }
            previous_code = Some(code);
            // Park on exactly the contended release. A stop narrows the wait to
            // the custodian's stop cutoff, never a timer.
            let stops: &[&CancellationToken] = if cleanup_cutoff.is_some() {
                &[]
            } else {
                &[&self.stop]
            };
            super::recovery::park(&mut wake, stops, cleanup_cutoff).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_store::{AuthorityGuardSet, AuthorityMode, AuthorityScope};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    };

    const WATCHDOG: Duration = Duration::from_secs(10);

    fn fixture() -> (tempfile::TempDir, Arc<Store>, Arc<Runtime>) {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(&directory.path().join("state.sqlite3"), Default::default()).unwrap(),
        );
        let runtime = Runtime::new(store.clone()).unwrap();
        (directory, store, runtime)
    }
    fn scope(mode: AuthorityMode) -> AuthorityScope {
        AuthorityScope::identity("rtc-retirement-owner", mode).unwrap()
    }
    fn hold(store: &Store) -> Arc<AuthorityGuardSet> {
        store
            .try_acquire_authority(&[scope(AuthorityMode::Read)])
            .unwrap()
    }
    /// One real Store attempt that another reader of the same identity refuses.
    fn contend(store: &Store, wake: &mut NativeRecoveryWait) -> Result<()> {
        wake.recording(|| {
            store
                .try_acquire_authority(&[scope(AuthorityMode::Write)])
                .map(drop)
        })
    }

    #[tokio::test]
    async fn a_terminal_refusal_ends_the_custodian_after_one_attempt() {
        let (_directory, _store, runtime) = fixture();
        for code in ["forbidden", "invalid-request"] {
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let ended = runtime.record_retirement(None, move |_, _| {
                seen.fetch_add(1, Ordering::SeqCst);
                Err(Error::new(code, "terminal settlement refusal"))
            });
            let error = tokio::time::timeout(WATCHDOG, ended)
                .await
                .expect("a terminal refusal must end the custodian")
                .unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn a_busy_settlement_parks_until_its_release_without_a_timer() {
        let (_directory, store, runtime) = fixture();
        let held = hold(&store);
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let refused = Arc::new(tokio::sync::Notify::new());
        let first = refused.clone();
        let recorded = runtime.record_retirement(None, move |_, wake| {
            seen.fetch_add(1, Ordering::SeqCst);
            let result = contend(&store, wake);
            first.notify_one();
            result
        });
        tokio::pin!(recorded);
        tokio::select! {
            result = &mut recorded => panic!("settled while its lock was held: {result:?}"),
            _ = refused.notified() => {}
        }
        // From the first refusal: longer than three periods of the timer this
        // park replaced. An absence can only be observed over a window.
        tokio::select! {
            result = &mut recorded => panic!("settled while its lock was held: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(900)) => {}
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "an idle park never retries"
        );
        drop(held);
        tokio::time::timeout(WATCHDOG, recorded)
            .await
            .expect("the release must wake the parked custodian")
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_release_between_the_refused_settlement_and_its_park_is_kept() {
        let (_directory, store, runtime) = fixture();
        let held = Mutex::new(Some(hold(&store)));
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let recorded = runtime.record_retirement(None, move |_, wake| {
            seen.fetch_add(1, Ordering::SeqCst);
            let result = contend(&store, wake);
            // The holder leaves after the refusal, before the custodian parks.
            drop(held.lock().unwrap().take());
            result
        });
        tokio::time::timeout(WATCHDOG, recorded)
            .await
            .expect("the armed release must not be lost")
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_stop_moves_the_park_to_the_custodian_cutoff() {
        let (_directory, store, runtime) = fixture();
        let held = hold(&store);
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let refused = Arc::new(tokio::sync::Notify::new());
        let first = refused.clone();
        let recorded = runtime.record_retirement(None, move |_, wake| {
            seen.fetch_add(1, Ordering::SeqCst);
            let result = contend(&store, wake);
            first.notify_one();
            result
        });
        tokio::pin!(recorded);
        // Stop only once the first attempt has been refused.
        tokio::select! {
            result = &mut recorded => panic!("settled while its lock was held: {result:?}"),
            _ = refused.notified() => {}
        }
        let stopped = Instant::now();
        runtime.stop.cancel();
        let error = tokio::time::timeout(WATCHDOG, recorded)
            .await
            .expect("a stop must bound the parked custodian")
            .unwrap_err();
        assert_eq!(error.code, "shutdown-incomplete");
        assert!(stopped.elapsed() >= Duration::from_secs(3));
        // One attempt before the stop and one after it; then only the cutoff.
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        drop(held);
    }

    /// Without a recorded release there is nothing to wait for, so a second
    /// attempt is never made and no retirement is claimed.
    #[tokio::test]
    async fn a_refusal_without_a_release_or_a_lost_attempt_ends_the_custodian_unrecorded() {
        let (_directory, _store, runtime) = fixture();
        for refusal in [Some("storage-unavailable"), Some("authority-busy"), None] {
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let recorded = runtime.record_retirement(None, move |_, _| {
                seen.fetch_add(1, Ordering::SeqCst);
                let code = refusal.expect("the attempt itself is lost");
                Err(Error::new(code, "no release is recorded"))
            });
            let error = tokio::time::timeout(WATCHDOG, recorded)
                .await
                .expect("a refusal without a release must end the custodian")
                .unwrap_err();
            assert_eq!(error.code, refusal.unwrap_or("storage-unavailable"));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    /// Time spent queued for a blocking thread is not the attempt's own.
    #[test]
    fn a_queued_settlement_keeps_its_whole_wait() {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (_directory, store, runtime) = fixture();
                let (entered, running) = std::sync::mpsc::channel();
                let busy = tokio::task::spawn_blocking(move || {
                    entered.send(()).unwrap();
                    std::thread::sleep(Duration::from_millis(700));
                });
                running.recv_timeout(WATCHDOG).unwrap();
                runtime
                    .record_retirement(None, move |wait, _| {
                        store
                            .acquire_authority(&[scope(AuthorityMode::Write)], wait)
                            .map(drop)
                    })
                    .await
                    .expect("the queue must not use up the attempt");
                busy.await.unwrap();
            });
    }
}
