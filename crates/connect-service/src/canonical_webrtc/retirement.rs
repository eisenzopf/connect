//! The original physical owner and terminal receipt must both join before
//! any durable observation of retirement. A reused connection ID is inert.
use super::*;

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
    pub(super) async fn retire_webrtc(&self, mut owned: Owned) -> Result<()> {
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
                operation.released(self, fact.as_ref()).await?;
                if let Some(token) = retirement {
                    token.committed();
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
                    connection = ?owned.id,
                    code = %error.code,
                    retries = cleanup_retries,
                    previous_code = previous_code.as_deref().unwrap_or("none"),
                    elapsed_ms = cleanup_started.elapsed().as_millis(),
                    "RTC offer cleanup stage"
                );
                return Err(error);
            }
            let store = self.media.store.clone();
            let owner = owned.clone();
            let budget = Duration::from_millis(500);
            let remaining = cleanup_cutoff
                .map(|cutoff| cutoff.saturating_duration_since(Instant::now()))
                .unwrap_or(budget);
            // The same bounded wait covers blocking-pool queueing, SQL and
            // authority admission. It never renews the original stop cutoff.
            let wait = connect_store::AuthorityWait::new(remaining.min(budget));
            let settled = crate::runtime_retention::spawn_blocking(
                crate::runtime_retention::Kind::WebRtcRetirement,
                move || {
                    let mut wake = connect_store::NativeRecoveryWait::default();
                    let settled = store.settle_native_offer_cleanup_recovering(
                        &owner.lease,
                        &Closed(&owner),
                        &wait,
                        &mut wake,
                    );
                    (settled, wake)
                },
            )
            .await;
            let mut wake = None;
            let code = match settled {
                Ok((Ok(()), _)) => {
                    if let Some(token) = &retirement {
                        token.committed();
                    }
                    tracing::debug!(
                        target: "connect_service::runtime_retention",
                        stage = "durable-retirement-recorded",
                        connection = ?owned.id,
                        retries = cleanup_retries,
                        elapsed_ms = cleanup_started.elapsed().as_millis(),
                        "RTC offer cleanup stage"
                    );
                    break;
                }
                // A forbidden or invalid settlement cannot become valid by
                // waiting: end this custodian and report it.
                Ok((Err(error), _))
                    if matches!(error.code.as_str(), "forbidden" | "invalid-request") =>
                {
                    tracing::debug!(
                        target: "connect_service::runtime_retention",
                        stage = "durable-retirement-refused",
                        connection = ?owned.id,
                        code = %error.code,
                        retries = cleanup_retries,
                        elapsed_ms = cleanup_started.elapsed().as_millis(),
                        "RTC offer cleanup stage"
                    );
                    return Err(error);
                }
                Ok((Err(error), released)) => {
                    if error.code == "authority-busy" && released.blocked() {
                        wake = Some(released);
                    }
                    error.code
                }
                Err(_) => "join-error".into(),
            };
            cleanup_retries = cleanup_retries.saturating_add(1);
            // Diagnose the first refusal and code changes, at most eight rows
            // per original owner. This cap bounds logging only, never custody.
            if previous_code.as_ref() != Some(&code) && retry_diagnostics < 8 {
                tracing::debug!(
                    target: "connect_service::runtime_retention",
                    stage = "durable-retirement-retry",
                    connection = ?owned.id,
                    code = %code,
                    retries = cleanup_retries,
                    "RTC offer cleanup stage"
                );
                retry_diagnostics += 1;
            }
            previous_code = Some(code);
            match wake.as_mut() {
                // Busy: park on exactly the contended release. A stop narrows
                // the wait to the custodian's stop cutoff, never a timer.
                Some(released) => {
                    let stops: &[&CancellationToken] = if cleanup_cutoff.is_some() {
                        &[]
                    } else {
                        &[&self.stop]
                    };
                    super::recovery::park(released, stops, cleanup_cutoff).await;
                }
                // Storage-unavailable or a join error has no release source;
                // this keeps its previous bounded retry (left for a decision).
                None => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
        Ok(())
    }
}
