//! Observe the upstream registration lease; never infer readiness from process health.
use connect_protocol::ReadinessState;
use connect_service::readiness::OperationalReadiness;
use rvoip_sip::{RegistrationHandle, RegistrationInfo, RegistrationStatus, UnifiedCoordinator};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub(crate) struct Monitor {
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
}
impl Monitor {
    pub(crate) fn start(
        coordinator: Arc<UnifiedCoordinator>,
        handle: RegistrationHandle,
        readiness: Arc<OperationalReadiness>,
    ) -> Self {
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        readiness.set(
            "sip-registration",
            ReadinessState::Uncertain,
            "awaiting-observation",
        );
        let task = crate::worker::spawn(
            readiness.clone(),
            "sip-registration-monitor",
            stop.clone(),
            async move {
                // Subscribe first. A refresh that races the initial read is
                // retained, including when it commits before the first await.
                let Some(mut events) = RegistrationEvents::subscribe(&coordinator, &handle) else {
                    readiness.set(
                        "sip-registration",
                        ReadinessState::Unavailable,
                        "registration-not-active",
                    );
                    return Ok(());
                };
                let mut deadline = None;
                loop {
                    let event = tokio::select! {
                        biased;
                        _ = cancelled.cancelled() => break,
                        event = events.next(deadline, || coordinator.registration_info(&handle)) => event,
                    };
                    match event {
                        RegistrationEvent::Observed(Ok(info)) => {
                            let (state, reason) = classify(&info);
                            // Keep even a just-crossed deadline if we classified
                            // this sample as current. Never strand a Ready state.
                            deadline = match state {
                                ReadinessState::Ready | ReadinessState::Degraded => {
                                    lease_deadline(&info)
                                }
                                _ => None,
                            };
                            readiness.set("sip-registration", state, reason);
                        }
                        RegistrationEvent::Observed(Err(_)) => {
                            readiness.set(
                                "sip-registration",
                                ReadinessState::Uncertain,
                                "registration-observation-unavailable",
                            );
                            deadline = None;
                        }
                        RegistrationEvent::Expired => {
                            readiness.set(
                                "sip-registration",
                                ReadinessState::Unavailable,
                                "registration-lease-expired-or-unknown",
                            );
                            deadline = None;
                        }
                        RegistrationEvent::Retired => {
                            readiness.set(
                                "sip-registration",
                                ReadinessState::Unavailable,
                                "registration-not-active",
                            );
                            return Ok(());
                        }
                    }
                }
                readiness.set("sip-registration", ReadinessState::Unavailable, "stopped");
                Ok(())
            },
        );
        Self {
            stop,
            task: Some(task),
        }
    }
    pub(crate) async fn shutdown(mut self) -> anyhow::Result<()> {
        self.stop.cancel();
        crate::worker::drain(
            self.task.take().into_iter().collect(),
            Duration::from_secs(2),
        )
        .await
    }
}
impl Drop for Monitor {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub(crate) fn lease_deadline(info: &RegistrationInfo) -> Option<std::time::Instant> {
    info.registered_at?
        .checked_add(Duration::from_secs(info.accepted_expires_secs?.into()))
}

pub(crate) enum RegistrationEvent<T> {
    Observed(T),
    Expired,
    Retired,
}

/// One original registration. Committed changes are hints to read the
/// authoritative snapshot. Cancellation belongs to its exact SIP lifetime.
pub(crate) struct RegistrationEvents {
    changes: watch::Receiver<()>,
    retired: watch::Receiver<bool>,
    read_due: bool,
}

impl RegistrationEvents {
    pub(crate) fn subscribe(
        coordinator: &UnifiedCoordinator,
        handle: &RegistrationHandle,
    ) -> Option<Self> {
        let (changes, retired) = coordinator.registration_changes(handle)?;
        Some(Self {
            changes,
            retired,
            read_due: true,
        })
    }

    fn ended(&self) -> bool {
        *self.retired.borrow() || !matches!(self.retired.has_changed(), Ok(false))
    }

    /// Keep the accepted lease's original deadline armed during dialog
    /// queries as well as idle waits. No refresh is triggered by elapsed
    /// time alone. A superseding commit discards an in-flight snapshot.
    pub(crate) async fn next<T, F, Fut>(
        &mut self,
        deadline: Option<std::time::Instant>,
        mut read: F,
    ) -> RegistrationEvent<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = T>,
    {
        loop {
            if self.ended() {
                return RegistrationEvent::Retired;
            }
            let observed = tokio::select! {
                biased;
                _ = self.retired.changed() => return RegistrationEvent::Retired,
                _ = async {
                    match deadline {
                        Some(at) => tokio::time::sleep_until(at.into()).await,
                        None => std::future::pending().await,
                    }
                } => return RegistrationEvent::Expired,
                change = self.changes.changed() => {
                    if change.is_err() {
                        return RegistrationEvent::Retired;
                    }
                    self.read_due = true;
                    continue;
                }
                value = async { read().await }, if self.read_due => value,
            };
            // A transition can commit in the very poll that resolves read().
            if self.ended() {
                return RegistrationEvent::Retired;
            }
            if deadline.is_some_and(|at| at <= std::time::Instant::now()) {
                return RegistrationEvent::Expired;
            }
            match self.changes.has_changed() {
                Ok(true) => continue,
                Err(_) => return RegistrationEvent::Retired,
                Ok(false) => {
                    self.read_due = false;
                    return RegistrationEvent::Observed(observed);
                }
            }
        }
    }
}

/// Even a stale upstream Registered flag must not outlive its accepted lease.
fn classify(info: &RegistrationInfo) -> (ReadinessState, &'static str) {
    let fresh = lease_deadline(info).is_some_and(|at| at > std::time::Instant::now());
    match info.status {
        RegistrationStatus::Registered if fresh => {
            (ReadinessState::Ready, "registration-lease-current")
        }
        RegistrationStatus::Registered => (
            ReadinessState::Unavailable,
            "registration-lease-expired-or-unknown",
        ),
        RegistrationStatus::Registering if fresh => {
            (ReadinessState::Degraded, "registration-refresh-pending")
        }
        RegistrationStatus::Registering => (
            ReadinessState::Uncertain,
            "registration-pending-without-current-lease",
        ),
        RegistrationStatus::Failed => (ReadinessState::Unavailable, "registration-failed"),
        _ => (ReadinessState::Unavailable, "registration-not-active"),
    }
}

#[cfg(test)]
mod tests;
