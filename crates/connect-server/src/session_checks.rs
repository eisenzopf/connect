//! Report the phone calls that nobody asks the carrier about, because our own
//! write policy holds the question back. Such a call goes on, but a phone that
//! vanished stays unnoticed (connect-operations.md, "Asking a carrier about a
//! phone call").
use connect_protocol::ReadinessState;
use connect_service::readiness::OperationalReadiness;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub(crate) const COMPONENT: &str = "sip-session-check";
pub(crate) const UNCHECKED: &str = "calls-not-checked";
const CHECKED: &str = "no-check-held-back";

pub(crate) struct Monitor {
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
}
impl Monitor {
    /// `unchecked` is the number of such calls. Only a change of it wakes us.
    pub(crate) fn start(
        mut unchecked: watch::Receiver<usize>,
        readiness: Arc<OperationalReadiness>,
    ) -> Self {
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let task = crate::worker::spawn(
            readiness.clone(),
            "sip-session-check-monitor",
            stop.clone(),
            async move {
                let mut before = 0;
                loop {
                    let calls = *unchecked.borrow_and_update();
                    report(&readiness, before, calls);
                    before = calls;
                    tokio::select! {
                        biased;
                        _ = stopped.cancelled() => return Ok(()),
                        changed = unchecked.changed() => if changed.is_err() {
                            // The listener is gone, and its calls with it.
                            report(&readiness, before, 0);
                            stopped.cancelled().await;
                            return Ok(());
                        }
                    }
                }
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

/// The status names the fact and the log the number: a reason is a stable code.
fn report(readiness: &OperationalReadiness, before: usize, calls: usize) {
    if calls > 0 {
        tracing::warn!(
            calls,
            before,
            "Phone calls are not being checked: our own write policy holds the question to the carrier back"
        );
        // Calls and other work go on, so this must not close the health check.
        readiness.refused(COMPONENT, UNCHECKED);
    } else {
        if before > 0 {
            tracing::info!(before, "Every phone call can be checked again");
        }
        readiness.set(COMPONENT, ReadinessState::Ready, CHECKED);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unchecked_calls_show_in_the_status_until_none_is_left() {
        let readiness = Arc::new(OperationalReadiness::default());
        let (calls, unchecked) = watch::channel(0);
        let monitor = Monitor::start(unchecked, readiness.clone());
        let shows = |reason: &'static str| {
            let readiness = readiness.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let status = readiness.snapshot();
                        if let Some(found) = status
                            .components
                            .iter()
                            .find(|c| c.component == COMPONENT && c.reason == reason)
                        {
                            return (found.state, status.state);
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the status follows the count")
            }
        };
        assert_eq!(shows(CHECKED).await.0, ReadinessState::Ready);
        calls.send(2).unwrap();
        // The server as a whole stays ready: its calls go on.
        assert_eq!(
            shows(UNCHECKED).await,
            (ReadinessState::Degraded, ReadinessState::Ready)
        );
        calls.send(0).unwrap();
        assert_eq!(shows(CHECKED).await.0, ReadinessState::Ready);
        monitor.shutdown().await.unwrap();
    }
}
