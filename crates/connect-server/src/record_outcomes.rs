//! Bounded supervised finalization. The Store terminal intent is authoritative;
//! this worker can stop/restart without inventing a new document or losing it.
use connect_service::Service;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
pub(crate) struct Worker {
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
}
impl Worker {
    pub(crate) fn start(service: Arc<Service>) -> Self {
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let task = crate::worker::spawn(
            service.readiness.clone(),
            "session-records",
            stop.clone(),
            drive(service, cancelled),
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
            Duration::from_secs(5),
        )
        .await
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

const RETRY: Duration = Duration::from_secs(1);
const RECOVER: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Updates(tokio::sync::Notify);

impl connect_store::StoreChangeSignal for Updates {
    fn changed(&self, change: &connect_store::StoreChange) {
        if matches!(change, connect_store::StoreChange::RecordWork) {
            self.0.notify_one();
        }
    }
}

/// The initial read is also restart recovery. Register first so a commit
/// during that read, finalization or deadline selection stays pending.
async fn drive(service: Arc<Service>, stop: CancellationToken) -> anyhow::Result<()> {
    use tokio::time::Instant;
    let updates = Arc::new(Updates::default());
    let signal: Arc<dyn connect_store::StoreChangeSignal> = updates.clone();
    service.store.register_store_changes(&signal)?;
    let mut history = connect_store::RuntimeHistoryCursor::default();
    let mut records_due = Instant::now();
    let mut history_due = records_due;
    let mut records_ok = true;
    let mut history_ok = true;
    let mut previous = None;
    let ephemeral = service.store.is_ephemeral();
    while !stop.is_cancelled() {
        if Instant::now() >= records_due {
            let delay = record_batch(&service).await?;
            records_ok = delay.is_some();
            records_due = Instant::now() + delay.unwrap_or(RETRY);
        }
        if ephemeral && Instant::now() >= history_due && !stop.is_cancelled() {
            // Ephemeral artifact/history retention is separate maintenance.
            // A history tick never initiates a record query.
            let store = service.store.clone();
            let (cursor, result) = tokio::task::spawn_blocking(move || {
                let result = store
                    .sweep_runtime_history(&mut history)
                    .and_then(|()| store.sweep_expired_artifact_payloads(16).map(|_| ()));
                (history, result)
            })
            .await?;
            history = cursor;
            history_ok = result.is_ok() || result.is_err_and(|e| e.code == "authority-busy");
            history_due = Instant::now() + RETRY;
        }
        let healthy = records_ok && history_ok;
        if previous != Some(healthy) {
            let (state, reason) = if healthy {
                (
                    connect_protocol::ReadinessState::Ready,
                    "record-worker-running",
                )
            } else {
                (
                    connect_protocol::ReadinessState::Degraded,
                    "record-store-unconfirmed",
                )
            };
            service.readiness.set("session-records", state, reason);
            previous = Some(healthy);
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = updates.0.notified(), if records_ok => records_due = Instant::now(),
            _ = tokio::time::sleep_until(records_due) => {},
            _ = tokio::time::sleep_until(history_due), if ephemeral => {},
        }
    }
    Ok(())
}

fn delay_until(due: Option<i64>, now_ms: i64) -> Duration {
    // Wall time can change and notifications are hints. Even in the
    // absence of both, periodically rediscover unfinished durable work.
    due.map_or(RECOVER, |t| {
        let ms = t.saturating_mul(1000).saturating_sub(now_ms);
        Duration::from_millis(ms.max(0) as u64).min(RECOVER)
    })
}

async fn record_batch(service: &Service) -> anyhow::Result<Option<Duration>> {
    let store = service.store.clone();
    let Ok(due) = tokio::task::spawn_blocking(move || store.next_record_work()).await? else {
        return Ok(None);
    };
    let delay = delay_until(due, chrono::Utc::now().timestamp_millis());
    if !delay.is_zero() {
        return Ok(Some(delay));
    }
    let finalized = service.finalize_record_outcomes(32).await;
    let expired = service.expire_record_outcomes(32).await;
    match (finalized, expired) {
        (Ok(batch), Ok(retention)) if batch.failed == 0 && retention.failed == 0 => {
            // Re-read after every nonempty batch, including the last one.
            // A no-progress attempt gets a bounded delay, never a spin.
            let progressed = batch.stored > 0 || retention.stored > 0;
            Ok(Some(if progressed { Duration::ZERO } else { RETRY }))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_store::{StoreChange, StoreChangeSignal};

    #[test]
    fn deadline_includes_subsecond_delay_and_bounded_missed_signal_recovery() {
        assert_eq!(delay_until(Some(23), 22501), Duration::from_millis(499));
        assert_eq!(delay_until(Some(23), 23000), Duration::ZERO);
        assert_eq!(delay_until(Some(23), 229000), Duration::ZERO);
        assert_eq!(delay_until(None, 22501), RECOVER);
        assert_eq!(delay_until(Some(i64::MAX), 22501), RECOVER);
    }

    #[tokio::test]
    async fn record_wake_survives_work_in_progress_and_ignores_unrelated_commits() {
        let updates = Updates::default();
        updates.changed(&StoreChange::RecordWork);
        updates.changed(&StoreChange::RecordWork);
        tokio::time::timeout(RETRY, updates.0.notified())
            .await
            .unwrap();
        updates.committed();
        updates.changed(&StoreChange::SessionLifecycle);
        updates.changed(&StoreChange::PeerAuthority);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), updates.0.notified())
                .await
                .is_err()
        );
    }
}
