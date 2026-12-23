//! Retry only a failed journal boundary. Every wait joins the original
//! queued job. There is no retry of an adapter, admission or activation.
use super::*;
use crate::session_runtime::offer_journal::Pending;
use connect_session_runtime::connection::ConnectionFact;

/// A sibling's denial or a passing fault rolls a whole group back without a
/// later commit to wait for. Repeat that many attempts at once, then park.
const PROMPT: u32 = 3;

/// Waits for the installation writer to commit again. Nothing repeats on a
/// clock: a commit newer than the refused attempt, the original's own expiry
/// or shutdown ends the wait. The expiry earns one attempt.
struct Recovery {
    writes: Arc<durable::WriteProgress>,
    before: u64,
    refused: u32,
    /// Taken when it arrives, or `None` when it passed before this work began.
    expiry: Option<Instant>,
    /// The attempt that the expiry earned is running or was refused.
    expired: bool,
    stopping: Option<Instant>,
}
impl Recovery {
    fn new(writes: Arc<durable::WriteProgress>, until_ms: i64) -> Self {
        let left = until_ms.saturating_sub(chrono::Utc::now().timestamp_millis());
        let expiry = u64::try_from(left)
            .ok()
            .filter(|ms| *ms > 0)
            .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
        Self {
            expiry,
            expired: false,
            before: writes.generation(),
            writes,
            refused: 0,
            stopping: None,
        }
    }

    /// Call before every attempt, so a commit that races its refusal counts.
    fn attempt(&mut self) {
        self.before = self.writes.generation();
    }

    async fn after(&mut self, runtime: &Runtime, error: durable::Error) -> Result<()> {
        if !matches!(error, durable::Error::Busy | durable::Error::Storage) {
            return Err(rejected(error));
        }
        runtime.check_custodian_stop_deadline(&mut self.stopping)?;
        self.refused += 1;
        if self.refused == 1 {
            tracing::warn!("Native offer journal settlement pending after writer refusal");
        }
        if std::mem::take(&mut self.expired) {
            // The original stays in custody. The next commit or a restart
            // settles it; until then its recorded outcome is uncertain.
            tracing::error!("Native offer journal settlement uncertain after its expiry");
        }
        self.wait(&runtime.stop).await;
        runtime.check_custodian_stop_deadline(&mut self.stopping)
    }

    async fn wait(&mut self, stop: &CancellationToken) {
        if self.refused <= PROMPT {
            return tokio::task::yield_now().await;
        }
        let deadline = async {
            match self.stopping {
                Some(end) => tokio::time::sleep_until(end).await,
                None => std::future::pending().await,
            }
        };
        let expiry = async {
            match self.expiry {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = self.writes.after(self.before) => {},
            _ = expiry => {
                self.expiry = None;
                self.expired = true;
            },
            _ = stop.cancelled(), if self.stopping.is_none() => {},
            _ = deadline => {},
        }
    }
}

pub(crate) async fn finish(
    runtime: &Runtime,
    open: &Open,
    mut pending: Pending<durable::OperationRecord>,
) -> Result<durable::OperationRecord> {
    let mut recovery = Recovery::new(runtime.durable.write_progress(), open.expires_at_ms());
    loop {
        recovery.attempt();
        match pending.wait().await {
            Ok(committed) => return Ok(committed.value),
            Err(error) => recovery.after(runtime, error).await?,
        }
        pending = open.retry_selected(runtime.media.store.clone())?;
    }
}

pub(super) async fn retire(runtime: &Runtime, open: &Open, fact: &ConnectionFact) -> Result<()> {
    let mut recovery = Recovery::new(runtime.durable.write_progress(), open.expires_at_ms());
    loop {
        recovery.attempt();
        let mut pending = open.retire(runtime.media.store.clone(), fact)?;
        match pending.wait().await {
            Ok(_) => return Ok(()),
            Err(error) => recovery.after(runtime, error).await?,
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn refused(writes: &Arc<durable::WriteProgress>, times: u32) -> Recovery {
        let mut recovery = Recovery::new(writes.clone(), 0);
        recovery.attempt();
        recovery.refused = times;
        recovery
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_settlement_parks_until_a_newer_commit_and_never_on_a_timer() {
        let writes = Arc::new(durable::WriteProgress::default());
        let stop = CancellationToken::new();
        let start = Instant::now();
        refused(&writes, PROMPT).wait(&stop).await;
        assert_eq!(start.elapsed(), Duration::ZERO, "a prompt repeat waited");

        let mut parked = refused(&writes, PROMPT + 1);
        let wait = parked.wait(&stop);
        tokio::pin!(wait);
        // Paused time would run any retry timer long before this hour ends.
        tokio::select! {
            biased;
            _ = &mut wait => panic!("woke without a commit"),
            _ = tokio::time::sleep(Duration::from_secs(3600)) => {}
        }
        writes.signal_commit_for_test();
        wait.await;

        // A commit between the attempt and its refusal is not lost.
        let mut raced = refused(&writes, PROMPT + 1);
        writes.signal_commit_for_test();
        raced.wait(&stop).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_originals_expiry_earns_one_attempt_on_a_quiet_installation() {
        let writes = Arc::new(durable::WriteProgress::default());
        let stop = CancellationToken::new();
        let until = chrono::Utc::now().timestamp_millis() + 30_000;
        let mut parked = Recovery::new(writes.clone(), until);
        parked.attempt();
        parked.refused = PROMPT + 1;
        let start = Instant::now();
        parked.wait(&stop).await;
        let waited = start.elapsed();
        assert!(
            waited > Duration::from_secs(28) && waited <= Duration::from_millis(30_001),
            "{waited:?}"
        );
        assert!(parked.expired, "the refused final attempt must be reported");

        // It is one attempt. After that only a commit or shutdown wakes it.
        parked.attempt();
        let quiet = tokio::time::timeout(Duration::from_secs(3600), parked.wait(&stop)).await;
        assert!(quiet.is_err(), "the expiry was repeated");
        writes.signal_commit_for_test();
        parked.wait(&stop).await;
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_wakes_a_parked_settlement_and_bounds_the_next_wait() {
        let writes = Arc::new(durable::WriteProgress::default());
        let stop = CancellationToken::new();
        stop.cancel();
        let mut parked = refused(&writes, PROMPT + 1);
        parked.wait(&stop).await;
        let start = Instant::now();
        parked.stopping = Some(start + Duration::from_secs(3));
        parked.wait(&stop).await;
        assert_eq!(start.elapsed(), Duration::from_secs(3));
    }
}
