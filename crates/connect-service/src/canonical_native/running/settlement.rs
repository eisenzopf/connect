//! Retry only a failed journal boundary. Every wait joins the original
//! queued job. There is no retry of an adapter, admission or activation.
use super::*;
use crate::session_runtime::offer_journal::Pending;
use connect_session_runtime::connection::ConnectionFact;
use std::future::Future;

/// A sibling's denial or a passing fault rolls a whole group back without a
/// later commit to wait for. Repeat that many attempts at once, then park.
const PROMPT: u32 = 3;

/// Waits for the event that can change a refused answer. Nothing repeats on a
/// clock. Another connection's hold ends with its release. Any other fault has
/// no event of its own, so only a newer commit proves that writes work again.
/// Each deadline that is still ahead earns one attempt.
struct Recovery {
    writes: Arc<durable::WriteProgress>,
    before: u64,
    refused: u32,
    /// Latest first: the offer's own expiry and a waiting command's deadline.
    deadlines: Vec<Instant>,
    /// The attempt that the last deadline earned is running or was refused.
    expired: bool,
    stopping: Option<Instant>,
}
impl Recovery {
    fn new(
        writes: Arc<durable::WriteProgress>,
        deadlines: impl IntoIterator<Item = Instant>,
    ) -> Self {
        let now = Instant::now();
        let mut deadlines: Vec<_> = deadlines.into_iter().filter(|at| *at > now).collect();
        deadlines.sort_unstable_by(|a, b| b.cmp(a));
        Self {
            before: writes.generation(),
            writes,
            refused: 0,
            deadlines,
            expired: false,
            stopping: None,
        }
    }

    /// Call before every attempt, so a commit that races its refusal counts.
    fn attempt(&mut self) {
        self.before = self.writes.generation();
    }

    /// `released` was armed before the attempt that this error refused.
    async fn after(
        &mut self,
        runtime: &Runtime,
        error: durable::Error,
        released: impl Future<Output = ()>,
    ) -> Result<()> {
        use durable::Error::{Busy, Contended, Storage};
        if !matches!(error, Busy | Contended | Storage) {
            return Err(rejected(error));
        }
        runtime.check_custodian_stop_deadline(&mut self.stopping)?;
        self.refused += 1;
        if self.refused == 1 {
            tracing::warn!("Native offer journal settlement pending after writer refusal");
        }
        if std::mem::take(&mut self.expired) && self.deadlines.is_empty() {
            // The original stays in custody. The next commit or a restart
            // settles it; until then its recorded outcome is uncertain.
            tracing::error!("Native offer journal settlement uncertain after its last deadline");
        }
        let released = (error == Contended).then_some(released);
        self.wait(&runtime.stop, released).await;
        runtime.check_custodian_stop_deadline(&mut self.stopping)
    }

    async fn wait(&mut self, stop: &CancellationToken, released: Option<impl Future<Output = ()>>) {
        if released.is_none() && self.refused <= PROMPT {
            return tokio::task::yield_now().await;
        }
        let at = |at: Option<Instant>| async move {
            match at {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        let released = async {
            match released {
                Some(released) => released.await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = self.writes.after(self.before) => {},
            _ = released => {},
            _ = at(self.deadlines.last().copied()) => {
                self.deadlines.pop();
                self.expired = true;
            },
            _ = stop.cancelled(), if self.stopping.is_none() => {},
            _ = at(self.stopping) => {},
        }
    }
}

fn expiry(open: &Open) -> Option<Instant> {
    let left = open.expires_at_ms() - chrono::Utc::now().timestamp_millis();
    Instant::now().checked_add(Duration::from_millis(u64::try_from(left).ok()?))
}

pub(crate) async fn finish(
    runtime: &Runtime,
    open: &Open,
    mut pending: Pending<durable::OperationRecord>,
) -> Result<durable::OperationRecord> {
    let mut recovery = Recovery::new(runtime.durable.write_progress(), expiry(open));
    loop {
        recovery.attempt();
        let released = runtime.media.store.connection_released();
        match pending.wait().await {
            Ok(committed) => return Ok(committed.value),
            Err(error) => recovery.after(runtime, error, released).await?,
        }
        pending = open.retry_selected(runtime.media.store.clone())?;
    }
}

/// `command` is the deadline of the explicit end that waits for this fact.
pub(super) async fn retire(
    runtime: &Runtime,
    open: &Open,
    fact: &ConnectionFact,
    ended: &[durable::device_ledger::EndedStream],
    command: Option<Instant>,
) -> Result<()> {
    let deadlines = expiry(open).into_iter().chain(command);
    let mut recovery = Recovery::new(runtime.durable.write_progress(), deadlines);
    loop {
        recovery.attempt();
        let released = runtime.media.store.connection_released();
        let mut pending = open.retire_with(runtime.media.store.clone(), fact, ended)?;
        match pending.wait().await {
            Ok(_) => return Ok(()),
            Err(error) => recovery.after(runtime, error, released).await?,
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn none() -> Option<std::future::Ready<()>> {
        None
    }

    fn refused(writes: &Arc<durable::WriteProgress>, times: u32) -> Recovery {
        let mut recovery = Recovery::new(writes.clone(), None);
        recovery.attempt();
        recovery.refused = times;
        recovery
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_settlement_parks_until_a_newer_commit_and_never_on_a_timer() {
        let writes = Arc::new(durable::WriteProgress::default());
        let stop = CancellationToken::new();
        let start = Instant::now();
        refused(&writes, PROMPT).wait(&stop, none()).await;
        assert_eq!(start.elapsed(), Duration::ZERO, "a prompt repeat waited");

        let mut parked = refused(&writes, PROMPT + 1);
        let wait = parked.wait(&stop, none());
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
        raced.wait(&stop, none()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn each_deadline_earns_one_attempt_on_a_quiet_installation() {
        let writes = Arc::new(durable::WriteProgress::default());
        let stop = CancellationToken::new();
        let start = Instant::now();
        let mut parked = Recovery::new(
            writes.clone(),
            [30, 0, 12].map(|s| start + Duration::from_secs(s)),
        );
        parked.attempt();
        parked.refused = PROMPT + 1;
        // A command that waits for this original has the nearer deadline.
        for (seconds, left) in [(12, 1), (30, 0)] {
            parked.wait(&stop, none()).await;
            assert_eq!(start.elapsed(), Duration::from_secs(seconds));
            assert!(parked.expired && parked.deadlines.len() == left);
        }

        // Each earns one attempt. After that only a commit or shutdown wakes it.
        parked.attempt();
        let quiet =
            tokio::time::timeout(Duration::from_secs(3600), parked.wait(&stop, none())).await;
        assert!(quiet.is_err(), "the expiry was repeated");
        writes.signal_commit_for_test();
        parked.wait(&stop, none()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_database_waits_for_its_release_and_never_repeats_before_it() {
        let writes = Arc::new(durable::WriteProgress::default());
        let stop = CancellationToken::new();
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        // Each refusal already took the whole busy timeout. Not even the first
        // one may repeat at once.
        let mut held = refused(&writes, 1);
        let wait = held.wait(
            &stop,
            Some(async {
                let _ = released.await;
            }),
        );
        tokio::pin!(wait);
        tokio::select! {
            biased;
            _ = &mut wait => panic!("woke while the database was held"),
            _ = tokio::time::sleep(Duration::from_secs(3600)) => {}
        }
        release.send(()).unwrap();
        wait.await;
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_wakes_a_parked_settlement_and_bounds_the_next_wait() {
        let writes = Arc::new(durable::WriteProgress::default());
        let stop = CancellationToken::new();
        stop.cancel();
        let mut parked = refused(&writes, PROMPT + 1);
        parked.wait(&stop, none()).await;
        let start = Instant::now();
        parked.stopping = Some(start + Duration::from_secs(3));
        parked.wait(&stop, none()).await;
        assert_eq!(start.elapsed(), Duration::from_secs(3));
    }
}
