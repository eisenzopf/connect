//! Bounded supervised finalization. The Store terminal intent is authoritative;
//! this worker can stop/restart without inventing a new document or losing it.
use connect_service::Service;
use connect_store::StoreReleaseWait;
use std::{
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{sync::watch, time::Instant};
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

/// Commits are only counted. Nothing here reads the Store on a clock: a read
/// follows a signal, an actual due second, a lock's release or a commit.
struct Updates {
    records: tokio::sync::Notify,
    expiry: tokio::sync::Notify,
    /// The earliest second announced since the worker last looked.
    expires_at: AtomicI64,
    commits: watch::Sender<u64>,
}
impl Default for Updates {
    fn default() -> Self {
        Self {
            records: Default::default(),
            expiry: Default::default(),
            expires_at: AtomicI64::new(i64::MAX),
            commits: watch::channel(0).0,
        }
    }
}

impl connect_store::StoreChangeSignal for Updates {
    fn changed(&self, change: &connect_store::StoreChange) {
        match change {
            connect_store::StoreChange::RecordWork => self.records.notify_one(),
            connect_store::StoreChange::PayloadExpiry(second) => {
                self.expires_at.fetch_min(*second, Ordering::AcqRel);
                self.expiry.notify_one();
            }
            _ => {}
        }
    }
    fn committed(&self) {
        self.commits.send_modify(|n| *n = n.wrapping_add(1));
    }
}

/// The result of one attempt.
enum Turn {
    /// Nothing left before this second, or before a new signal.
    Until(Option<i64>),
    Again,
    Refused(Refusal),
}
struct Refusal {
    healthy: bool,
    /// Armed for the exact lock that refused the attempt, if one did.
    release: Option<StoreReleaseWait>,
}

/// What must happen before one kind of work is tried again.
#[derive(Default)]
struct Lane {
    due: Option<Instant>,
    release: Option<StoreReleaseWait>,
    commit: Option<u64>,
    refused: u32,
    unhealthy: bool,
}
impl Lane {
    fn now() -> Self {
        Self {
            due: Some(Instant::now()),
            ..Self::default()
        }
    }
    fn ready(&self) -> bool {
        self.due.is_some_and(|at| at <= Instant::now())
    }
    /// `seen` is the commit count from before the attempt, so a commit that
    /// raced it still counts.
    fn after(&mut self, turn: Turn, seen: u64) {
        match turn {
            Turn::Again => *self = Self::now(),
            Turn::Until(second) => {
                *self = Self {
                    due: second.and_then(at_second),
                    ..Self::default()
                }
            }
            Turn::Refused(refusal) => {
                // A commit proves that the writer works again. Work that still
                // fails then waits for twice as many, so a damaged record
                // cannot follow every commit of a busy installation.
                self.commit = Some(seen.saturating_add(1 << self.refused.min(32)));
                self.refused = self.refused.saturating_add(1);
                self.due = None;
                self.release = refusal.release;
                self.unhealthy = !refusal.healthy;
            }
        }
    }
    fn wake(&mut self) {
        self.due = Some(Instant::now());
        self.release = None;
        self.commit = None;
    }
    fn no_later_than(&mut self, second: i64) {
        if let Some(at) = at_second(second) {
            self.due = Some(self.due.map_or(at, |due| due.min(at)));
        }
    }
    async fn cause(&mut self, mut commits: watch::Receiver<u64>) {
        let (due, commit) = (self.due, self.commit);
        let release = &mut self.release;
        tokio::select! {
            _ = async {
                match due {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => {}
            _ = async {
                match release {
                    Some(wait) => wait.await,
                    None => std::future::pending().await,
                }
            } => {}
            _ = async {
                match commit {
                    Some(target) if commits.wait_for(|n| *n >= target).await.is_ok() => {}
                    _ => std::future::pending().await,
                }
            } => {}
        }
    }
}

/// The initial read is also restart recovery. Register first so a commit
/// during that read, finalization or deadline selection stays pending.
async fn drive(service: Arc<Service>, stop: CancellationToken) -> anyhow::Result<()> {
    let updates = Arc::new(Updates::default());
    let signal: Arc<dyn connect_store::StoreChangeSignal> = updates.clone();
    service.store.register_store_changes(&signal)?;
    let commits = updates.commits.subscribe();
    let mut cursor = connect_store::RuntimeHistoryCursor::default();
    let mut records = Lane::now();
    // Ephemeral artifact and history retention is separate maintenance. Its
    // turn never initiates a record query.
    let mut history = if service.store.is_ephemeral() {
        Lane::now()
    } else {
        Lane::default()
    };
    // No history row is young enough to wait for: the next commit may add one.
    let mut empty = None;
    let mut previous = None;
    while !stop.is_cancelled() {
        if records.ready() {
            let seen = *commits.borrow();
            let turn = record_batch(&service).await?;
            records.after(turn, seen);
        }
        if history.ready() && !stop.is_cancelled() {
            let seen = *commits.borrow();
            let (next, turn) = history_batch(&service, cursor).await?;
            cursor = next;
            empty = matches!(turn, HistoryTurn::Empty(_)).then_some(seen.saturating_add(1));
            history.after(turn.into(), seen);
        }
        let healthy = !records.unhealthy && !history.unhealthy;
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
        let mut added = commits.clone();
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = updates.records.notified() => records.wake(),
            _ = updates.expiry.notified() => {
                history.no_later_than(updates.expires_at.swap(i64::MAX, Ordering::AcqRel));
            }
            _ = records.cause(commits.clone()) => records.wake(),
            _ = history.cause(commits.clone()) => history.wake(),
            _ = async {
                match empty {
                    Some(target) if added.wait_for(|n| *n >= target).await.is_ok() => {}
                    _ => std::future::pending().await,
                }
            } => {
                // Whatever was committed cannot leave before the minimum age.
                empty = None;
                history.no_later_than(
                    chrono::Utc::now()
                        .timestamp()
                        .saturating_add(connect_store::RuntimeHistoryCursor::MINIMUM_AGE),
                );
            }
        }
    }
    Ok(())
}

fn at_second(second: i64) -> Option<Instant> {
    Instant::now().checked_add(delay_until(second, chrono::Utc::now().timestamp_millis()))
}
fn delay_until(second: i64, now_ms: i64) -> Duration {
    let ms = second.saturating_mul(1000).saturating_sub(now_ms);
    Duration::from_millis(ms.max(0) as u64)
}

enum HistoryTurn {
    /// No row is waiting for its age; only retained bytes may still expire.
    Empty(Option<i64>),
    Turn(Turn),
}
impl From<HistoryTurn> for Turn {
    fn from(turn: HistoryTurn) -> Self {
        match turn {
            HistoryTurn::Empty(expiry) => Turn::Until(expiry),
            HistoryTurn::Turn(turn) => turn,
        }
    }
}

async fn history_batch(
    service: &Service,
    mut cursor: connect_store::RuntimeHistoryCursor,
) -> anyhow::Result<(connect_store::RuntimeHistoryCursor, HistoryTurn)> {
    let store = service.store.clone();
    let scope = store.release_scope();
    let held = scope.clone();
    let (cursor, result) = tokio::task::spawn_blocking(move || {
        let result = held.enter(|| {
            let history = store.sweep_runtime_history(&mut cursor)?;
            store.sweep_expired_artifact_payloads(16)?;
            Ok((history, store.next_artifact_payload_expiry()?))
        });
        (cursor, result)
    })
    .await?;
    let turn = match result {
        Ok((None, expiry)) => HistoryTurn::Empty(expiry),
        Ok((Some(second), expiry)) => HistoryTurn::Turn(Turn::Until(Some(
            expiry.map_or(second, |at| at.min(second)),
        ))),
        Err(error) => {
            let error: connect_protocol::Error = error;
            HistoryTurn::Turn(Turn::Refused(Refusal {
                healthy: error.code == "authority-busy",
                release: scope.refused().then(|| scope.busy()),
            }))
        }
    };
    Ok((cursor, turn))
}

async fn record_batch(service: &Service) -> anyhow::Result<Turn> {
    let scope = service.store.release_scope();
    let refused = |healthy| {
        Ok(Turn::Refused(Refusal {
            healthy,
            release: scope.refused().then(|| scope.busy()),
        }))
    };
    let store = service.store.clone();
    let held = scope.clone();
    let due = tokio::task::spawn_blocking(move || held.enter(|| store.next_record_work())).await?;
    let Ok(due) = due else {
        return refused(false);
    };
    match due {
        Some(at) if delay_until(at, chrono::Utc::now().timestamp_millis()).is_zero() => {}
        due => return Ok(Turn::Until(due)),
    }
    let finalized = scope.scoped(service.finalize_record_outcomes(32)).await;
    let expired = scope.scoped(service.expire_record_outcomes(32)).await;
    match (finalized, expired) {
        (Ok(batch), Ok(retention)) if batch.failed == 0 && retention.failed == 0 => {
            // Re-read after every nonempty batch, including the last one.
            // A turn that found nothing to store must not spin.
            if batch.stored > 0 || retention.stored > 0 {
                Ok(Turn::Again)
            } else {
                refused(true)
            }
        }
        _ => refused(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_store::{StoreChange, StoreChangeSignal};

    #[test]
    fn a_deadline_keeps_its_subsecond_delay_and_is_never_cut_short() {
        assert_eq!(delay_until(23, 22501), Duration::from_millis(499));
        assert_eq!(delay_until(23, 23000), Duration::ZERO);
        assert_eq!(delay_until(23, 229000), Duration::ZERO);
        assert_eq!(delay_until(7223, 23000), Duration::from_secs(7200));
        assert!(at_second(i64::MAX).is_none_or(|at| at > Instant::now()));
    }

    async fn quiet(lane: &mut Lane, updates: &Updates) -> bool {
        // Paused time runs any timer inside this day.
        tokio::time::timeout(
            Duration::from_secs(86_400),
            lane.cause(updates.commits.subscribe()),
        )
        .await
        .is_err()
    }
    fn refuse(lane: &mut Lane, updates: &Updates) {
        let seen = *updates.commits.borrow();
        lane.after(
            Turn::Refused(Refusal {
                healthy: false,
                release: None,
            }),
            seen,
        );
    }

    #[tokio::test(start_paused = true)]
    async fn idle_and_refused_work_has_no_clock_and_a_commit_retries_it() {
        let updates = Updates::default();
        let mut lane = Lane::default();
        lane.after(Turn::Until(None), 0);
        assert!(quiet(&mut lane, &updates).await, "an idle worker ticked");
        assert!(!lane.unhealthy);

        refuse(&mut lane, &updates);
        assert!(lane.unhealthy && !lane.ready());
        assert!(quiet(&mut lane, &updates).await, "a refused worker ticked");
        // A commit that raced the refusal is still counted.
        updates.committed();
        assert!(!quiet(&mut lane, &updates).await);
        lane.wake();
        assert!(lane.ready());

        // The same refusal after a working commit waits for two, then four.
        for commits in [2, 4, 8] {
            refuse(&mut lane, &updates);
            for _ in 1..commits {
                updates.committed();
            }
            assert!(quiet(&mut lane, &updates).await);
            updates.committed();
            assert!(!quiet(&mut lane, &updates).await);
            lane.wake();
        }
        lane.after(Turn::Again, 0);
        assert!(lane.ready() && !lane.unhealthy);
        assert_eq!(lane.refused, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_announced_expiry_only_brings_the_next_turn_forward() {
        let updates = Updates::default();
        let now = chrono::Utc::now().timestamp();
        updates.changed(&StoreChange::PayloadExpiry(now + 900));
        updates.changed(&StoreChange::PayloadExpiry(now + 600));
        let mut lane = Lane::default();
        lane.after(Turn::Until(Some(now + 3600)), 0);
        lane.no_later_than(updates.expires_at.swap(i64::MAX, Ordering::AcqRel));
        let due = lane.due.unwrap() - Instant::now();
        assert!((598..=600).contains(&due.as_secs()), "{due:?}");
        lane.no_later_than(now + 1200);
        assert!((lane.due.unwrap() - Instant::now()).as_secs() <= 600);
    }

    #[tokio::test(start_paused = true)]
    async fn record_wake_survives_work_in_progress_and_ignores_unrelated_commits() {
        let updates = Updates::default();
        let wait = || tokio::time::timeout(Duration::from_secs(1), updates.records.notified());
        updates.changed(&StoreChange::RecordWork);
        updates.changed(&StoreChange::RecordWork);
        assert!(wait().await.is_ok());
        updates.committed();
        updates.changed(&StoreChange::SessionLifecycle);
        updates.changed(&StoreChange::PeerAuthority);
        assert!(wait().await.is_err());
    }
}
