//! The Rust timer index accepts committed hints and a paged startup seed.
//! Only a due conversation enters the durable close transaction.
use crate::Service;
use connect_protocol::{Error, Result};
use connect_session_runtime::idle::IdleTimers;
use connect_store::{IdleAdmission, IdleDecision, StoreChange, StoreChangeSignal};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

enum Update {
    Created(String, i64),
    Activity(String),
    Recover,
    CheckBlockers,
}

struct Updates {
    sender: mpsc::Sender<Update>,
    overflow: AtomicBool,
    blocked: AtomicBool,
    watches: std::sync::RwLock<std::collections::HashSet<Arc<str>>>,
    missed_activity: AtomicBool,
}

impl Updates {
    fn new(sender: mpsc::Sender<Update>) -> Self {
        Self {
            sender,
            overflow: AtomicBool::new(false),
            blocked: AtomicBool::new(false),
            watches: Default::default(),
            missed_activity: AtomicBool::new(false),
        }
    }

    fn retry_blockers(&self) {
        if !self.missed_activity.swap(true, Ordering::AcqRel) {
            let _ = self.sender.try_send(Update::CheckBlockers);
        }
    }

    fn watch(&self, due: &[Arc<str>]) {
        let mut watched = self.watches.write().unwrap_or_else(|e| e.into_inner());
        watched.extend(due.iter().cloned());
        self.blocked.store(true, Ordering::Release);
    }

    fn resume_blockers(&self, schedule: &mut Schedule, now: i64) {
        if self.missed_activity.swap(false, Ordering::AcqRel) {
            for id in self
                .watches
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
            {
                schedule.timers.activity(id, now);
            }
        }
    }

    fn send(&self, update: Update) {
        let activity = matches!(update, Update::Activity(_) | Update::CheckBlockers);
        if self.sender.try_send(update).is_err() {
            if activity {
                self.retry_blockers();
                return;
            }
            // A full channel is already a wake. If the reader drained it
            // before this flag was set, put a marker in the freed space.
            if !self.overflow.swap(true, Ordering::AcqRel) {
                let _ = self.sender.try_send(Update::Recover);
            }
        }
    }
}

impl StoreChangeSignal for Updates {
    fn changed(&self, change: &StoreChange) {
        match change {
            StoreChange::IdleDeadline {
                conversation,
                second,
            } => self.send(Update::Created(conversation.clone(), *second)),
            StoreChange::RecoverIdleDeadlines => self.send(Update::Recover),
            StoreChange::Operation(operation) if self.wants_conversation_changes() => {
                if let Some(id) = &operation.conversation_id {
                    self.conversation_changed(id);
                }
            }
            _ => {}
        }
    }
    fn wants_conversation_changes(&self) -> bool {
        self.blocked.load(Ordering::Acquire)
    }
    fn conversation_changed(&self, id: &str) {
        // A busy tenant must never force a full installation scan for
        // another tenant's blocked timer. Writer callbacks cannot wait.
        match self.watches.try_read() {
            Ok(ids) if ids.contains(id) => self.send(Update::Activity(id.to_owned())),
            Ok(_) => {}
            Err(_) => self.retry_blockers(),
        }
    }
}

#[derive(Default)]
struct Schedule {
    timers: IdleTimers,
    cursor: Option<i64>,
    again: bool,
    releases: tokio::task::JoinSet<Result<(Arc<str>, IdleAdmission)>>,
    resumed: std::collections::HashMap<Arc<str>, IdleAdmission>,
}

impl Schedule {
    fn park_writer(&mut self, id: Arc<str>, mut admission: IdleAdmission) {
        self.timers.park(id.clone(), false);
        self.releases.spawn(async move {
            // One waiter per blocked conversation, with a small fixed
            // ceiling on physical kernel waits across this process.
            static WAITERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
            let permit = WAITERS.acquire().await.map_err(|_| Error::storage())?;
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                admission.wait_for_release()?;
                Ok((id, admission))
            })
            .await
            .map_err(|_| Error::storage())?
        });
    }

    fn resume_writer(
        &mut self,
        ready: std::result::Result<Result<(Arc<str>, IdleAdmission)>, tokio::task::JoinError>,
        now: i64,
    ) -> Result<()> {
        let (id, admission) = ready.map_err(|_| Error::storage())??;
        self.timers.arm(id.clone(), now, false);
        self.resumed.insert(id, admission);
        Ok(())
    }

    fn apply(&mut self, change: Update, now: i64) {
        match change {
            Update::Activity(id) => self.timers.activity(&id, now),
            Update::Created(id, at) => self.timers.seed(id, at),
            Update::Recover => self.again = true,
            Update::CheckBlockers => {}
        }
    }
    fn absorb(&mut self, page: Vec<(i64, String, i64)>) {
        self.cursor = None;
        for (position, id, at) in page {
            self.cursor = Some(position);
            self.timers.seed(id, at);
        }
    }
}

impl Service {
    /// Supervised by the server. No packet path or Session lock waits on
    /// the Store. The owner retains one timer for each live idle policy.
    pub async fn run_idle_policy(&self, stop: CancellationToken) -> Result<()> {
        let (sender, mut receiver) = mpsc::channel(1024);
        let updates = Arc::new(Updates::new(sender));
        let signal: Arc<dyn StoreChangeSignal> = updates.clone();
        self.store.register_store_changes(&signal)?;
        let mut schedule = Schedule {
            cursor: Some(0),
            ..Default::default()
        };
        while !stop.is_cancelled() {
            let now = chrono::Utc::now().timestamp();
            for _ in 0..256 {
                let Ok(message) = receiver.try_recv() else {
                    break;
                };
                schedule.apply(message, now);
            }
            for _ in 0..32 {
                let Some(ready) = schedule.releases.try_join_next() else {
                    break;
                };
                schedule.resume_writer(ready, now)?;
            }
            updates.resume_blockers(&mut schedule, now);
            schedule.again |= updates.overflow.swap(false, Ordering::AcqRel);
            if schedule.cursor.is_none() && std::mem::take(&mut schedule.again) {
                schedule.cursor = Some(0);
            }
            if let Some(after) = schedule.cursor {
                let store = self.store.clone();
                let page = tokio::task::spawn_blocking(move || store.idle_deadlines_after(after))
                    .await
                    .map_err(|_| Error::storage())??;
                schedule.absorb(page);
            }
            let mut due = Vec::new();
            while due.len() < 32 {
                let Some(id) = schedule.timers.pop_due(now) else {
                    break;
                };
                due.push(id);
            }
            if !due.is_empty() {
                // Subscribe before checking blockers. A release between
                // the read and rearming the timer must not be lost.
                updates.watch(&due);
                let due = due
                    .into_iter()
                    .map(|id| {
                        let old = schedule.resumed.remove(&id);
                        (id, old)
                    })
                    .collect::<Vec<_>>();
                let store = self.store.clone();
                let batch = tokio::task::spawn_blocking(move || {
                    due.into_iter()
                        .map(|(id, mut pending)| {
                            let outcome = store.check_idle_conversation_waiting(&id, &mut pending);
                            (id, outcome, pending)
                        })
                        .collect::<Vec<_>>()
                })
                .await
                .map_err(|_| Error::storage())?;
                let mut watched = updates.watches.write().unwrap_or_else(|e| e.into_inner());
                for (id, result, pending) in batch {
                    if pending.is_some() || !matches!(result, Ok(IdleDecision::Blocked)) {
                        watched.remove(&id);
                    }
                    match result {
                        Ok(IdleDecision::Closed) => self.notify_changed(),
                        Ok(IdleDecision::Inactive) => {}
                        Ok(IdleDecision::Later(at)) => schedule.timers.arm(id, at, false),
                        Ok(IdleDecision::Blocked) => match pending {
                            Some(wait) => schedule.park_writer(id, wait),
                            None => schedule.timers.park(id, true),
                        },
                        Err(e) => return Err(e),
                    }
                }
                drop(watched);
                updates
                    .blocked
                    .store(schedule.timers.waiting_on_activity(), Ordering::Release);
                continue;
            }
            if schedule.cursor.is_some() || schedule.again {
                continue;
            }
            // Only a real policy deadline arms the clock. A parked child
            // or contended writer waits on publication or release.
            let next = schedule.timers.next_second();
            let wait = next.map_or(0, |s| {
                s.saturating_mul(1000)
                    .saturating_sub(chrono::Utc::now().timestamp_millis())
                    .max(0)
            });
            tokio::select! {
                biased;
                _=stop.cancelled()=>break,
                Some(ready)=schedule.releases.join_next(),if !schedule.releases.is_empty()=>schedule.resume_writer(ready,chrono::Utc::now().timestamp())?,
                message=receiver.recv()=>schedule.apply(message.ok_or_else(Error::storage)?,chrono::Utc::now().timestamp()),
                _=tokio::time::sleep(Duration::from_millis(wait as u64)), if next.is_some()=>{}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn busy_unrelated_tenants_do_not_fill_the_wake_queue_or_trigger_a_database_scan() {
        let (sender, mut rx) = mpsc::channel(1);
        let signal = Updates::new(sender);
        signal.watch(&[Arc::from("blocked")]);
        let mut schedule = Schedule::default();
        schedule.timers.arm(Arc::from("blocked"), 600, true);
        for _ in 0..100_000 {
            signal.conversation_changed("unrelated");
        }
        assert!(rx.try_recv().is_err());
        signal.conversation_changed("blocked");
        signal.conversation_changed("blocked");
        assert!(!signal.overflow.load(Ordering::Acquire));
        assert!(signal.missed_activity.load(Ordering::Acquire));
        signal.resume_blockers(&mut schedule, 15);
        assert_eq!(schedule.timers.pop_due(15).as_deref(), Some("blocked"));
        assert!(schedule.cursor.is_none() && !schedule.again);
    }

    #[test]
    fn unrelated_commits_never_schedule_work_and_overflow_requests_recovery() {
        let (sender, mut rx) = mpsc::channel(1);
        let signal = Updates::new(sender);
        signal.committed();
        signal.changed(&StoreChange::RecordWork);
        assert!(rx.try_recv().is_err());
        for id in ["one", "two"] {
            signal.changed(&StoreChange::IdleDeadline {
                conversation: id.into(),
                second: 11,
            });
        }
        assert!(signal.overflow.load(Ordering::Acquire));
        let mut schedule = Schedule::default();
        schedule.apply(rx.try_recv().unwrap(), 0);
        schedule.absorb(vec![(1, "one".into(), 11), (2, "two".into(), 11)]);
        assert_eq!(schedule.timers.pop_due(11).as_deref(), Some("one"));
        assert_eq!(schedule.timers.pop_due(11).as_deref(), Some("two"));
        assert!(schedule.timers.pop_due(11).is_none());
    }
}
