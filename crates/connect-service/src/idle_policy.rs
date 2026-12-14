//! The Rust timer index accepts committed hints and a paged startup seed.
//! Only a due conversation enters the durable close transaction.
use crate::Service;
use connect_protocol::{Error, Result};
use connect_session_runtime::idle::IdleTimers;
use connect_store::{IdleDecision, StoreChange, StoreChangeSignal};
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
}

struct Updates {
    sender: mpsc::Sender<Update>,
    overflow: AtomicBool,
    blocked: AtomicBool,
}

impl Updates {
    fn send(&self, update: Update) {
        if self.sender.try_send(update).is_err() {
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
        self.send(Update::Activity(id.to_owned()));
    }
}

#[derive(Default)]
struct Schedule {
    timers: IdleTimers,
    cursor: Option<i64>,
    again: bool,
}

impl Schedule {
    fn apply(&mut self, change: Update, now: i64) {
        match change {
            Update::Activity(id) => self.timers.activity(&id, now),
            Update::Created(id, at) => self.timers.seed(id, at),
            Update::Recover => self.again = true,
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
        let updates = Arc::new(Updates {
            sender,
            overflow: AtomicBool::new(false),
            blocked: AtomicBool::new(false),
        });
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
                updates.blocked.store(true, Ordering::Release);
                let store = self.store.clone();
                let batch = tokio::task::spawn_blocking(move || {
                    due.into_iter()
                        .map(|id| {
                            let outcome = store.check_idle_conversation(&id);
                            (id, outcome)
                        })
                        .collect::<Vec<_>>()
                })
                .await
                .map_err(|_| Error::storage())?;
                for (id, result) in batch {
                    match result {
                        Ok(IdleDecision::Closed) => self.notify_changed(),
                        Ok(IdleDecision::Inactive) => {}
                        Ok(IdleDecision::Later(at)) => schedule.timers.arm(id, at, false),
                        Ok(IdleDecision::Blocked) => {
                            schedule.timers.arm(id, now.saturating_add(60), true)
                        }
                        Err(e) if e.code == "authority-busy" => {
                            schedule.timers.arm(id, now.saturating_add(1), false)
                        }
                        Err(e) => return Err(e),
                    }
                }
                updates
                    .blocked
                    .store(schedule.timers.waiting_on_activity(), Ordering::Release);
                continue;
            }
            if schedule.cursor.is_some() || schedule.again {
                continue;
            }
            // Rechecking wall time never touches SQL. A backward adjustment
            // can only delay a check; the writer always checks time again.
            let next = schedule.timers.next_second();
            let wait = next.map_or(0, |s| {
                s.saturating_mul(1000)
                    .saturating_sub(chrono::Utc::now().timestamp_millis())
                    .clamp(0, 60_000)
            });
            tokio::select! {
                biased;
                _=stop.cancelled()=>break,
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
    fn unrelated_commits_never_schedule_work_and_overflow_requests_recovery() {
        let (sender, mut rx) = mpsc::channel(1);
        let signal = Updates {
            sender,
            overflow: AtomicBool::new(false),
            blocked: AtomicBool::new(false),
        };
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
