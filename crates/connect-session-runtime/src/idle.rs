//! A single ordered deadline per open ephemeral conversation. A wake
//! schedules an authoritative check. It never grants a closure.
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

#[derive(Default)]
pub struct IdleTimers {
    due: BTreeSet<(i64, Arc<str>)>,
    by_id: HashMap<Arc<str>, (Option<i64>, bool)>,
    blocked: usize,
}

impl IdleTimers {
    /// Startup and committed creation can arrive in either order.
    pub fn seed(&mut self, id: String, second: i64) {
        if !self.by_id.contains_key(id.as_str()) {
            self.arm(id.into(), second, false);
        }
    }

    pub fn arm(&mut self, id: Arc<str>, second: i64, blocked: bool) {
        self.schedule(id, Some(second), blocked);
    }

    /// Keep ownership of an overdue alarm without manufacturing a deadline.
    /// An authority waiter has its own release event and ignores activity.
    pub fn park(&mut self, id: Arc<str>, on_activity: bool) {
        self.schedule(id, None, on_activity);
    }

    fn schedule(&mut self, id: Arc<str>, when: Option<i64>, blocked: bool) {
        if let Some((at, prior)) = self.by_id.insert(id.clone(), (when, blocked)) {
            if let Some(at) = at {
                self.due.remove(&(at, id.clone()));
            }
            self.blocked -= usize::from(prior);
        }
        if let Some(second) = when {
            self.due.insert((second, id));
        }
        self.blocked += usize::from(blocked);
    }

    pub fn waiting_on_activity(&self) -> bool {
        self.blocked > 0
    }

    /// Only a previously blocked alarm is advanced by a committed change.
    pub fn activity(&mut self, id: &str, now: i64) {
        if let Some((key, (_, true))) = self.by_id.get_key_value(id) {
            self.arm(key.clone(), now, false);
        }
    }

    pub fn next_second(&self) -> Option<i64> {
        self.due.first().map(|(s, _)| *s)
    }

    pub fn pop_due(&mut self, now: i64) -> Option<Arc<str>> {
        if self.next_second()? > now {
            return None;
        }
        let (_, id) = self.due.pop_first()?;
        if let Some((_, true)) = self.by_id.remove(&id) {
            self.blocked -= 1;
        }
        Some(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn idle_deadlines_replace_in_place_and_wake_only_the_named_blocker() {
        let mut timers = IdleTimers::default();
        for n in 0..10_000 {
            timers.seed(format!("later-{n}"), 10_000 + n);
        }
        timers.seed("busy".into(), 9);
        timers.seed("busy".into(), 8);
        assert!(timers.pop_due(8).is_none());
        let busy = timers.pop_due(9).unwrap();
        timers.arm(busy.clone(), 69, true);
        assert!(timers.waiting_on_activity());
        timers.activity("later-7", 10);
        assert_eq!(timers.next_second(), Some(69));
        timers.activity("busy", 11);
        assert!(!timers.waiting_on_activity());
        assert_eq!(timers.pop_due(11).as_deref(), Some("busy"));
        timers.arm(busy.clone(), 22, false);
        timers.arm(busy, 33, false);
        assert_eq!(timers.next_second(), Some(33));
        assert_eq!(timers.due.len(), 10_001);
        assert_eq!(timers.pop_due(100).as_deref(), Some("busy"));
        assert_eq!(timers.next_second(), Some(10_000));
    }
}

#[cfg(test)]
#[test]
fn parked_idle_preserves_one_owner_without_a_retry_deadline() {
    let mut timers = IdleTimers::default();
    timers.park(Arc::from("child"), true);
    timers.park(Arc::from("authority"), false);
    timers.seed("child".into(), 7);
    timers.seed("authority".into(), 8);
    assert_eq!(timers.next_second(), None);
    assert!(timers.pop_due(i64::MAX).is_none());
    timers.activity("authority", 10);
    assert_eq!(timers.next_second(), None);
    timers.activity("child", 11);
    assert_eq!(timers.pop_due(11).as_deref(), Some("child"));
    timers.arm(Arc::from("authority"), 12, false);
    assert_eq!(timers.pop_due(12).as_deref(), Some("authority"));
    assert!(!timers.waiting_on_activity());
}
