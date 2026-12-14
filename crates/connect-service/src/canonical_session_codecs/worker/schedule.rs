//! The Session worker ignores unrelated commits while no legacy work is
//! outstanding. The lease clock still repairs a dropped or delayed notice.
use connect_store::{Store, StoreChange, StoreChangeSignal};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[derive(Default)]
struct Changes(AtomicBool);

impl StoreChangeSignal for Changes {
    fn changed(&self, change: &StoreChange) {
        if matches!(change, StoreChange::NativeStreamWork) {
            self.0.store(true, Ordering::Release);
        }
    }
}

pub(super) struct Schedule {
    inserts: Option<Arc<Changes>>,
    busy: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Work {
    Reconcile,
    CheckIdle,
}

impl Schedule {
    pub(super) fn listen(store: &Store) -> Self {
        let changes = Arc::new(Changes::default());
        let signal: Arc<dyn StoreChangeSignal> = changes.clone();
        Self {
            inserts: store
                .register_store_changes(&signal)
                .is_ok()
                .then_some(changes),
            busy: true,
        }
    }

    /// Consume hints before reading. A commit during a scan remains pending.
    pub(super) fn next(&self, retry: bool, commit: bool, clock: bool) -> Option<Work> {
        let inserted = self
            .inserts
            .as_ref()
            .map_or(commit, |c| c.0.swap(false, Ordering::AcqRel));
        if inserted || retry || (self.busy && (commit || clock)) {
            Some(Work::Reconcile)
        } else {
            clock.then_some(Work::CheckIdle)
        }
    }

    pub(super) fn observed(&mut self, busy: bool) {
        self.busy = busy;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unrelated_commits_do_not_restart_legacy_work_and_missed_hints_still_recover() {
        let changes = Arc::new(Changes::default());
        let mut schedule = Schedule {
            inserts: Some(changes.clone()),
            busy: true,
        };
        assert_eq!(schedule.next(true, false, false), Some(Work::Reconcile));
        schedule.observed(false);
        changes.changed(&StoreChange::RecordWork);
        for _ in 0..1000 {
            assert_eq!(schedule.next(false, true, false), None);
        }
        assert_eq!(schedule.next(false, false, true), Some(Work::CheckIdle));
        changes.changed(&StoreChange::NativeStreamWork);
        changes.changed(&StoreChange::NativeStreamWork);
        assert_eq!(schedule.next(false, false, false), Some(Work::Reconcile));
        assert_eq!(schedule.next(false, false, false), None);
        // A new insert between the SQL observation and settlement cannot
        // be lost when the earlier scan reports an empty queue.
        changes.changed(&StoreChange::NativeStreamWork);
        schedule.observed(false);
        assert_eq!(schedule.next(false, false, false), Some(Work::Reconcile));
        schedule.observed(true);
        assert_eq!(schedule.next(false, true, false), Some(Work::Reconcile));
        assert_eq!(schedule.next(false, false, true), Some(Work::Reconcile));
        schedule.observed(false);
        assert_eq!(schedule.next(true, false, false), Some(Work::Reconcile));
        schedule.inserts = None;
        assert_eq!(schedule.next(false, true, false), Some(Work::Reconcile));
    }
}
