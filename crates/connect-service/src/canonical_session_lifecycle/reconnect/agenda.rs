//! Replaceable deadlines. Removing a Session removes both index entries.
use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

#[derive(Debug, Clone, Hash, Eq, PartialEq, Ord, PartialOrd)]
pub(super) enum Job {
    Recheck(String),
    Cleanup(String),
    Seed,
    ResidentRecovery,
}

#[derive(Default)]
pub(super) struct Agenda {
    by_job: HashMap<Job, i64>,
    by_time: BTreeSet<(i64, Job)>,
}

impl Agenda {
    pub fn cancel(&mut self, job: &Job) {
        if let Some(at) = self.by_job.remove(job) {
            self.by_time.remove(&(at, job.clone()));
        }
    }
    pub fn arm(&mut self, job: Job, at: i64) {
        if self.by_job.get(&job) == Some(&at) {
            return;
        }
        self.cancel(&job);
        self.by_job.insert(job.clone(), at);
        self.by_time.insert((at, job));
    }
    pub fn due(&mut self, now: i64) -> Option<Job> {
        if self.by_time.first()?.0 > now {
            return None;
        }
        let (_, job) = self.by_time.pop_first()?;
        self.by_job.remove(&job);
        Some(job)
    }
    pub fn delay(&self, now: i64) -> Option<Duration> {
        Some(Duration::from_millis(
            self.by_time.first()?.0.saturating_sub(now).max(0) as u64,
        ))
    }
}

#[test]
fn rejoin_cancels_and_a_renewed_lease_does_not_accumulate_old_timers() {
    let mut agenda = Agenda::default();
    let loss = Job::Recheck("s".into());
    for at in 1..=10_000 {
        agenda.arm(loss.clone(), at);
    }
    assert_eq!(agenda.by_time.len(), 1);
    assert_eq!(agenda.due(9_999), None);
    let cleanup = Job::Cleanup("other".into());
    agenda.arm(cleanup.clone(), 10_000);
    agenda.cancel(&loss);
    assert_eq!(agenda.due(10_000), Some(cleanup));
    assert_eq!(agenda.due(10_000), None);
    assert!(agenda.by_job.is_empty());
    assert_eq!(agenda.delay(12_000), None);
}
