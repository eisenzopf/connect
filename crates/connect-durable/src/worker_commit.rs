//! Ordered queue draining, group commit and post-commit wake-ups.
//! This is the only loop that runs the worker's transaction jobs.
use super::{Cost, Job, Reply, State, Tx, Undo, WriteRun};
use crate::check::storage;
use crate::{journal, meter, Error, OperationRecord, Result};
use std::sync::atomic::Ordering;
use tokio::sync::mpsc;

/// A job that ran and is waiting for its transaction to commit.
struct Ready {
    charges: crate::transition_capacity::Charges,
    offer_changes: Vec<crate::offer_dispatch::Change>,
    issuance: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    reply: Reply,
    cost: Cost,
    finished: Vec<OperationRecord>,
    appended: Vec<i64>,
}

impl State {
    pub(super) fn serve(&mut self, receiver: &mut mpsc::Receiver<Job>) {
        let mut next: Option<Job> = None;
        loop {
            let job = match next.take() {
                Some(job) => job,
                None => match receiver.blocking_recv() {
                    Some(job) => job,
                    None => break,
                },
            };
            match job {
                Job::Other(body) => body(self),
                Job::Write { run, solo } => {
                    let mut group = vec![run];
                    while !solo && group.len() < self.group_jobs {
                        match receiver.try_recv() {
                            Ok(Job::Write { run, solo: false }) => group.push(run),
                            Ok(other) => {
                                next = Some(other);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                    self.run_group(group, None);
                }
            }
        }
    }

    fn execute(db: &rusqlite::Connection, sql: &str) -> Result<()> {
        db.prepare_cached(sql)
            .and_then(|mut s| s.execute([]))
            .map(|_| ())
            .map_err(storage)
    }

    pub(crate) fn publish(&self) {
        let counters = self.tally.counters(&self.keys);
        let p = &self.published;
        p.live_operations
            .store(counters.live_operations, Ordering::Release);
        p.journal_events
            .store(counters.journal_events, Ordering::Release);
        p.journal_deliveries
            .store(counters.journal_deliveries, Ordering::Release);
    }

    // A transition write may borrow the already guarded Store connection to
    // the same database. It always runs alone, on this same ordered worker.
    pub(super) fn run_group(
        &mut self,
        jobs: Vec<WriteRun>,
        guarded: Option<&rusqlite::Connection>,
    ) {
        debug_assert!(guarded.is_none() || jobs.len() == 1);
        let lone = jobs.len() == 1;
        let mut jobs = jobs.into_iter().peekable();
        while jobs.peek().is_some() {
            let db = guarded.unwrap_or(&self.connection);
            let begin_at = meter::snapshot();
            if Self::execute(db, "BEGIN IMMEDIATE").is_err() {
                for run in jobs {
                    Self::fail_unrun(run);
                }
                return;
            }
            let begin_cost = meter::since(begin_at);
            let bounds = (self.keys, self.tally);
            let mut undo_all: Vec<Undo> = Vec::new();
            let mut ready: Vec<Ready> = Vec::new();
            let mut bytes = 0usize;
            let mut aborted = false;
            for run in jobs.by_ref() {
                let started = meter::snapshot();
                if !lone && Self::execute(db, "SAVEPOINT job").is_err() {
                    Self::fail_unrun(run);
                    aborted = true;
                    break;
                }
                let job_bounds = (self.keys, self.tally);
                let mut tx = Tx {
                    issuance: None,
                    charges: Default::default(),
                    offer_changes: Vec::new(),
                    transition: self.transition.as_ref(),
                    sql: db,
                    installation: &self.installation,
                    periods: &self.periods,
                    epoch: self.epoch,
                    keys: &mut self.keys,
                    tally: &mut self.tally,
                    live: &mut self.live,
                    undo: Vec::new(),
                    finished: Vec::new(),
                    pending_control_publications: 0,
                    appended: Vec::new(),
                    bytes: 0,
                    poisoned: None,
                };
                let Some(ran) = run(Some(&mut tx)) else {
                    continue;
                };
                let Tx {
                    charges,
                    offer_changes,
                    issuance,
                    undo,
                    finished,
                    pending_control_publications,
                    appended,
                    bytes: job_bytes,
                    poisoned,
                    ..
                } = tx;
                let error = poisoned.or(ran.error).or_else(|| {
                    (pending_control_publications != 0 || charges.incomplete())
                        .then_some(Error::Conflict("missing control publication"))
                });
                // SQLite may have rolled the whole transaction back itself
                // (I/O error, disk full): nothing of this group survives.
                if db.is_autocommit() {
                    (self.keys, self.tally) = job_bounds;
                    self.live.undo(undo);
                    drop(charges);
                    (ran.reply)(Err(error.unwrap_or(Error::Storage)));
                    aborted = true;
                    break;
                }
                match error {
                    None => {
                        if !lone && Self::execute(db, "RELEASE job").is_err() {
                            (self.keys, self.tally) = job_bounds;
                            self.live.undo(undo);
                            drop(charges);
                            (ran.reply)(Err(Error::Storage));
                            aborted = true;
                            break;
                        }
                        bytes += job_bytes;
                        undo_all.extend(undo);
                        ready.push(Ready {
                            charges,
                            offer_changes,
                            issuance,
                            reply: ran.reply,
                            cost: meter::since(started),
                            finished,
                            appended,
                        });
                    }
                    Some(error) => {
                        let rolled = if lone {
                            Self::execute(db, "ROLLBACK")
                        } else {
                            Self::execute(db, "ROLLBACK TO job")
                                .and_then(|()| Self::execute(db, "RELEASE job"))
                        };
                        (self.keys, self.tally) = job_bounds;
                        self.live.undo(undo);
                        drop(charges);
                        (ran.reply)(Err(error));
                        if lone {
                            if rolled.is_err() {
                                aborted = true;
                            }
                            break;
                        }
                        if rolled.is_err() {
                            aborted = true;
                            break;
                        }
                    }
                }
                if bytes >= self.group_bytes {
                    break;
                }
            }
            if lone && ready.is_empty() {
                // The lone job failed: leave no transaction open, whether it
                // rolled back cleanly, SQLite aborted it, or ROLLBACK failed.
                if !db.is_autocommit() {
                    let _ = Self::execute(db, "ROLLBACK");
                }
                return;
            }
            let mut suspended = Vec::new();
            for job in &ready {
                self.signals
                    .suspend(&job.offer_changes, &job.finished, &mut suspended);
            }
            let commit_at = meter::snapshot();
            let committed = !aborted && Self::execute(db, "COMMIT").is_ok();
            if !committed {
                if !db.is_autocommit() {
                    let _ = Self::execute(db, "ROLLBACK");
                }
                crate::offer_dispatch::Signals::rollback(suspended);
                (self.keys, self.tally) = bounds;
                self.live.undo(undo_all);
                for job in ready {
                    drop(job.charges);
                    (job.reply)(Err(Error::Storage));
                }
                if aborted {
                    for run in jobs.by_ref() {
                        Self::fail_unrun(run);
                    }
                }
                continue;
            }
            let commit_cost = meter::since(commit_at);
            for job in &mut ready {
                if let Some(journal) = &self.transition {
                    job.charges.committed(journal, &job.finished);
                }
                self.signals.publish(&job.offer_changes, &job.finished);
            }
            self.publish();
            self.commits += 1;
            if self.checkpoint_every > 0 && self.commits.is_multiple_of(self.checkpoint_every) {
                if let Some(signal) = &self.checkpointer {
                    self.published
                        .checkpoint_requests
                        .fetch_add(1, Ordering::Release);
                    let _ = signal.try_send(());
                }
            }
            let group = ready.len();
            let mut finished_all = Vec::new();
            let mut appended_all = Vec::new();
            for job in ready {
                if let Some(ticket) = job.issuance {
                    ticket.store(true, Ordering::Release);
                }
                let cost = if lone {
                    begin_cost + job.cost + commit_cost
                } else {
                    job.cost
                };
                (job.reply)(Ok((cost, group)));
                finished_all.extend(job.finished);
                appended_all.extend(job.appended);
            }
            self.wake(finished_all, appended_all);
            self.catch_up_checkpoint();
            self.close_full_period();
        }
    }

    /// The checkpoint thread backfilled the WAL while this writer kept
    /// committing, so the WAL can never restart on its own (a writer
    /// restarts it only when it begins on a fully backfilled WAL). Copy the
    /// frames committed since, here between transactions and after every
    /// reply was sent: the next transaction then starts the WAL over. Its
    /// cost is those few frames plus one database fsync, once per
    /// [`crate::Config::checkpoint_every`] commits at most.
    fn catch_up_checkpoint(&mut self) {
        if !self.published.backfilled.swap(false, Ordering::AcqRel) {
            return;
        }
        let done = self
            .connection
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            });
        if let Ok((0, log, copied)) = done {
            if log == copied {
                self.published.wal_restarts.fetch_add(1, Ordering::Release);
            }
        }
    }

    /// Journal rows (events plus deliveries) in the current period.
    pub(crate) fn current_period_rows(&self) -> i64 {
        let Some(current) = self.periods.last() else {
            return 0;
        };
        let start_total = self
            .periods
            .iter()
            .rev()
            .find_map(|p| p.last_delivery_total)
            .unwrap_or(0);
        let events = self.keys.seq - current.first_seq + 1;
        events.max(0) + (self.tally.last_delivery_total - start_total)
    }

    /// Close the current period once it holds `period_rows` journal rows. A
    /// failure leaves the period open (its transaction rolls back and the
    /// counters are restored); the next commit tries again.
    fn close_full_period(&mut self) {
        if self.period_rows == 0 {
            return;
        }
        let rows = self.current_period_rows();
        if rows < self.close_at_rows {
            return;
        }
        let step = i64::try_from(self.period_rows).unwrap_or(i64::MAX);
        match self.close_period() {
            Ok(_) => self.close_at_rows = step,
            Err(error) => {
                // Writes go on in the open period; the next attempt waits
                // for one more threshold's worth of rows, so a lasting
                // failure costs one attempt per `period_rows`, not per
                // commit.
                let failures = self
                    .published
                    .period_close_failures
                    .fetch_add(1, Ordering::AcqRel)
                    + 1;
                self.close_at_rows = rows.saturating_add(step);
                tracing::warn!(
                    period = self.tally.period,
                    rows,
                    retry_at_rows = self.close_at_rows,
                    failures,
                    ?error,
                    "journal period close failed; writes continue in the open period"
                );
            }
        }
    }

    /// A job that never ran because its transaction could not start.
    fn fail_unrun(run: WriteRun) {
        let _ = run(None);
    }

    /// Wake the waiters this commit satisfied.
    fn wake(&mut self, finished: Vec<OperationRecord>, mut appended: Vec<i64>) {
        for record in finished {
            for waiter in self
                .outcome_waiters
                .remove(&record.op.0)
                .unwrap_or_default()
            {
                let _ = waiter.send(record.clone());
            }
        }
        appended.sort_unstable();
        appended.dedup();
        for recipient in appended {
            for (after, conversations, waiter) in
                self.journal_waiters.remove(&recipient).unwrap_or_default()
            {
                match journal::after(
                    &self.connection,
                    &self.periods,
                    recipient,
                    &conversations,
                    after,
                    journal::READ_LIMIT,
                ) {
                    // Delivered in a conversation the waiter did not name:
                    // keep waiting.
                    Ok(entries) if entries.is_empty() => self
                        .journal_waiters
                        .entry(recipient)
                        .or_default()
                        .push((after, conversations, waiter)),
                    Ok(entries) => {
                        let _ = waiter.send(entries);
                    }
                    Err(_) => {}
                }
            }
        }
    }
}
