//! Ordered queue draining, group commit and post-commit wake-ups.
//! This is the only loop that runs the worker's transaction jobs.
use super::{Cost, Job, Reply, State, Tx, Undo, WriteRun};
use crate::check::storage;
use crate::{journal, meter, Error, OperationRecord, Result};
use std::sync::atomic::Ordering;
use tokio::sync::mpsc;

/// A job that ran and is waiting for its transaction to commit.
struct Ready {
    session_guard: Option<super::SessionGuard>,
    charges: crate::transition_capacity::Charges,
    offer_changes: Vec<crate::offer_dispatch::Change>,
    issuance: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    reply: Reply,
    cost: Cost,
    finished: Vec<OperationRecord>,
    appended: Vec<i64>,
    #[cfg(feature = "fault-injection")]
    fault_hit: bool,
}

impl State {
    pub(crate) fn installation_lease(&self) -> Result<Option<std::sync::Arc<dyn Send + Sync>>> {
        crate::transition_capacity::installation_lease(self.transition.as_ref(), None)
    }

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
                Job::Other(body) => {
                    if self.published.sequence.ensure_current().is_err() {
                        self.fenced = true;
                    } else {
                        body(self);
                    }
                }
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
            if self.fenced || !self.connection.is_autocommit() {
                // Neither the connection nor its sequence allocator is a
                // valid recovery source. Fail accepted writes exactly once
                // and discard pending reads before retiring this worker.
                self.published.sequence.fence();
                self.live.originals.retired.suspend();
                self.signals.fence();
                receiver.close();
                while let Some(job) = next.take().or_else(|| receiver.blocking_recv()) {
                    if let Job::Write { run, .. } = job {
                        Self::fail_unrun(run, Error::Storage);
                    }
                }
                break;
            }
        }
    }

    fn execute(db: &rusqlite::Connection, sql: &str) -> Result<()> {
        db.prepare_cached(sql)
            .and_then(|mut s| s.execute([]))
            .map(|_| ())
            .map_err(storage)
    }

    fn begin(&self, db: &rusqlite::Connection) -> Result<()> {
        if self.fenced {
            return Err(Error::Storage);
        }
        db.prepare_cached("BEGIN IMMEDIATE")
            .and_then(|mut s| s.execute([]))
            .map(|_| ())
            .map_err(|error| match error.sqlite_error_code() {
                Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
                    Error::Contended
                }
                _ => Error::Storage,
            })
    }

    /// A failed COMMIT may have persisted all of its writes. Autocommit
    /// alone cannot distinguish that case from SQLite's automatic rollback.
    /// Reuse this worker only if no COMMIT was attempted or we positively
    /// rolled back the still-active transaction.
    pub(crate) fn rollback_proven(db: &rusqlite::Connection, attempted_commit: bool) -> bool {
        if db.is_autocommit() {
            return !attempted_commit;
        }
        Self::execute(db, "ROLLBACK").is_ok() && db.is_autocommit()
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
        self.run_started(jobs, guarded, None)
    }

    pub(super) fn publish_one(
        &mut self,
        run: WriteRun,
        pin: impl FnOnce(&mut dyn FnMut()),
    ) -> Result<()> {
        let writes = self.published.writes.clone();
        let turn = writes.begin_turn();
        let begin = meter::snapshot();
        self.begin(&self.connection)?;
        let mut prepared = Some((run, turn));
        pin(&mut || {
            // The pin controls when the one job runs, never its verdict.
            if let Some((run, turn)) = prepared.take() {
                self.run_started(vec![run], None, Some((begin, turn)));
            }
        });
        if prepared.is_none() {
            return Ok(());
        }
        if !Self::rollback_proven(&self.connection, false) {
            self.fenced = true;
            return Err(Error::Storage);
        }
        Err(Error::Forbidden("installed resource withdrawn"))
    }

    fn run_started(
        &mut self,
        jobs: Vec<WriteRun>,
        guarded: Option<&rusqlite::Connection>,
        mut started: Option<(Cost, super::WriterTurn<'_>)>,
    ) {
        debug_assert!((guarded.is_none() && started.is_none()) || jobs.len() == 1);
        let lone = jobs.len() == 1;
        let mut jobs = jobs.into_iter().peekable();
        while jobs.peek().is_some() {
            let db = guarded.unwrap_or(&self.connection);
            // Guard every exit, including failed admission, rollback, and a
            // lost commit acknowledgment. This is separate from commit progress.
            let (begin_at, turn) = match started.take() {
                Some(owned) => owned,
                None => {
                    let turn = self.published.writes.begin_turn();
                    let begin_at = meter::snapshot();
                    if let Err(error) = self.begin(db) {
                        for run in jobs {
                            Self::fail_unrun(run, error.clone());
                        }
                        return;
                    }
                    (begin_at, turn)
                }
            };
            // BEGIN IMMEDIATE is the ordering boundary for both writers.
            // Adopt only committed names. No history scan on movement.
            if self
                .published
                .sequence
                .adopt(&mut self.keys, &mut self.live.originals)
                .and_then(|()| self.published.sequence.begin_order(&mut self.keys, db))
                .is_err()
            {
                self.fenced = true;
                self.live.originals.retired.suspend();
                let _ = Self::execute(db, "ROLLBACK");
                for run in jobs {
                    Self::fail_unrun(run, Error::Storage)
                }
                return;
            }
            let begin_cost = meter::since(begin_at);
            let bounds = (self.keys, self.tally);
            let mut undo_all: Vec<Undo> = Vec::new();
            let mut ready: Vec<Ready> = Vec::new();
            let mut session_runs = Vec::new();
            let mut bytes = 0usize;
            let mut aborted = false;
            let mut indeterminate: Option<Reply> = None;
            for run in jobs.by_ref() {
                let started = meter::snapshot();
                if !lone && Self::execute(db, "SAVEPOINT job").is_err() {
                    Self::fail_unrun(run, Error::Storage);
                    aborted = true;
                    break;
                }
                let job_bounds = (self.keys, self.tally);
                let mut tx = Tx {
                    movement: Default::default(),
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
                    session_appended: false,
                    session_run: None,
                    session_guard: None,
                    appended: Vec::new(),
                    bytes: 0,
                    poisoned: None,
                    #[cfg(feature = "fault-injection")]
                    commit_fault: &self.published.commit_fault,
                    #[cfg(feature = "fault-injection")]
                    fault_hit: false,
                };
                let Some(ran) = run(Ok(&mut tx)) else {
                    continue;
                };
                // A job can lose the transaction while it still owns staged
                // facts. Never let a deferred INSERT commit by itself after
                // SQLite rolled back the group. The check below also catches
                // a rollback during the flush.
                if ran.error.is_none() && tx.poisoned.is_none() && !db.is_autocommit() {
                    if let Err(e) = tx.flush_moves() {
                        tx.poisoned = Some(e);
                    }
                }
                let Tx {
                    session_run,
                    session_guard,
                    charges,
                    offer_changes,
                    issuance,
                    undo,
                    finished,
                    pending_control_publications,
                    appended,
                    bytes: job_bytes,
                    poisoned,
                    #[cfg(feature = "fault-injection")]
                    fault_hit,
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
                    indeterminate = Some(ran.reply);
                    aborted = true;
                    break;
                }
                match error {
                    None => {
                        if !lone && Self::execute(db, "RELEASE job").is_err() {
                            (self.keys, self.tally) = job_bounds;
                            self.live.undo(undo);
                            drop(charges);
                            indeterminate = Some(ran.reply);
                            aborted = true;
                            break;
                        }
                        session_runs.extend(session_run);
                        bytes += job_bytes;
                        undo_all.extend(undo);
                        ready.push(Ready {
                            session_guard,
                            charges,
                            offer_changes,
                            issuance,
                            reply: ran.reply,
                            cost: meter::since(started),
                            finished,
                            appended,
                            #[cfg(feature = "fault-injection")]
                            fault_hit,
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
                        if rolled.is_err() {
                            // The application rejection is definitive only
                            // after its rollback. Fail the whole group and
                            // notify the owner after the cleanup attempt.
                            indeterminate = Some(ran.reply);
                            aborted = true;
                            break;
                        }
                        (ran.reply)(Err(error));
                        if lone {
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
                if !Self::rollback_proven(db, false) {
                    self.fenced = true;
                    self.live.originals.retired.suspend();
                    self.signals.fence();
                }
                if let Some(reply) = indeterminate {
                    reply(Err(Error::Storage));
                }
                return;
            }
            let mut suspended = Vec::new();
            for job in &ready {
                self.signals
                    .suspend(&job.offer_changes, &job.finished, &mut suspended);
            }
            let commit_at = meter::snapshot();
            // All shard waits and later jobs are behind us. A sibling may
            // depend on any provisional row, so a denied guard invalidates
            // the group. Never convert an uncertain rollback into a refusal.
            // Test fault: a proven rollback of the whole group, reported to
            // guarded jobs exactly as a group lost before COMMIT.
            #[cfg(feature = "fault-injection")]
            if ready.iter().any(|job| job.fault_hit) {
                aborted = true;
            }
            let mut _installation = None;
            let denied = if aborted {
                None
            } else {
                ready
                    .iter_mut()
                    .position(|job| job.session_guard.as_mut().is_some_and(|guard| !guard()))
                    .or_else(|| {
                        // Finish-only jobs can release a promise without
                        // charging another row. Fence the whole writer once
                        // after every decision guard, including those jobs.
                        match self.installation_lease() {
                            Ok(lease) => {
                                _installation = lease;
                                None
                            }
                            Err(_) => Some(0),
                        }
                    })
            };
            let attempted = !aborted && denied.is_none();
            let retiring = attempted && self.tally.purged_total != bounds.1.purged_total;
            if retiring {
                self.live.originals.retired.suspend();
            }
            let committed = attempted
                && self
                    .published
                    .sequence
                    .commit_group(
                        bounds.0.session_seq,
                        self.keys.session_seq,
                        self.keys.ordinary_high,
                        &session_runs,
                        db,
                        &mut self.live.originals.pending,
                        |operations| {
                            Self::execute(db, "COMMIT")?;
                            #[cfg(test)]
                            if tests::LOSE_COMMIT_ACK.replace(false) {
                                return Err(Error::Storage);
                            }
                            // Publish only after the outer COMMIT, while
                            // readers and writers still share the head lock.
                            operations.apply(&self.live.moves, &undo_all);
                            self.published.devices.committed(&mut undo_all);
                            Ok(())
                        },
                    )
                    .is_ok();
            if !committed {
                let rolled_back = Self::rollback_proven(db, attempted);
                drop(turn);
                if rolled_back {
                    crate::offer_dispatch::Signals::rollback(suspended);
                    (self.keys, self.tally) = bounds;
                    self.live.undo(undo_all);
                    if retiring {
                        self.live.originals.retired.rolled_back();
                    }
                } else {
                    self.fenced = true;
                    self.live.originals.retired.suspend();
                    self.signals.fence();
                    for job in &mut ready {
                        job.charges.uncertain();
                    }
                }
                for (i, job) in ready.into_iter().enumerate() {
                    drop(job.charges);
                    let error = match denied {
                        Some(index) if rolled_back && index == i => {
                            Error::Forbidden("withdrawn Session commit")
                        }
                        Some(_) if rolled_back => Error::Busy,
                        None if rolled_back && aborted && job.session_guard.is_some() => {
                            Error::Busy
                        }
                        _ => Error::Storage,
                    };
                    (job.reply)(Err(error));
                }
                if let Some(reply) = indeterminate {
                    reply(Err(Error::Storage));
                }
                if aborted || self.fenced {
                    for run in jobs.by_ref() {
                        Self::fail_unrun(run, Error::Storage);
                    }
                }
                continue;
            }
            let commit_cost = meter::since(commit_at);
            drop(turn);
            if retiring {
                self.live.originals.retired.committed(&undo_all);
            }
            for job in &mut ready {
                if let Some(journal) = &self.transition {
                    job.charges.committed(journal, &job.finished);
                }
                self.signals
                    .publish(&job.offer_changes, &job.finished, &self.live.moves);
            }
            self.publish();
            if !ready.is_empty() {
                self.published.writes.committed();
            }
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
    fn fail_unrun(run: WriteRun, error: Error) {
        let _ = run(Err(error));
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
                    &self.live.moves.invitations,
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

#[cfg(test)]
mod tests {
    use crate::{Config, Durable, Error};
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    };

    thread_local! {
        // Set only on the private thread of the test's ordered worker.
        pub(super) static LOSE_COMMIT_ACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    fn writer() -> Durable {
        Durable::open(
            std::path::Path::new(":memory:"),
            Config {
                installation_id: [1; 16],
                id_secret: [2; 32],
                checkpoint_every: 0,
                ..Config::default()
            },
        )
        .expect("open")
    }

    #[tokio::test]
    async fn resource_pin_wraps_the_only_commit_and_refusal_leaves_no_receipt() {
        let d = writer();
        let writes = d.write_progress();
        let initial = writes.generation();
        let refused = d
            .write_published(
                |_| {},
                |_| -> crate::Result<()> {
                    panic!("a refused pin cannot enter the transaction body")
                },
            )
            .await;
        assert!(matches!(refused, Err(Error::Forbidden(_))));
        assert_eq!(writes.generation(), initial);
        let rolled_back = d
            .write_published(
                |commit| commit(),
                |tx| {
                    tx.provision_tenant("withdrawn")?;
                    Err::<(), _>(Error::Conflict("publication rollback"))
                },
            )
            .await;
        assert!(matches!(rolled_back, Err(Error::Conflict(_))));
        assert_eq!(writes.generation(), initial);
        let held = writes.clone();
        let receipt = d
            .write_published(
                move |commit| {
                    assert_eq!(held.generation(), initial);
                    commit();
                    // Progress is the worker's actual post-COMMIT event.
                    assert_eq!(held.generation(), initial + 1);
                    commit();
                },
                |tx| tx.provision_tenant("selected"),
            )
            .await
            .unwrap();
        assert_eq!(receipt.value.get(), 1);
        assert_eq!(receipt.group, 1);
        assert_eq!(writes.generation(), initial + 1);
        d.close();
    }

    #[tokio::test]
    async fn failed_rollback_is_indeterminate_for_lone_and_grouped_observers() {
        for grouped in [false, true] {
            let d = writer();
            // Drain the next group deterministically, with no timing delay.
            let (enter, entered) = mpsc::channel();
            let (release, hold) = mpsc::channel();
            let blocker = d
                .try_write(move |_| {
                    enter.send(()).expect("notify");
                    let _ = hold.recv();
                    Ok(())
                })
                .expect("blocker");
            entered.recv().expect("worker entered");
            let sibling = grouped.then(|| {
                d.try_write(|tx| tx.provision_tenant("first"))
                    .expect("sibling")
            });
            let (done, observed) = tokio::sync::oneshot::channel();
            let denied = Arc::new(AtomicBool::new(false));
            let fault = denied.clone();
            d.try_write_observed(
                move |tx| {
                    tx.provision_tenant("declined")?;
                    // Unmetered test connection only. Deny the first ROLLBACK
                    // or ROLLBACK TO and allow the outer cleanup to run.
                    tx.sql.authorizer(Some(move |ctx: AuthContext<'_>| {
                        let rollback = if grouped {
                            matches!(
                                ctx.action,
                                AuthAction::Savepoint {
                                    operation: TransactionOperation::Rollback,
                                    ..
                                }
                            )
                        } else {
                            matches!(
                                ctx.action,
                                AuthAction::Transaction {
                                    operation: TransactionOperation::Rollback
                                }
                            )
                        };
                        if rollback && !fault.swap(true, Ordering::AcqRel) {
                            Authorization::Deny
                        } else {
                            Authorization::Allow
                        }
                    }));
                    Err::<(), _>(Error::Forbidden("withdrawn"))
                },
                move |result| {
                    let _ = done.send(result);
                },
            )
            .expect("enqueue");
            release.send(()).expect("release");
            blocker.wait().await.expect("blocker committed");
            assert!(matches!(
                observed.await.expect("completion"),
                Err(Error::Storage)
            ));
            assert!(denied.load(Ordering::Acquire));
            if let Some(sibling) = sibling {
                assert!(matches!(sibling.wait().await, Err(Error::Storage)));
            }
            for id in ["first", "declined"] {
                assert!(d
                    .read(move |r| r.tenant_by_id(id))
                    .await
                    .expect("read")
                    .value
                    .is_none());
            }
            assert_eq!(
                d.write(|tx| tx.provision_tenant("after"))
                    .await
                    .expect("next commit")
                    .value
                    .get(),
                1
            );
            d.close();
        }
    }

    fn deny_rollback(ctx: AuthContext<'_>) -> Authorization {
        if matches!(
            ctx.action,
            AuthAction::Transaction {
                operation: TransactionOperation::Rollback
            }
        ) {
            Authorization::Deny
        } else {
            Authorization::Allow
        }
    }

    #[tokio::test]
    async fn failed_cleanup_cannot_expose_a_tentative_result_to_a_recovery_read() {
        let d = writer();
        let (enter, entered) = mpsc::channel();
        let (release, hold) = mpsc::channel();
        let failed = d
            .try_write(move |tx| {
                tx.provision_tenant("tentative")?;
                tx.sql.authorizer(Some(deny_rollback));
                enter.send(()).expect("notify");
                let _ = hold.recv();
                Err::<(), _>(Error::Forbidden("withdrawn"))
            })
            .expect("enqueue");
        entered.recv().expect("worker entered");
        let (done, observed) = tokio::sync::oneshot::channel();
        d.try_write_observed(
            |_| -> crate::Result<()> { panic!("ran on an unclean connection") },
            move |r| {
                let _ = done.send(r);
            },
        )
        .expect("queued");
        release.send(()).expect("release");
        assert!(matches!(failed.wait().await, Err(Error::Storage)));
        assert!(matches!(
            observed.await.expect("observation"),
            Err(Error::Storage)
        ));
        assert!(matches!(
            d.read(|r| r.tenant_by_id("tentative")).await,
            Err(Error::Closed)
        ));
        d.close();
    }

    #[tokio::test]
    async fn expired_replacement_lost_purge_ack_blocks_held_receipts_until_verified_reopen() {
        use crate::{
            Accept, AcceptIntent, Command, OperationAuthority, OperationSource, Outcome,
            ReplacementAuthority, ReplacementTransport,
        };
        let config = Config {
            installation_id: [1; 16],
            id_secret: [2; 32],
            checkpoint_every: 0,
            ..Config::default()
        };
        let scratch = std::env::temp_dir().join(format!(
            "connect-retire-{}-{}",
            std::process::id(),
            config.owner_epoch
        ));
        std::fs::create_dir(&scratch).unwrap();
        let path = scratch.join("state.sqlite");
        let db = Durable::open(&path, config.clone()).unwrap();
        let (owner, handle) = db
            .write(|tx| {
                let tenant = tx.provision_tenant("tenant")?;
                let owner = tx.provision_principal(tenant, "caller")?;
                let source = OperationSource {
                    conversation_id: "room".into(),
                    session_id: "session".into(),
                    connection_id: Some("old".into()),
                    expected_revision: Some(1),
                    authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
                        private_consultation: None,
                        transport: Some(ReplacementTransport::Native),
                        actor_participant_id: "actor".into(),
                        actor_epoch: 2,
                        initiator_identity: "caller".into(),
                        retained_identity: "peer".into(),
                        source_connection_id: "old".into(),
                        retained_connection_id: "retained".into(),
                        candidate_connection_id: None,
                        video: None,
                    })),
                };
                let intent = AcceptIntent {
                    owner,
                    operation_id: b"move",
                    command: Command::ConnectionReplace,
                    digest: &[7; 32],
                    session: None,
                    terminal_reserve: Some(2),
                    expires_at: None,
                    journal: None,
                };
                let Accept::New(handle) = tx.accept_with_source(intent, Some(&source))? else {
                    panic!("fresh replacement");
                };
                Ok((owner, handle))
            })
            .await
            .unwrap()
            .value;
        let held = db
            .write(move |tx| tx.finish(handle, Outcome::Succeeded(Some(b"private"))))
            .await
            .unwrap()
            .value;
        db.close_period().await.unwrap();
        assert!(db.expired_replacement(owner, b"move").unwrap().is_none());
        // Inspect the same reply fence while WAL is committing. No active
        // lookup can approve the held receipt on the provisional state.
        let during = Arc::new(AtomicBool::new(false));
        let observed = during.clone();
        db.other(move |state| {
            let retired = state.live.originals.retired.clone();
            state.connection.commit_hook(Some(move || {
                observed.store(
                    matches!(retired.lookup(owner, b"move"), Err(Error::Closed)),
                    Ordering::Release,
                );
                false
            }));
            LOSE_COMMIT_ACK.set(true);
            Ok(())
        })
        .await
        .unwrap();
        assert!(matches!(
            db.purge_operation_range(1, 1, i64::MAX).await,
            Err(Error::Storage)
        ));
        assert!(during.load(Ordering::Acquire));
        assert!(matches!(
            db.expired_replacement(owner, &held.operation_id),
            Err(Error::Closed)
        ));
        assert!(matches!(
            db.committed_session_operation(owner, &held.operation_id),
            Err(Error::Closed)
        ));
        db.close();
        let reopened = Durable::open(
            &path,
            Config {
                owner_epoch: Config::default().owner_epoch,
                ..config
            },
        )
        .unwrap();
        assert!(matches!(
            reopened.committed_session_operation(owner, &held.operation_id),
            Ok(crate::movement_ledger::SessionLookup::Absent)
        ));
        let witness = reopened
            .expired_replacement(owner, &held.operation_id)
            .unwrap()
            .unwrap();
        assert_eq!(witness.op, held.op);
        assert_eq!(witness.digest, held.digest);
        assert_eq!(witness.source.replacement().unwrap().actor_epoch, 2);
        assert_eq!(reopened.counters().live_operations, 0);
        reopened.close();
        std::fs::remove_dir_all(scratch).unwrap();
    }

    #[tokio::test]
    async fn ambiguous_commit_fences_the_group_until_verified_reopen() {
        use crate::session_journal::{Delivery, Entry, Fact, Phase};
        fn change(id: &str) -> Fact {
            Fact {
                tenant_k: 7,
                conversation_k: Some(11),
                session_k: Some(13),
                subject_kind: 7,
                subject_k: 13,
                revision: Some(1),
                actor_k: 17,
                occurred_ms: 1_700_000_000_000,
                phase: Phase::Immediate {
                    mutation_id: id.to_owned(),
                    digest: [41; 32],
                },
                body: id.as_bytes().to_vec(),
                deliveries: vec![Delivery {
                    recipient_k: 17,
                    membership_epoch: Some(1),
                    projection: 1,
                }],
            }
        }
        // An unprovable rollback of a denied final guard must also retire
        // the worker. Neither an ordinary refusal nor Busy is safe then.
        for (persisted, failed_rollback) in [(false, false), (true, false), (false, true)] {
            let config = Config {
                installation_id: [1; 16],
                id_secret: [2; 32],
                checkpoint_every: 0,
                // Commit after two of three queued jobs. The third must
                // never run on the allocator of an uncertain group.
                group_bytes: 300,
                ..Config::default()
            };
            let scratch = std::env::temp_dir().join(format!(
                "connect-commit-{}-{}",
                std::process::id(),
                config.owner_epoch
            ));
            std::fs::create_dir(&scratch).expect("private scratch");
            let path = scratch.join("state.sqlite");
            let d = Durable::open(&path, config.clone()).expect("open");
            let (enter, entered) = mpsc::channel();
            let (release, hold) = mpsc::channel();
            let blocker = d
                .try_write(move |_| {
                    enter.send(()).expect("notify");
                    let _ = hold.recv();
                    Ok(())
                })
                .expect("blocker");
            entered.recv().expect("worker entered");
            let (done, observed) = tokio::sync::oneshot::channel();
            d.try_write_observed(
                move |tx| {
                    let seq = tx.append_session_facts(&[change("first")])?;
                    tx.guard_session_commit(move || !failed_rollback)?;
                    if failed_rollback {
                        tx.sql.authorizer(Some(deny_rollback));
                    } else if persisted {
                        // Actually commit to WAL, but lose the result.
                        LOSE_COMMIT_ACK.set(true);
                    } else {
                        // SQLite rolls back the COMMIT itself. Autocommit
                        // resumes in both outcomes, so the caller must fence.
                        tx.sql.commit_hook(Some(|| true));
                    }
                    Ok(seq)
                },
                move |answer| {
                    let _ = done.send(answer);
                },
            )
            .expect("first");
            let sibling = d
                .try_write(|tx| tx.append_session_facts(&[change("second")]))
                .expect("second");
            let next = d
                .try_write(|_| -> crate::Result<()> { panic!("reused uncertain allocator") })
                .expect("third");
            release.send(()).expect("release");
            blocker.wait().await.expect("blocker committed");
            assert!(matches!(
                observed.await.expect("observation"),
                Err(Error::Storage)
            ));
            assert!(matches!(sibling.wait().await, Err(Error::Storage)));
            assert!(matches!(next.wait().await, Err(Error::Storage)));
            assert!(matches!(
                d.read(|r| r.session_recovery(0, 10)).await,
                Err(Error::Closed)
            ));
            assert!(matches!(
                d.write(|tx| tx.append_session_facts(&[change("next")]))
                    .await,
                Err(Error::Closed)
            ));
            d.close();
            let reopened = Durable::open(
                &path,
                Config {
                    owner_epoch: Config::default().owner_epoch,
                    ..config
                },
            )
            .expect("verified reopen");
            let expected = if persisted {
                vec![
                    Entry {
                        seq: 1,
                        fact: change("first"),
                    },
                    Entry {
                        seq: 2,
                        fact: change("second"),
                    },
                ]
            } else {
                Vec::new()
            };
            assert_eq!(
                reopened
                    .read(|r| r.session_recovery(0, 10))
                    .await
                    .expect("recovery")
                    .value,
                expected
            );
            assert_eq!(
                reopened
                    .write(|tx| tx.append_session_facts(&[change("next")]))
                    .await
                    .expect("new owner")
                    .value,
                vec![if persisted { 3 } else { 1 }]
            );
            reopened.close();
            std::fs::remove_dir_all(scratch).expect("remove scratch");
        }
    }
}
