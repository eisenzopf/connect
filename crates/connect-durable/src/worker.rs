//! The ordered durable worker. One thread owns the write connection; jobs
//! arrive on a bounded queue in order and each caller awaits its own
//! completion. Waiters for an outcome or for new journal entries are woken by
//! the commit that makes them true; nothing sleeps or polls.
//!
//! # Group commit
//!
//! The worker takes the next job, then drains whatever write jobs are
//! already queued, up to [`Config::group_jobs`], into one transaction: one
//! fsync covers them all. There is no hold timer: a lone job commits at once.
//! A job runs inside its own SAVEPOINT; if it fails (its closure returns an
//! error or a writer poisoned it), only its savepoint rolls back, its caller
//! gets its own error at once, and the other jobs commit. When the bytes the
//! jobs bound reach [`Config::group_bytes`] the transaction commits and the
//! rest of the drained jobs start the next one. A lone job runs without a
//! savepoint. If COMMIT itself fails, every job of that transaction gets
//! [`Error::Storage`]. No closure is retried. If SQLite can no longer
//! prove rollback, the worker retires. Only a fresh verified installation
//! owner can rebuild the counters and reconcile the original receipts.
//! A Session or acceptance guard runs after the last savepoint. A refusal there
//! rolls back the entire transaction, including any jobs that may have read
//! the denied proposal. No sibling is silently reissued.
//!
//! Reads, waits and maintenance jobs (purge, retention) never join a group:
//! a read sees only committed state, and maintenance runs in its own short
//! transaction so it never lengthens a write group's commit.
//!
//! # Counters (R5b)
//!
//! The worker is the one owner of the live-operation, journal-event and
//! journal-delivery counters. They are derived from the dense key bounds,
//! the purge ledger and the period catalog (`Tally`), changed only by
//! committed jobs, and published to atomics after COMMIT. At open they are
//! rebuilt from `max(key)`, the ledger row and the catalog: O(1), no
//! COUNT(*) and no row written per admission. A job that rolls back (its
//! savepoint, its lone transaction, or a whole group whose COMMIT or
//! transaction failed) restores the bounds it moved, so keys stay dense.
//!
//! Per-tenant counts (operations and deliveries, R5b's per-tenant
//! `consumed`) are kept in memory, changed by the same jobs and undone with
//! them, and rebuilt at open from the closed periods' totals plus a scan of
//! the current period ([`crate::journal`]). The queued term of R5b's `committed + queued` is held by the
//! runtime's capacity module, which admits before it queues (boundary
//! ruling, 2026-12-13); the writer publishes the committed term.
#[path = "worker_commit.rs"]
mod commit;
#[path = "worker_counts.rs"]
mod counts;
#[path = "worker_ending.rs"]
mod ending;
#[path = "worker_open.rs"]
mod open;
#[path = "worker_receipt.rs"]
mod receipt;
pub use counts::{Counters, LiveSizes};
pub(crate) use counts::{Live, Tally, Undo};
pub use open::Config;
pub use receipt::WriteSlot;

use crate::ids::IdCodec;
use crate::journal::{self, JournalRecord, Period};
use crate::keys::{ConversationKey, Keys, OpKey, PrincipalKey};
use crate::membership::{self, Snapshot};
use crate::operations::{self, OperationRecord};
use crate::{external_effects, meter, Error, Result, TransitionJournal};
use rusqlite::Connection;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

/// SQL work one job did, counted by SQLite's hooks on the worker connection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cost {
    /// Every statement SQLite ran, BEGIN/COMMIT/SAVEPOINT/RELEASE included.
    pub statements: u64,
    /// BEGIN, COMMIT, ROLLBACK, SAVEPOINT and RELEASE among them.
    pub control_statements: u64,
    /// Virtual-machine steps (progress handler with period 1).
    pub vm_steps: u64,
}

impl Cost {
    /// Statements that read or wrote rows.
    pub fn data_statements(&self) -> u64 {
        self.statements - self.control_statements
    }
}

impl std::ops::Add for Cost {
    type Output = Cost;
    fn add(self, other: Cost) -> Cost {
        Cost {
            statements: self.statements + other.statements,
            control_statements: self.control_statements + other.control_statements,
            vm_steps: self.vm_steps + other.vm_steps,
        }
    }
}

/// A completed job.
#[derive(Debug)]
pub struct Done<R> {
    pub value: R,
    /// This job's own work. A lone job includes its BEGIN and COMMIT; a job
    /// in a group includes its SAVEPOINT and RELEASE, not the shared COMMIT.
    pub cost: Cost,
    /// Write jobs that committed in the same transaction (1 for a lone job).
    pub group: usize,
}

#[derive(Default)]
struct Published {
    writes: Arc<WriteProgress>,
    devices: Arc<crate::device_ledger::Names>,
    sequence: Arc<crate::movement::Sequence>,
    live_operations: AtomicI64,
    journal_events: AtomicI64,
    journal_deliveries: AtomicI64,
    checkpoint_requests: AtomicI64,
    /// Set by the checkpoint thread after a full backfill: the writer then
    /// copies the few frames committed since, between transactions, so its
    /// next transaction restarts the WAL.
    backfilled: AtomicBool,
    wal_restarts: AtomicI64,
    period_close_failures: AtomicI64,
    /// Test fault: the next group whose Session batch matches fails its
    /// COMMIT once, with the rollback proven. Absent from production builds.
    #[cfg(feature = "fault-injection")]
    commit_fault: std::sync::Mutex<Option<CommitFault>>,
}

#[cfg(feature = "fault-injection")]
pub(crate) type CommitFault = Box<dyn Fn(&[crate::session_journal::Fact]) -> bool + Send>;

// The closure owns admission leases. It is called once, and stays alive
// in the ready group until the commit or rollback callback returns.
type SessionGuard = Box<dyn Fn() -> bool + Send>;

/// One job's view of the write transaction. Only the writer modules issue
/// its SQL.
pub struct Tx<'c> {
    pub(crate) movement: crate::movement_ledger::Batch,
    /// Allocated only for jobs that issue operation handles.
    pub(crate) issuance: Option<Arc<AtomicBool>>,
    pub(crate) charges: crate::transition_capacity::Charges,
    pub(crate) offer_changes: Vec<crate::offer_dispatch::Change>,
    pub(crate) sql: &'c Connection,
    pub(crate) transition: Option<&'c TransitionJournal>,
    pub(crate) installation: &'c [u8; 16],
    pub(crate) periods: &'c [Period],
    pub(crate) epoch: i64,
    pub(crate) keys: &'c mut Keys,
    pub(crate) tally: &'c mut Tally,
    pub(crate) live: &'c mut Live,
    pub(crate) undo: Vec<Undo>,
    pub(crate) finished: Vec<OperationRecord>,
    /// Each successful selection, reconciliation or Session end must issue
    /// its own confirmed publication in this job before commit.
    pub(crate) pending_control_publications: usize,
    /// One bounded batch per job, including all of its deliveries.
    pub(crate) session_appended: bool,
    pub(crate) session_run: Option<(i64, i64)>,
    session_guard: Option<SessionGuard>,
    pub(crate) appended: Vec<i64>,
    pub(crate) bytes: usize,
    poisoned: Option<Error>,
    #[cfg(feature = "fault-injection")]
    pub(crate) commit_fault: &'c std::sync::Mutex<Option<CommitFault>>,
    #[cfg(feature = "fault-injection")]
    pub(crate) fault_hit: bool,
}

impl Tx<'_> {
    /// Register a single nonblocking authority check after provisional
    /// work. Keep captured leases through COMMIT even on a dropped waiter.
    /// No I/O or blocking lock acquisition is allowed inside this predicate.
    pub fn guard_session_commit(
        &mut self,
        current: impl Fn() -> bool + Send + 'static,
    ) -> Result<()> {
        if !self.session_appended || self.session_guard.is_some() {
            return self.poison(Error::Conflict("expected one guard after a Session append"));
        }
        self.session_guard = Some(Box::new(current));
        Ok(())
    }

    /// Fence a new operation acceptance at the same group boundary. Only
    /// this job's provisional handle may register its one nonblocking
    /// predicate. A replay or an older committed handle cannot supply it.
    pub fn guard_accept_commit(
        &mut self,
        accepted: &crate::Accepted,
        current: impl Fn() -> bool + Send + 'static,
    ) -> Result<()> {
        if self.session_guard.is_some()
            || !self
                .issuance
                .as_ref()
                .is_some_and(|issued| Arc::ptr_eq(issued, &accepted.issuance))
        {
            return self.poison(Error::Conflict("expected this job's fresh acceptance"));
        }
        self.session_guard = Some(Box::new(current));
        Ok(())
    }

    /// Order the setup ticket with withdrawal in the final group turn.
    pub fn guard_setup_commit(
        &mut self,
        ticket: &crate::movement_ledger::Ticket,
        current: impl Fn() -> bool + Send + 'static,
    ) -> Result<()> {
        if self.session_guard.is_some()
            || !self
                .issuance
                .as_ref()
                .is_some_and(|v| Arc::ptr_eq(v, &ticket.issuance))
        {
            return self.poison(Error::Conflict("expected this job's setup ticket"));
        }
        self.session_guard = Some(Box::new(current));
        Ok(())
    }

    /// Reads inside this transaction, for example the unfinished rows that
    /// restart recovery judges and then closes in the same transaction.
    pub fn reads(&self) -> Reads<'_> {
        Reads {
            keys: Some(self.keys),
            sql: self.sql,
            addresses: Some(&self.live.originals.addresses),
            originals: None,
            moves: Some(&self.live.moves),
            installation: self.installation,
            periods: self.periods,
        }
    }

    /// Count a change to a tenant's live operations or deliveries; undone
    /// if the job rolls back.
    /// Accepts and deliveries: counted for the tenant and in the current
    /// period's totals. Undone if the job rolls back.
    pub(crate) fn tenant_add(&mut self, tenant: i64, operations: i64, deliveries: i64) {
        self.tenant_change(tenant, operations, deliveries, true);
    }

    /// Purged operations: leave the tenant's count, not the period's
    /// accepts.
    pub(crate) fn tenant_purged(&mut self, tenant: i64, operations: i64) {
        self.tenant_change(tenant, -operations, 0, false);
    }

    fn tenant_change(&mut self, tenant: i64, operations: i64, deliveries: i64, in_period: bool) {
        self.live
            .tenant_add(tenant, operations, deliveries, in_period);
        self.undo.push(Undo::Tenant {
            tenant,
            operations,
            deliveries,
            in_period,
        });
    }

    /// Mark this job's group for the armed one-shot commit fault.
    #[cfg(feature = "fault-injection")]
    pub(crate) fn arm_commit_fault(
        &mut self,
        facts: &[crate::session_journal::Fact],
    ) -> Result<()> {
        if self.fault_hit {
            return Ok(());
        }
        let mut armed = self.commit_fault.lock().map_err(|_| Error::Storage)?;
        if armed.as_ref().is_some_and(|hit| hit(facts)) {
            *armed = None;
            self.fault_hit = true;
        }
        Ok(())
    }

    /// Test fault: abort the whole transaction from inside a job, as an I/O
    /// error would. Every job of the group fails and every counter the group
    /// moved is restored.
    #[cfg(feature = "fault-injection")]
    pub fn fault_abort_transaction(&mut self) {
        let _ = self.sql.execute_batch("ROLLBACK");
    }

    /// Test fault: the journal file has no room from this statement on, as
    /// on a full disk. The writer's own connection may not grow the file by
    /// one more page, so SQLite refuses the next statement that needs a new
    /// page. A change that fits pages the file already has still succeeds.
    /// Returns the limit that was in force, for `fault_file_has_room`.
    #[cfg(feature = "fault-injection")]
    pub fn fault_file_is_full(&mut self) -> Result<i64> {
        let before = self
            .sql
            .query_row("PRAGMA max_page_count", [], |row| row.get::<_, i64>(0))
            .map_err(crate::check::storage)?;
        let pages = self
            .sql
            .query_row("PRAGMA page_count", [], |row| row.get::<_, i64>(0))
            .map_err(crate::check::storage)?;
        self.fault_file_has_room(pages)?;
        Ok(before)
    }

    /// Test fault: let the journal file grow to `pages` pages again.
    #[cfg(feature = "fault-injection")]
    pub fn fault_file_has_room(&mut self, pages: i64) -> Result<()> {
        let now = self
            .sql
            .query_row(&format!("PRAGMA max_page_count={pages}"), [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(crate::check::storage)?;
        if now == pages {
            Ok(())
        } else {
            Err(Error::Storage)
        }
    }

    /// Subprocess fault after the movement batch has been inserted but
    /// before COMMIT. A refused append never reaches this guard.
    #[cfg(feature = "fault-injection")]
    pub fn fault_exit_after_move_insert(&mut self, code: i32) -> Result<()> {
        if !self.movement.finishing() || self.session_guard.is_some() {
            return self.poison(Error::Conflict("expected a staged movement outcome"));
        }
        self.session_guard = Some(Box::new(move || std::process::exit(code)));
        Ok(())
    }

    /// A writer found a violation after its statement ran: this job's
    /// savepoint rolls back even if the caller ignores the error.
    pub(crate) fn poison<T>(&mut self, error: Error) -> Result<T> {
        self.poisoned = Some(error.clone());
        Err(error)
    }
}

/// Reads on the worker connection, ordered after every earlier write.
pub struct Reads<'c> {
    pub(crate) keys: Option<&'c Keys>,
    pub(crate) addresses: Option<&'c crate::provisioning::Addresses>,
    pub(crate) moves: Option<&'c crate::movement_ledger::Ledger>,
    // Only an ordered, committed read may rule out an absent operation.
    pub(crate) originals: Option<&'c crate::originals::Originals>,
    pub(crate) sql: &'c Connection,
    pub(crate) installation: &'c [u8; 16],
    pub(crate) periods: &'c [Period],
}

/// What a write job reports to the worker after its closure ran.
/// Answers one write job's caller with its cost and group size, or an error.
type Reply = Box<dyn FnOnce(Result<(Cost, usize)>) + Send>;

struct Ran {
    error: Option<Error>,
    reply: Reply,
}

/// Runs the job's closure; given the reason that no transaction could start,
/// it answers the caller with that error without running the closure.
type WriteRun = Box<dyn for<'t, 'c> FnOnce(Result<&'t mut Tx<'c>>) -> Option<Ran> + Send>;

/// A failed external COMMIT must release parked waiters even when no
/// further work arrives. A full queue already gives the worker a turn.
pub(crate) struct MovementWake(mpsc::WeakSender<Job>);

impl MovementWake {
    pub(crate) fn fence(&self) {
        if let Some(sender) = self.0.upgrade() {
            let _ = sender.try_send(Job::Other(Box::new(|_| {})));
        }
    }
}

enum Job {
    Write { run: WriteRun, solo: bool },
    Other(Box<dyn FnOnce(&mut State) + Send>),
}

type JournalWaiter = (
    i64,
    Vec<ConversationKey>,
    oneshot::Sender<Vec<JournalRecord>>,
);

pub(crate) struct State {
    /// This worker must never issue another write or a recovery read.
    pub(crate) fenced: bool,
    signals: crate::offer_dispatch::Signals,
    pub(crate) connection: Connection,
    transition: Option<TransitionJournal>,
    installation: [u8; 16],
    pub(crate) periods: Vec<Period>,
    epoch: i64,
    pub(crate) keys: Keys,
    pub(crate) tally: Tally,
    pub(crate) live: Live,
    published: Arc<Published>,
    outcome_waiters: HashMap<i64, Vec<oneshot::Sender<OperationRecord>>>,
    journal_waiters: HashMap<i64, Vec<JournalWaiter>>,
    group_jobs: usize,
    group_bytes: usize,
    checkpoint_every: u32,
    period_rows: u64,
    /// Rows at which the current period next tries to close: `period_rows`,
    /// or one more `period_rows` past a failed attempt.
    close_at_rows: i64,
    commits: u32,
    checkpointer: Option<std::sync::mpsc::SyncSender<()>>,
}

/// The durable store: a handle to the worker. Share it behind an `Arc`.
pub struct Durable {
    retired: Arc<crate::replacement_expiry::Index>,
    pub(crate) journal_database: Option<std::path::PathBuf>,
    pub(crate) writer: u64,
    epoch: u64,
    installation: [u8; 16],
    ids: IdCodec,
    open_cost: Cost,
    tenant_rebuild_cost: Cost,
    published: Arc<Published>,
    sender: Option<mpsc::Sender<Job>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// A job queued by [`Durable::try_write`] or [`Durable::queue_write`].
pub struct Pending<R>(oneshot::Receiver<Result<Done<R>>>);

impl<R> Pending<R> {
    pub async fn wait(self) -> Result<Done<R>> {
        self.0.await.map_err(|_| Error::Closed)?
    }
}

impl Durable {
    /// Test fault: the next write group containing a Session batch that
    /// `hit` selects is rolled back instead of committed, exactly once. Its
    /// guarded jobs observe a proven rollback (`Busy`), as after a lost
    /// group. Later groups commit normally.
    #[cfg(feature = "fault-injection")]
    pub fn fault_fail_next_commit(
        &self,
        hit: impl Fn(&[crate::session_journal::Fact]) -> bool + Send + 'static,
    ) {
        *self
            .published
            .commit_fault
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(Box::new(hit));
    }

    /// Resolve the original, validated device acceptance. The Store must
    /// still check the caller, appearance and recipient ceiling at disclosure.
    pub fn device_acceptance(
        &self,
        owner: crate::PrincipalKey,
        conversation: i64,
        id: &str,
        original: Option<i64>,
    ) -> Result<Option<Arc<crate::device_ledger::Projection>>> {
        self.published.sequence.ensure_current()?;
        self.published
            .devices
            .accepted(owner, conversation, id, original)
    }

    /// Read a bounded page of committed Session lifetimes for one original
    /// appearance. Store owns the recovery cut and current authorization.
    pub fn retired_device_offers(
        &self,
        recipient: &crate::device_ledger::Recipient,
        room: i64,
        conversation: &str,
        previous: i64,
        through: i64,
    ) -> Result<crate::device_ledger::RetiredPage> {
        self.published.sequence.ensure_current()?;
        self.published
            .devices
            .retired(recipient, room, conversation, previous, through)
    }

    /// Exposes no owner or operation data. This is only a veto for a
    /// preparation that might reuse an active or retired device name.
    pub fn device_name_taken(&self, id: &str) -> Result<bool> {
        self.published.sequence.ensure_current()?;
        self.published.devices.contains(id)
    }

    /// A successful Ready followed by its exact committed physical release.
    /// This never treats an absent name or a restart projection as a release.
    pub fn device_offer_released(&self, id: &str, op: crate::OpKey) -> Result<bool> {
        self.published.sequence.ensure_current()?;
        self.published.devices.released(id, op)
    }

    /// Inspect the last committed Session operation without queuing a
    /// database job. Scope and authorization still belong to the caller.
    pub fn committed_session_operation(
        &self,
        owner: PrincipalKey,
        id: &[u8],
    ) -> Result<crate::movement_ledger::SessionLookup> {
        if self.sender()?.is_closed() {
            return Err(Error::Closed);
        }
        crate::check::key_bytes(id, "operation_id")?;
        self.published
            .sequence
            .operation(crate::originals::Name::new(owner.tenant, owner.key, id))
    }

    /// A committed expiry only identifies the original audience. It does
    /// not authorize disclosure or allow a physical retry.
    pub fn expired_replacement(
        &self,
        owner: PrincipalKey,
        operation: &[u8],
    ) -> Result<Option<Arc<crate::ExpiredReplacement>>> {
        self.retired.lookup(owner, operation)
    }

    /// Read the committed scope of a retired offer or control. The caller
    /// must verify current grants against the returned scope before disclosure.
    pub fn expired_device(
        &self,
        owner: PrincipalKey,
        operation: &[u8],
    ) -> Result<Option<Arc<crate::device_ledger::Expired>>> {
        self.retired.device(owner, operation)
    }

    pub(crate) fn movement_wake(&self) -> Result<MovementWake> {
        Ok(MovementWake(self.sender()?.downgrade()))
    }

    pub(crate) fn sequence(&self) -> &Arc<crate::movement::Sequence> {
        &self.published.sequence
    }

    /// The owner epoch this process stamps on its rows.
    pub fn owner_epoch(&self) -> u64 {
        self.epoch
    }

    /// What rebuilding the key bounds and counters cost at open (metered
    /// configs only): constant in the number of stored rows.
    pub fn open_cost(&self) -> Cost {
        self.open_cost
    }

    /// What rebuilding the per-tenant counts cost at open: the closed
    /// periods' totals rows plus a scan of the current period.
    pub fn tenant_rebuild_cost(&self) -> Cost {
        self.tenant_rebuild_cost
    }

    /// The codec for server-issued external IDs.
    pub fn ids(&self) -> &IdCodec {
        &self.ids
    }

    /// The installation ID: the prefix of derived idempotency keys.
    pub fn installation_id(&self) -> [u8; 16] {
        self.installation
    }

    /// The provider idempotency key of an attempt.
    pub fn idempotency_key(
        &self,
        effect: crate::EffectKey,
    ) -> [u8; external_effects::IDEMPOTENCY_KEY_BYTES] {
        external_effects::idempotency_key(&self.installation, effect)
    }

    /// Stop standalone setup before Store snapshots the address frontier.
    /// This ordered barrier runs after earlier writes have committed or rolled
    /// back. Later jobs must use the signed Store identity decision. There is
    /// no second tenant or principal allocator while this writer is installed.
    pub fn seal_identity_setup(&self) -> Result<()> {
        if self.journal_database.is_none()
            || self
                .thread
                .as_ref()
                .is_none_or(|t| t.thread().id() == std::thread::current().id())
        {
            return Err(Error::Invalid("expected a shared Store installation"));
        }
        let (reply, done) = std::sync::mpsc::sync_channel(1);
        let job = Job::Other(Box::new(move |state| {
            state.live.store_identities = true;
            let _ = reply.send(());
        }));
        self.sender()?.try_send(job).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Error::Busy,
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })?;
        done.recv().map_err(|_| Error::Closed)
    }

    /// Finish Store imports and retire the shared operation-name table.
    /// Runs once at installation on this writer's own file, before intake.
    /// The caller must release its own Store transaction before entering.
    pub fn mount_store_originals(&self, receipt_limit: u64) -> Result<()> {
        if self.journal_database.is_none()
            || self
                .thread
                .as_ref()
                .is_none_or(|t| t.thread().id() == std::thread::current().id())
        {
            return Err(Error::Invalid("expected a shared Store installation"));
        }
        let (reply, done) = std::sync::mpsc::sync_channel(1);
        let job = Job::Other(Box::new(move |state| {
            let result = state.installation_lease().and_then(|_lease| {
                state.published.sequence.mount_originals(
                    &mut state.connection,
                    &mut state.keys,
                    &mut state.live.originals,
                    receipt_limit,
                )
            });
            let _ = reply.send(result);
        }));
        self.sender()?.try_send(job).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Error::Busy,
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })?;
        done.recv().map_err(|_| Error::Closed)?
    }

    fn sender(&self) -> Result<&mpsc::Sender<Job>> {
        self.sender.as_ref().ok_or(Error::Closed)
    }

    /// Run `body` as one job: committed when `body` returns Ok and no writer
    /// refused a change, possibly in one transaction with other queued jobs.
    /// Waits for queue space, then for the commit.
    pub async fn write<R, F>(&self, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.queue_write(body).await?.wait().await
    }

    /// Publish one precomputed local result while an installed resource is
    /// pinned. The worker obtains the SQLite writer before entering the
    /// synchronous callback. Declining the callback runs no application job.
    /// No resource guard is carried through queue or database contention.
    pub async fn write_published<R, F, P>(&self, pin: P, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
        P: FnOnce(&mut dyn FnMut()) + Send + 'static,
    {
        let (run, done) = write_run(body);
        let (released, receipt) = oneshot::channel();
        self.sender()?
            .send(Job::Other(Box::new(move |state| {
                let result = state.publish_one(run, pin);
                let _ = released.send(result);
            })))
            .await
            .map_err(|_| Error::Closed)?;
        // Joining the pin before disclosing success also preserves the
        // distinction between a denied pin and an unknown writer outcome.
        receipt.await.map_err(|_| Error::Storage)??;
        Pending(done).wait().await
    }

    /// Queue one job in order, waiting only for queue space. Startup can
    /// submit a bounded page without losing work when the writer is busy.
    pub async fn queue_write<R, F>(&self, body: F) -> Result<Pending<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.write_job(body, false).await
    }

    pub(crate) async fn write_solo<R, F>(&self, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.write_job(body, true).await?.wait().await
    }

    async fn write_job<R, F>(&self, body: F, solo: bool) -> Result<Pending<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let (run, done) = write_run(body);
        self.sender()?
            .send(Job::Write { run, solo })
            .await
            .map_err(|_| Error::Closed)?;
        Ok(Pending(done))
    }

    /// Queue a write without waiting for queue space; refuses with
    /// [`Error::Busy`] when the queue is full. For callers that must never
    /// wait on storage.
    pub fn try_write<R, F>(&self, body: F) -> Result<Pending<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let (run, done) = write_run(body);
        self.sender()?
            .try_send(Job::Write { run, solo: false })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::Busy,
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
            })?;
        Ok(Pending(done))
    }

    pub(crate) async fn other<R: Send + 'static>(
        &self,
        body: impl FnOnce(&mut State) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let (reply, done) = oneshot::channel();
        let job = Job::Other(Box::new(move |state: &mut State| {
            let _ = reply.send(body(state));
        }));
        self.sender()?.send(job).await.map_err(|_| Error::Closed)?;
        done.await.map_err(|_| Error::Closed)?
    }

    /// Run reads on the worker, after every earlier queued write committed.
    pub async fn read<R, F>(&self, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t Reads<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.other(move |state| {
            let before = meter::snapshot();
            // A Store commit can allocate an identity between worker jobs.
            // Include those names in the next ordered read as well as writes.
            state
                .published
                .sequence
                .adopt(&mut state.keys, &mut state.live.originals)?;
            let value = body(&Reads {
                keys: Some(&state.keys),
                sql: &state.connection,
                addresses: Some(&state.live.originals.addresses),
                moves: (!state.fenced && state.connection.is_autocommit())
                    .then_some(&state.live.moves),
                originals: (!state.fenced && state.connection.is_autocommit())
                    .then_some(&state.live.originals),
                installation: &state.installation,
                periods: &state.periods,
            })?;
            Ok(Done {
                value,
                cost: meter::since(before),
                group: 0,
            })
        })
        .await
    }

    /// Load one conversation for its owner: the bounded snapshot, one query
    /// per table. Nothing is kept in memory.
    pub async fn load_conversation(&self, conversation: ConversationKey) -> Result<Done<Snapshot>> {
        self.other(move |state| {
            let before = meter::snapshot();
            let value = membership::load(state, conversation)?;
            Ok(Done {
                value,
                cost: meter::since(before),
                group: 0,
            })
        })
        .await
    }

    /// The operation's record once it is no longer Accepted or Committing:
    /// woken by the commit that finishes or closes it. `NotFound` if there
    /// is no such row.
    pub async fn wait_outcome(&self, op: OpKey) -> Result<OperationRecord> {
        let woken = self
            .other(move |state| {
                let (waiter, woken) = oneshot::channel();
                if state.fenced {
                    return Err(Error::Storage);
                }
                if state.live.moves.retention.expired.contains(&op) {
                    return Err(Error::NotFound);
                }
                let current = match state.live.moves.record(op) {
                    Some(row) => Some(row.clone()),
                    None => operations::read_by_key(&state.connection, op.0)?,
                };
                match current {
                    None => return Err(Error::NotFound),
                    Some(record) if !record.state.is_open() => {
                        let _ = waiter.send(record);
                    }
                    Some(_) => state.outcome_waiters.entry(op.0).or_default().push(waiter),
                }
                Ok(woken)
            })
            .await?;
        woken.await.map_err(|_| Error::Closed)
    }

    /// The recipient's journal entries after `after_seq` in the named
    /// conversations; waits for the commit that delivers one if there are
    /// none yet.
    pub async fn wait_journal(
        &self,
        recipient: PrincipalKey,
        conversations: Vec<ConversationKey>,
        after_seq: i64,
    ) -> Result<Vec<JournalRecord>> {
        let woken = self
            .other(move |state| {
                let (waiter, woken) = oneshot::channel();
                let entries = journal::after(
                    &state.live.moves.invitations,
                    &state.connection,
                    &state.periods,
                    recipient.key,
                    &conversations,
                    after_seq,
                    journal::READ_LIMIT,
                )?;
                if entries.is_empty() {
                    state
                        .journal_waiters
                        .entry(recipient.key)
                        .or_default()
                        .push((after_seq, conversations, waiter));
                } else {
                    let _ = waiter.send(entries);
                }
                Ok(woken)
            })
            .await?;
        woken.await.map_err(|_| Error::Closed)
    }

    /// Stop accepting jobs, finish the queued ones and join the worker.
    pub fn close(mut self) {
        self.sender = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Durable {
    fn drop(&mut self) {
        self.sender = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

type WriteReply<R> = oneshot::Receiver<Result<Done<R>>>;

fn write_run<R, F>(body: F) -> (WriteRun, WriteReply<R>)
where
    F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
    R: Send + 'static,
{
    let (reply, done) = oneshot::channel();
    let run = write_to(body, move |result| {
        let _ = reply.send(result);
    });
    (run, done)
}

/// Delivery runs precisely once, from the same post-transaction callback
/// for both ordinary jobs and jobs whose original keeps a commit receipt.
fn write_to<R, F>(body: F, deliver: impl FnOnce(Result<Done<R>>) + Send + 'static) -> WriteRun
where
    F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
    R: Send + 'static,
{
    Box::new(move |tx: Result<&mut Tx<'_>>| {
        let tx = match tx {
            Ok(tx) => tx,
            Err(error) => {
                deliver(Err(error));
                return None;
            }
        };
        Some(match body(tx) {
            Ok(value) => Ran {
                error: None,
                reply: Box::new(move |result: Result<(Cost, usize)>| {
                    deliver(result.map(|(cost, group)| Done { value, cost, group }));
                }),
            },
            Err(error) => Ran {
                error: Some(error),
                reply: Box::new(move |result: Result<(Cost, usize)>| {
                    deliver(Err(result.err().unwrap_or(Error::Storage)));
                }),
            },
        })
    })
}

/// A confirmed transaction can release a waiter after a storage failure.
/// This marker never proves that a specific caller's job succeeded.
#[derive(Default)]
pub struct WriteProgress {
    generation: std::sync::atomic::AtomicU64,
    waiters: tokio::sync::Notify,
    turn: std::sync::atomic::AtomicU64,
    released: tokio::sync::Notify,
}

/// A sample taken before a nonblocking BEGIN on another connection to this
/// installation. A worker release is a retry hint, never evidence of commit.
pub struct WriterActivity {
    progress: Arc<WriteProgress>,
    before: u64,
}

impl WriterActivity {
    /// Was the worker in a transaction, or did it enter one during BEGIN?
    pub fn overlapped(&self) -> bool {
        self.before & 1 != 0 || self.progress.turn() != self.before
    }

    /// Whether the observed writer has already given up its turn. A new
    /// turn may already own the writer. Neither result proves a commit.
    pub fn has_released(&self) -> bool {
        self.progress.turn() != (self.before | 1)
    }

    /// Wait for the competing turn only. If release raced the BUSY response,
    /// or even another writer turn has begun, the observed turn is over.
    pub async fn released(&self) {
        let released = self.progress.released.notified();
        tokio::pin!(released);
        released.as_mut().enable();
        if !self.has_released() {
            released.await;
        }
    }
}

struct WriterTurn<'a>(&'a WriteProgress);

impl Drop for WriterTurn<'_> {
    fn drop(&mut self) {
        self.0
            .turn
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        self.0.released.notify_waiters();
    }
}

impl Durable {
    pub fn write_progress(&self) -> Arc<WriteProgress> {
        self.published.writes.clone()
    }
}

impl WriteProgress {
    // Odd only between the worker's BEGIN attempt and transaction exit.
    // The single ordered worker is the sole writer of this counter.
    fn begin_turn(&self) -> WriterTurn<'_> {
        self.turn.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        WriterTurn(self)
    }

    fn turn(&self) -> u64 {
        self.turn.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn watch_turn(self: &Arc<Self>) -> WriterActivity {
        WriterActivity {
            progress: self.clone(),
            before: self.turn(),
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Model a writer commit when exercising a carrier without a database.
    #[cfg(feature = "fault-injection")]
    pub fn signal_commit_for_test(&self) {
        self.committed()
    }

    fn committed(&self) {
        // Only the ordered writer advances this marker.
        let next = self.generation().wrapping_add(1);
        self.generation
            .store(next, std::sync::atomic::Ordering::Release);
        self.waiters.notify_waiters();
    }

    pub async fn after(&self, before: u64) {
        loop {
            // A notification can belong to the generation we just read.
            // Compare the actual counter on both sides of every event.
            let changed = self.waiters.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.generation() != before {
                return;
            }
            changed.await;
        }
    }
}

#[test]
fn journal_release_observation_distinguishes_the_next_turn() {
    let progress = Arc::new(WriteProgress::default());
    let before = progress.watch_turn();
    let turn = progress.begin_turn();
    let inside = progress.watch_turn();
    assert!(!before.has_released() && !inside.has_released());
    drop(turn);
    let _next = progress.begin_turn();
    assert!(before.has_released() && inside.has_released());
}

#[cfg(test)]
mod progress_tests {
    use super::*;

    #[tokio::test]
    async fn release_is_latched_even_on_rollback_and_does_not_imply_a_commit() {
        let progress = Arc::new(WriteProgress::default());
        let before = progress.watch_turn();
        assert!(!before.overlapped());
        let turn = progress.begin_turn();
        let inside = progress.watch_turn();
        assert!(before.overlapped() && inside.overlapped());
        let first = before.released();
        tokio::pin!(first);
        tokio::select! {
            biased;
            _ = &mut first => panic!("writer still inside the transaction"),
            _ = std::future::ready(()) => drop(turn),
        }
        let next = progress.begin_turn();
        tokio::join!(first, inside.released());
        assert_eq!(progress.generation(), 0);
        drop(next);
        assert!(!progress.watch_turn().overlapped());
    }

    #[tokio::test]
    async fn progress_is_latched_before_and_after_subscribing() {
        let progress = WriteProgress::default();
        let before = progress.generation();
        progress.committed();
        progress.after(before).await;
        let next = progress.generation();
        let pending = progress.after(next);
        tokio::pin!(pending);
        tokio::select! {
            biased;
            _ = &mut pending => panic!("no progress yet"),
            _ = std::future::ready(()) => progress.waiters.notify_waiters(),
        }
        tokio::select! {
            biased;
            _ = &mut pending => panic!("notification without a new generation"),
            _ = std::future::ready(()) => {},
        }
        let first = progress.after(next);
        let second = progress.after(next);
        tokio::pin!(first, second);
        tokio::select! {
            biased;
            _ = &mut first => panic!("previous commit leaked"),
            _ = &mut second => panic!("previous commit leaked"),
            _ = std::future::ready(()) => progress.committed(),
        }
        tokio::join!(first, second);
    }
}
