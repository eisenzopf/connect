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
//! [`Error::Storage`]: their closures are consumed, so none is retried.
//!
//! Reads, waits and maintenance jobs (purge, retention) never join a group:
//! a read sees only committed state, and maintenance runs in its own short
//! transaction so it never lengthens a write group's commit.
//!
//! # Counters (R5b)
//!
//! The worker is the one owner of the live-operation, journal-event and
//! journal-delivery counters. They are derived from the dense key bounds,
//! the purge ledger and the period catalog ([`Tally`]), changed only by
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
use crate::check::storage;
use crate::ids::IdCodec;
use crate::journal::{self, JournalRecord, Period, TenantCounts};
use crate::keys::{ConversationKey, Keys, OpKey, PrincipalKey, TenantKey};
use crate::membership::{self, Snapshot};
use crate::operations::{self, OperationRecord};
use crate::{blocks, external_effects, meter, provisioning, schema, Error, Result};
use rusqlite::{Connection, OpenFlags};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// Worker settings.
#[derive(Clone, Debug)]
pub struct Config {
    /// Jobs that may wait in the queue. A full queue makes `write` wait and
    /// `try_write` refuse with [`Error::Busy`].
    pub queue: usize,
    /// How long a write waits for another writer of the same file.
    pub busy_timeout: Duration,
    /// Count statements (trace hook) and VM steps (progress handler, period 1)
    /// for every job and report them in [`Done::cost`].
    pub meter: bool,
    /// This process's owner epoch, stamped on every operation and effect row
    /// it writes. Restart recovery leaves rows of the current epoch alone.
    pub owner_epoch: u64,
    /// Most write jobs in one transaction. 1 turns group commit off.
    pub group_jobs: usize,
    /// Bound bytes after which a group commits and the next one starts.
    pub group_bytes: usize,
    /// Commits between passive WAL checkpoints, which a separate thread runs
    /// off the write path. After it backfills, the writer copies the few
    /// frames committed meanwhile, between transactions, so the WAL restarts
    /// and stays bounded under sustained writes. A reset retains up to
    /// 64 KiB per configured commit of reusable WAL space, subject to
    /// SQLite keeping every active frame. 0 disables both the background
    /// checkpoint and this retention target.
    pub checkpoint_every: u32,
    /// Journal rows (events plus deliveries) after which the current period
    /// closes: the worker closes it right after the commit that crosses the
    /// threshold, as its own transaction. No clock is involved. 0 leaves
    /// closing to [`Durable::close_period`].
    pub period_rows: u64,
    /// This installation's ID: the prefix of every derived provider
    /// idempotency key. All zero is refused.
    pub installation_id: [u8; 16],
    /// This installation's secret for [`IdCodec`]. Never stored in the
    /// database and never logged. All zero is refused.
    pub id_secret: [u8; 32],
    /// Run once on the write connection after it is opened and migrated:
    /// the transition journal writer registers its SQL functions here
    /// ([`Tx::append_transition_journal`]). None registers nothing.
    pub transition_journal: Option<TransitionJournal>,
}

use crate::transition::TransitionJournal;

impl Default for Config {
    fn default() -> Self {
        // Two opens can occur in one millisecond, including bootstrap
        // followed by a new owner. Never reuse an epoch in this process.
        static LAST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let clock = u64::try_from(crate::check::now_ms()).unwrap_or(1) << 16
            | u64::from(std::process::id() as u16);
        let previous = LAST
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                Some(clock.max(last.saturating_add(1)))
            })
            .unwrap_or_default();
        let epoch = clock.max(previous.saturating_add(1));
        Self {
            queue: 1024,
            busy_timeout: Duration::from_secs(5),
            meter: false,
            owner_epoch: epoch,
            group_jobs: 256,
            group_bytes: 1024 * 1024,
            checkpoint_every: 1000,
            period_rows: 0,
            installation_id: [0; 16],
            id_secret: [0; 32],
            transition_journal: None,
        }
    }
}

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

/// The counters, as last published after a commit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Rows in `durable_operations` (R5b receipts).
    pub live_operations: i64,
    /// Rows in `durable_journal_events`.
    pub journal_events: i64,
    /// Rows in `durable_journal_deliveries`: the journal budget unit.
    pub journal_deliveries: i64,
}

#[derive(Default)]
struct Published {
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
}

/// The purge ledger and the period catalog's bounds, mirrored in memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    /// Operation rows ever purged (`durable_operation_purges.purged_total`).
    pub purged_total: i64,
    /// `delivery_total` of the newest event.
    pub last_delivery_total: i64,
    /// The open journal period.
    pub period: i64,
    /// Highest `op_k` of the newest closed period: purge stops there.
    pub closed_op_k: i64,
    /// Every event at or below this sequence is in a dropped period.
    pub dropped_seq: i64,
    /// `delivery_total` at `dropped_seq`.
    pub dropped_total: i64,
}

impl Tally {
    fn counters(&self, keys: &Keys) -> Counters {
        Counters {
            live_operations: keys.op - self.purged_total,
            journal_events: keys.seq - self.dropped_seq,
            journal_deliveries: self.last_delivery_total - self.dropped_total,
        }
    }
}

/// In-memory state that must be undone when a job rolls back.
pub(crate) enum Undo {
    Tenant {
        tenant: i64,
        operations: i64,
        deliveries: i64,
        /// Also counted in the current period (accepts and deliveries, not
        /// purges).
        in_period: bool,
    },
}

/// Live counts: per-tenant operations and deliveries. No cache and no
/// string-to-key map exists.
#[derive(Default)]
pub(crate) struct Live {
    pub tenants: HashMap<i64, TenantCounts>,
    /// The current period's per-tenant accepts and deliveries, written as
    /// the period's totals rows when it closes (no scan) and then cleared.
    pub period: HashMap<i64, TenantCounts>,
}

impl Live {
    fn tenant_add(&mut self, tenant: i64, operations: i64, deliveries: i64, in_period: bool) {
        add_counts(&mut self.tenants, tenant, operations, deliveries);
        if in_period {
            add_counts(&mut self.period, tenant, operations, deliveries);
        }
    }

    fn undo(&mut self, undo: Vec<Undo>) {
        for entry in undo.into_iter().rev() {
            match entry {
                Undo::Tenant {
                    tenant,
                    operations,
                    deliveries,
                    in_period,
                } => self.tenant_add(tenant, -operations, -deliveries, in_period),
            }
        }
    }
}

fn add_counts(map: &mut HashMap<i64, TenantCounts>, tenant: i64, operations: i64, deliveries: i64) {
    let entry = map.entry(tenant).or_default();
    entry.operations += operations;
    entry.deliveries += deliveries;
    if *entry == TenantCounts::default() {
        map.remove(&tenant);
    }
}

/// One job's view of the write transaction. Only the writer modules issue
/// its SQL.
pub struct Tx<'c> {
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
    pub(crate) appended: Vec<i64>,
    pub(crate) bytes: usize,
    poisoned: Option<Error>,
}

impl Tx<'_> {
    /// Reads inside this transaction, for example the unfinished rows that
    /// restart recovery judges and then closes in the same transaction.
    pub fn reads(&self) -> Reads<'_> {
        Reads {
            sql: self.sql,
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

    /// Test fault: abort the whole transaction from inside a job, as an I/O
    /// error would. Every job of the group fails and every counter the group
    /// moved is restored.
    #[cfg(feature = "fault-injection")]
    pub fn fault_abort_transaction(&mut self) {
        let _ = self.sql.execute_batch("ROLLBACK");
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
    pub(crate) sql: &'c Connection,
    pub(crate) installation: &'c [u8; 16],
    pub(crate) periods: &'c [Period],
}

/// Sizes of the live maps, for tests and metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LiveSizes {
    /// Tenants with live operations or deliveries.
    pub tenants: usize,
}

/// What a write job reports to the worker after its closure ran.
/// Answers one write job's caller with its cost and group size, or an error.
type Reply = Box<dyn FnOnce(Result<(Cost, usize)>) + Send>;

struct Ran {
    error: Option<Error>,
    reply: Reply,
}

/// Runs the job's closure; given no transaction (it could not start), it
/// answers the caller with [`Error::Storage`] without running the closure.
type WriteRun = Box<dyn for<'t, 'c> FnOnce(Option<&'t mut Tx<'c>>) -> Option<Ran> + Send>;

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
    epoch: u64,
    installation: [u8; 16],
    ids: IdCodec,
    open_cost: Cost,
    tenant_rebuild_cost: Cost,
    published: Arc<Published>,
    sender: Option<mpsc::Sender<Job>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// A job queued by [`Durable::try_write`].
pub struct Pending<R>(oneshot::Receiver<Result<Done<R>>>);

impl<R> Pending<R> {
    pub async fn wait(self) -> Result<Done<R>> {
        self.0.await.map_err(|_| Error::Closed)?
    }
}

fn open_connection(path: &Path, config: &Config, ephemeral: bool) -> Result<Connection> {
    let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
    if ephemeral {
        flags |= OpenFlags::SQLITE_OPEN_URI | OpenFlags::SQLITE_OPEN_PRIVATE_CACHE;
    }
    let mut connection = Connection::open_with_flags(path, flags).map_err(storage)?;
    connection
        .busy_timeout(config.busy_timeout)
        .map_err(storage)?;
    // WAL with synchronous=FULL: these are results the system answers from.
    // The write connection never checkpoints on commit; a separate thread
    // does, off the write path.
    connection
        .execute_batch(if ephemeral {
            "PRAGMA temp_store=MEMORY; PRAGMA journal_mode=MEMORY; PRAGMA max_page_count=131072; PRAGMA foreign_keys=ON;"
        } else {
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0; PRAGMA foreign_keys=ON;"
        })
        .map_err(storage)?;
    if !ephemeral && config.checkpoint_every != 0 {
        // A completed checkpoint frees frames for reuse but leaves the
        // file at the largest burst it ever saw. Ask SQLite to trim idle
        // space on a safe reset. Retain one maximal outcome per commit
        // interval slot. Larger active groups and readers still win.
        let bytes = i64::from(config.checkpoint_every) * crate::check::MAX_OUTCOME as i64;
        let retained = connection
            .pragma_update_and_check(None, "journal_size_limit", bytes, |row| {
                row.get::<_, i64>(0)
            })
            .map_err(storage)?;
        if retained != bytes {
            return Err(Error::Storage);
        }
    }
    connection.set_prepared_statement_cache_capacity(256);
    schema::migrate(&mut connection, config)?;
    if let Some(setup) = &config.transition_journal {
        if !(setup.register)(&connection) {
            return Err(Error::Storage);
        }
    }
    if config.meter {
        meter::install(&mut connection);
    }
    Ok(connection)
}

fn checkpointer(
    path: &Path,
    config: &Config,
    published: Arc<Published>,
) -> Result<std::sync::mpsc::SyncSender<()>> {
    let connection =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(storage)?;
    connection
        .busy_timeout(config.busy_timeout)
        .map_err(storage)?;
    let (signal, signals) = std::sync::mpsc::sync_channel::<()>(1);
    std::thread::Builder::new()
        .name("connect-durable-checkpoint".into())
        .spawn(move || {
            while signals.recv().is_ok() {
                let busy = connection.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                });
                if let Ok((0, log, done)) = busy {
                    if log == done {
                        published.backfilled.store(true, Ordering::Release);
                    }
                }
            }
        })
        .map_err(|_| Error::Storage)?;
    Ok(signal)
}

/// Seed the key bounds and the ledgers: each writer reads its own tables'
/// `max(key)` and ledger row. O(1) in the number of rows.
fn seed(connection: &Connection) -> Result<(Keys, Tally, Vec<Period>)> {
    let mut keys = Keys::default();
    let mut tally = Tally::default();
    let mut periods = Vec::new();
    blocks::seed(connection, &mut keys)?;
    provisioning::seed(connection, &mut keys)?;
    membership::seed(connection, &mut keys)?;
    operations::seed(connection, &mut keys, &mut tally)?;
    journal::seed(connection, &mut keys, &mut tally, &mut periods)?;
    external_effects::seed(connection, &mut keys)?;
    Ok((keys, tally, periods))
}

impl Durable {
    /// Open (or create) the database file, migrate the durable tables,
    /// rebuild the counters in O(1) and start the worker thread. Restart
    /// recovery is the caller's: read [`Reads::unfinished_operations`] and
    /// [`Reads::unfinished_effects`], decide with the runtime's recovery
    /// function, then apply the close-outs.
    pub fn open(path: &Path, config: Config) -> Result<Self> {
        Self::open_inner(path, config, None)
    }

    /// Join a private Store memory database only. The typed owner lease
    /// is held until the worker exits, including on startup failure. No
    /// arbitrary SQLite URI, filesystem path or checkpoint is permitted.
    pub fn open_ephemeral(
        uri: &str,
        mut config: Config,
        lease: impl Send + 'static,
    ) -> Result<Self> {
        let valid = uri
            .strip_prefix("file:/connect-")
            .and_then(|s| s.strip_suffix("?vfs=memdb"))
            .is_some_and(|s| s.len() == 32 && s.bytes().all(|c| c.is_ascii_hexdigit()));
        if !valid {
            return Err(Error::Invalid("invalid ephemeral database name"));
        }
        config.checkpoint_every = 0;
        Self::open_inner(Path::new(uri), config, Some(Box::new(lease)))
    }

    fn open_inner(path: &Path, config: Config, lease: Option<Box<dyn Send>>) -> Result<Self> {
        if config.queue == 0 || config.group_jobs == 0 || config.group_bytes == 0 {
            return Err(Error::Invalid("queue and group capacities"));
        }
        let epoch = i64::try_from(config.owner_epoch)
            .ok()
            .filter(|e| *e > 0)
            .ok_or(Error::Invalid("owner epoch"))?;
        if config.installation_id.iter().all(|b| *b == 0) {
            return Err(Error::Invalid("installation ID"));
        }
        let ids = IdCodec::new(&config.id_secret)?;
        let installation = config.installation_id;
        let (sender, mut receiver) = mpsc::channel::<Job>(config.queue);
        let (ready, opened) = std::sync::mpsc::sync_channel(1);
        let path = path.to_owned();
        let published = Arc::new(Published::default());
        let shared = published.clone();
        let owner_epoch = config.owner_epoch;
        let thread = std::thread::Builder::new()
            .name("connect-durable".into())
            .spawn(move || {
                let lease = lease;
                let opened =
                    open_connection(&path, &config, lease.is_some()).and_then(|connection| {
                        let before = meter::snapshot();
                        let (keys, tally, periods) = seed(&connection)?;
                        let cost = meter::since(before);
                        let before = meter::snapshot();
                        let (tenants, period) =
                            journal::rebuild_tenants(&connection, &tally, &keys, &periods)?;
                        let rebuild = meter::since(before);
                        let checkpoint = if config.checkpoint_every > 0 {
                            Some(checkpointer(&path, &config, shared.clone())?)
                        } else {
                            None
                        };
                        Ok((
                            connection,
                            (keys, tally, periods, (tenants, period)),
                            (cost, rebuild),
                            checkpoint,
                        ))
                    });
                let (connection, (keys, tally, periods, (tenants, period)), cost, checkpoint) =
                    match opened {
                        Ok(opened) => opened,
                        Err(error) => {
                            let _ = ready.send(Err(error));
                            return;
                        }
                    };
                let mut state = State {
                    transition: config.transition_journal,
                    connection,
                    installation,
                    periods,
                    epoch,
                    keys,
                    tally,
                    live: Live { tenants, period },
                    published: shared,
                    outcome_waiters: HashMap::new(),
                    journal_waiters: HashMap::new(),
                    group_jobs: config.group_jobs,
                    group_bytes: config.group_bytes,
                    checkpoint_every: config.checkpoint_every,
                    period_rows: config.period_rows,
                    close_at_rows: i64::try_from(config.period_rows).unwrap_or(i64::MAX),
                    commits: 0,
                    checkpointer: checkpoint,
                };
                state.publish();
                let _ = ready.send(Ok(cost));
                state.serve(&mut receiver);
            })
            .map_err(|_| Error::Storage)?;
        let (open_cost, tenant_rebuild_cost) = opened.recv().map_err(|_| Error::Storage)??;
        Ok(Self {
            epoch: owner_epoch,
            installation,
            ids,
            open_cost,
            tenant_rebuild_cost,
            published,
            sender: Some(sender),
            thread: Some(thread),
        })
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

    /// One tenant's live counts, as of the last commit.
    pub async fn tenant_counts(&self, tenant: TenantKey) -> Result<TenantCounts> {
        self.other(move |state| {
            Ok(state
                .live
                .tenants
                .get(&tenant.0)
                .copied()
                .unwrap_or_default())
        })
        .await
    }

    /// Every tenant's live counts, as of the last commit.
    pub async fn all_tenant_counts(&self) -> Result<HashMap<TenantKey, TenantCounts>> {
        self.other(|state| {
            Ok(state
                .live
                .tenants
                .iter()
                .map(|(k, v)| (TenantKey(*k), *v))
                .collect())
        })
        .await
    }

    /// The counters as of the last commit: one atomic load each.
    /// Passive checkpoints the writer has asked its checkpoint thread for:
    /// one every [`Config::checkpoint_every`] commits.
    pub fn checkpoint_requests(&self) -> i64 {
        self.published.checkpoint_requests.load(Ordering::Acquire)
    }

    /// Journal period closes at [`Config::period_rows`] that failed (each is
    /// also logged). The period stays open and the close is retried one
    /// threshold later.
    pub fn period_close_failures(&self) -> i64 {
        self.published.period_close_failures.load(Ordering::Acquire)
    }

    /// Catch-up checkpoints after which the next transaction restarts the
    /// WAL (see [`Config::checkpoint_every`]).
    pub fn wal_restarts(&self) -> i64 {
        self.published.wal_restarts.load(Ordering::Acquire)
    }

    pub fn counters(&self) -> Counters {
        Counters {
            live_operations: self.published.live_operations.load(Ordering::Acquire),
            journal_events: self.published.journal_events.load(Ordering::Acquire),
            journal_deliveries: self.published.journal_deliveries.load(Ordering::Acquire),
        }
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
        self.write_job(body, false).await
    }

    pub(crate) async fn write_solo<R, F>(&self, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        self.write_job(body, true).await
    }

    async fn write_job<R, F>(&self, body: F, solo: bool) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let (run, done) = write_run(body);
        self.sender()?
            .send(Job::Write { run, solo })
            .await
            .map_err(|_| Error::Closed)?;
        done.await.map_err(|_| Error::Closed)?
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
            let value = body(&Reads {
                sql: &state.connection,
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

    /// Entries in the live maps.
    pub async fn live_sizes(&self) -> Result<LiveSizes> {
        self.other(|state| {
            Ok(LiveSizes {
                tenants: state.live.tenants.len(),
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
                match operations::read_by_key(&state.connection, op.0)? {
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
    let run: WriteRun = Box::new(move |tx: Option<&mut Tx<'_>>| {
        let Some(tx) = tx else {
            let _ = reply.send(Err(Error::Storage));
            return None;
        };
        Some(match body(tx) {
            Ok(value) => Ran {
                error: None,
                reply: Box::new(move |result: Result<(Cost, usize)>| {
                    let _ = reply.send(result.map(|(cost, group)| Done { value, cost, group }));
                }),
            },
            Err(error) => Ran {
                error: Some(error),
                reply: Box::new(move |result: Result<(Cost, usize)>| {
                    let _ = reply.send(Err(result.err().unwrap_or(Error::Storage)));
                }),
            },
        })
    });
    (run, done)
}

/// A job that ran and is waiting for its transaction to commit.
struct Ready {
    reply: Reply,
    cost: Cost,
    finished: Vec<OperationRecord>,
    appended: Vec<i64>,
}

impl State {
    fn serve(&mut self, receiver: &mut mpsc::Receiver<Job>) {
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
                    self.run_group(group);
                }
            }
        }
    }

    fn execute(&self, sql: &str) -> Result<()> {
        self.connection
            .prepare_cached(sql)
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

    fn run_group(&mut self, jobs: Vec<WriteRun>) {
        let lone = jobs.len() == 1;
        let mut jobs = jobs.into_iter().peekable();
        while jobs.peek().is_some() {
            let begin_at = meter::snapshot();
            if self.execute("BEGIN IMMEDIATE").is_err() {
                for run in jobs {
                    self.fail_unrun(run);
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
                if !lone && self.execute("SAVEPOINT job").is_err() {
                    self.fail_unrun(run);
                    aborted = true;
                    break;
                }
                let job_bounds = (self.keys, self.tally);
                let mut tx = Tx {
                    transition: self.transition.as_ref(),
                    sql: &self.connection,
                    installation: &self.installation,
                    periods: &self.periods,
                    epoch: self.epoch,
                    keys: &mut self.keys,
                    tally: &mut self.tally,
                    live: &mut self.live,
                    undo: Vec::new(),
                    finished: Vec::new(),
                    appended: Vec::new(),
                    bytes: 0,
                    poisoned: None,
                };
                let Some(ran) = run(Some(&mut tx)) else {
                    continue;
                };
                let Tx {
                    undo,
                    finished,
                    appended,
                    bytes: job_bytes,
                    poisoned,
                    ..
                } = tx;
                let error = poisoned.or(ran.error);
                // SQLite may have rolled the whole transaction back itself
                // (I/O error, disk full): nothing of this group survives.
                if self.connection.is_autocommit() {
                    (self.keys, self.tally) = job_bounds;
                    self.live.undo(undo);
                    (ran.reply)(Err(error.unwrap_or(Error::Storage)));
                    aborted = true;
                    break;
                }
                match error {
                    None => {
                        if !lone && self.execute("RELEASE job").is_err() {
                            (self.keys, self.tally) = job_bounds;
                            self.live.undo(undo);
                            (ran.reply)(Err(Error::Storage));
                            aborted = true;
                            break;
                        }
                        bytes += job_bytes;
                        undo_all.extend(undo);
                        ready.push(Ready {
                            reply: ran.reply,
                            cost: meter::since(started),
                            finished,
                            appended,
                        });
                    }
                    Some(error) => {
                        let rolled = if lone {
                            self.execute("ROLLBACK")
                        } else {
                            self.execute("ROLLBACK TO job")
                                .and_then(|()| self.execute("RELEASE job"))
                        };
                        (self.keys, self.tally) = job_bounds;
                        self.live.undo(undo);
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
                if !self.connection.is_autocommit() {
                    let _ = self.execute("ROLLBACK");
                }
                return;
            }
            let commit_at = meter::snapshot();
            let committed = !aborted && self.execute("COMMIT").is_ok();
            if !committed {
                if !self.connection.is_autocommit() {
                    let _ = self.execute("ROLLBACK");
                }
                (self.keys, self.tally) = bounds;
                self.live.undo(undo_all);
                for job in ready {
                    (job.reply)(Err(Error::Storage));
                }
                if aborted {
                    for run in jobs.by_ref() {
                        self.fail_unrun(run);
                    }
                }
                continue;
            }
            let commit_cost = meter::since(commit_at);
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
    /// [`Config::checkpoint_every`] commits at most.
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
    fn fail_unrun(&mut self, run: WriteRun) {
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
