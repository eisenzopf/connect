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
//! journal-delivery counters. They are derived from the dense key bounds and
//! the two maintenance ledgers ([`Tally`]), changed only by committed jobs,
//! and published to atomics after COMMIT. At open they are rebuilt from
//! `max(key)` and the ledger rows: O(1), no COUNT(*) and no row written per
//! admission. A job that rolls back restores the bounds it moved, so keys
//! stay dense. The queued term of R5b's `committed + queued` is held by the
//! runtime's capacity module, which admits before it queues (boundary
//! ruling, 2026-12-13); the writer publishes the committed term.
use crate::check::storage;
use crate::dictionaries::Interner;
use crate::journal::{self, JournalRecord};
use crate::keys::{ConversationKey, Keys, OpKey, PrincipalKey, TenantKey};
use crate::membership::{self, LiveConversations, Snapshot};
use crate::operations::{self, OperationRecord};
use crate::{call_records, dictionaries, external_effects, meter, schema, Error, Result};
use rusqlite::{Connection, OpenFlags};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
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
    /// off the write path. 0 runs none (the file's other connections, or
    /// close, still checkpoint).
    pub checkpoint_every: u32,
}

impl Default for Config {
    fn default() -> Self {
        let epoch = u64::try_from(crate::check::now_ms()).unwrap_or(1) << 16
            | u64::from(std::process::id() as u16);
        Self {
            queue: 1024,
            busy_timeout: Duration::from_secs(5),
            meter: false,
            owner_epoch: epoch,
            group_jobs: 256,
            group_bytes: 1024 * 1024,
            checkpoint_every: 1000,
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
}

/// The maintenance ledgers' state, mirrored in memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    /// Operation rows ever purged (`durable_operation_purges.removed_total`).
    pub removed_total: i64,
    /// `delivery_total` of the newest event.
    pub last_delivery_total: i64,
    /// Every event at or below this sequence is gone.
    pub through_seq: i64,
    /// `delivery_total` of the event at `through_seq`.
    pub through_total: i64,
    /// A retention in progress: its target sequence.
    pub pending_through: Option<i64>,
    /// Deliveries at or below `pending_through` already removed.
    pub pending_removed: i64,
    /// Next principal key above which the delivery sweep continues; None once
    /// the sweep is complete.
    pub sweep_cursor: Option<i64>,
}

impl Tally {
    fn counters(&self, keys: &Keys) -> Counters {
        Counters {
            live_operations: keys.op - self.removed_total,
            journal_events: keys.seq - self.through_seq,
            journal_deliveries: self.last_delivery_total
                - self.through_total
                - self.pending_removed,
        }
    }
}

/// In-memory state that must be undone when a job rolls back.
pub(crate) enum Undo {
    Tenant(i64),
    Principal(i64),
    Revision { conversation: i64, old: u64 },
}

/// Maps that hold only live entries: pinned names and loaded conversations.
#[derive(Default)]
pub(crate) struct Live {
    pub names: Interner,
    pub conversations: LiveConversations,
}

impl Live {
    fn undo(&mut self, undo: Vec<Undo>) {
        for entry in undo.into_iter().rev() {
            match entry {
                Undo::Tenant(key) => self.names.unpin_tenant(key),
                Undo::Principal(key) => self.names.unpin_principal(key),
                Undo::Revision { conversation, old } => {
                    self.conversations.restore(conversation, old)
                }
            }
        }
    }
}

/// One job's view of the write transaction. Only the writer modules issue
/// its SQL.
pub struct Tx<'c> {
    pub(crate) sql: &'c Connection,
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
        Reads { sql: self.sql }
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
}

/// A pin to drop with [`Durable::release`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pin {
    Tenant(TenantKey),
    Principal(PrincipalKey),
    Conversation(ConversationKey),
}

/// Sizes of the live maps, for tests and metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LiveSizes {
    pub tenants: usize,
    pub principals: usize,
    pub conversations: usize,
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

type JournalWaiter = (i64, oneshot::Sender<Vec<JournalRecord>>);

pub(crate) struct State {
    pub(crate) connection: Connection,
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
    commits: u32,
    checkpointer: Option<std::sync::mpsc::SyncSender<()>>,
}

/// The durable store: a handle to the worker. Share it behind an `Arc`.
pub struct Durable {
    epoch: u64,
    open_cost: Cost,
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

fn open_connection(path: &Path, config: &Config) -> Result<Connection> {
    let mut connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
    )
    .map_err(storage)?;
    connection
        .busy_timeout(config.busy_timeout)
        .map_err(storage)?;
    // WAL with synchronous=FULL: these are results the system answers from.
    // The write connection never checkpoints on commit; a separate thread
    // does, off the write path.
    connection
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0;",
        )
        .map_err(storage)?;
    connection.set_prepared_statement_cache_capacity(256);
    schema::migrate(&mut connection)?;
    if config.meter {
        meter::install(&mut connection);
    }
    Ok(connection)
}

fn checkpointer(path: &Path, config: &Config) -> Result<std::sync::mpsc::SyncSender<()>> {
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
                let _ = connection.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()));
            }
        })
        .map_err(|_| Error::Storage)?;
    Ok(signal)
}

/// Seed the key bounds and the ledgers: each writer reads its own tables'
/// `max(key)` and ledger row. O(1) in the number of rows.
fn seed(connection: &Connection) -> Result<(Keys, Tally)> {
    let mut keys = Keys::default();
    let mut tally = Tally::default();
    dictionaries::seed(connection, &mut keys)?;
    membership::seed(connection, &mut keys)?;
    operations::seed(connection, &mut keys, &mut tally)?;
    journal::seed(connection, &mut keys, &mut tally)?;
    external_effects::seed(connection, &mut keys)?;
    call_records::seed(connection, &mut keys)?;
    Ok((keys, tally))
}

impl Durable {
    /// Open (or create) the database file, migrate the durable tables,
    /// rebuild the counters in O(1) and start the worker thread. Restart
    /// recovery is the caller's: read [`Reads::unfinished_operations`] and
    /// [`Reads::unfinished_effects`], decide with the runtime's recovery
    /// function, then apply the close-outs.
    pub fn open(path: &Path, config: Config) -> Result<Self> {
        if config.queue == 0 || config.group_jobs == 0 || config.group_bytes == 0 {
            return Err(Error::Invalid("queue and group capacities"));
        }
        let epoch = i64::try_from(config.owner_epoch)
            .ok()
            .filter(|e| *e > 0)
            .ok_or(Error::Invalid("owner epoch"))?;
        let (sender, mut receiver) = mpsc::channel::<Job>(config.queue);
        let (ready, opened) = std::sync::mpsc::sync_channel(1);
        let path = path.to_owned();
        let published = Arc::new(Published::default());
        let shared = published.clone();
        let owner_epoch = config.owner_epoch;
        let thread = std::thread::Builder::new()
            .name("connect-durable".into())
            .spawn(move || {
                let opened = open_connection(&path, &config).and_then(|connection| {
                    let before = meter::snapshot();
                    let (keys, tally) = seed(&connection)?;
                    let cost = meter::since(before);
                    let checkpoint = if config.checkpoint_every > 0 {
                        Some(checkpointer(&path, &config)?)
                    } else {
                        None
                    };
                    Ok((connection, keys, tally, cost, checkpoint))
                });
                let (connection, keys, tally, cost, checkpoint) = match opened {
                    Ok(opened) => opened,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                let mut state = State {
                    connection,
                    epoch,
                    keys,
                    tally,
                    live: Live::default(),
                    published: shared,
                    outcome_waiters: HashMap::new(),
                    journal_waiters: HashMap::new(),
                    group_jobs: config.group_jobs,
                    group_bytes: config.group_bytes,
                    checkpoint_every: config.checkpoint_every,
                    commits: 0,
                    checkpointer: checkpoint,
                };
                state.publish();
                let _ = ready.send(Ok(cost));
                state.serve(&mut receiver);
            })
            .map_err(|_| Error::Storage)?;
        let open_cost = opened.recv().map_err(|_| Error::Storage)??;
        Ok(Self {
            epoch: owner_epoch,
            open_cost,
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

    /// The counters as of the last commit: one atomic load each.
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

    async fn other<R: Send + 'static>(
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
            })?;
            Ok(Done {
                value,
                cost: meter::since(before),
                group: 0,
            })
        })
        .await
    }

    /// Drop pins taken by [`Tx::tenant`], [`Tx::principal`] or
    /// [`Durable::load_conversation`]. An entry leaves its map when its last
    /// pin is dropped.
    pub async fn release(&self, pins: Vec<Pin>) -> Result<()> {
        self.other(move |state| {
            for pin in pins {
                match pin {
                    Pin::Tenant(key) => state.live.names.unpin_tenant(key.0),
                    Pin::Principal(key) => state.live.names.unpin_principal(key.key),
                    Pin::Conversation(key) => state.live.conversations.unpin(key.0),
                }
            }
            Ok(())
        })
        .await
    }

    /// Entries in the live maps.
    pub async fn live_sizes(&self) -> Result<LiveSizes> {
        self.other(|state| {
            Ok(LiveSizes {
                tenants: state.live.names.tenants(),
                principals: state.live.names.principals(),
                conversations: state.live.conversations.len(),
            })
        })
        .await
    }

    /// Load one conversation for its owner: pins its revision in memory and
    /// returns the bounded snapshot (one query per table). Release it with
    /// [`Pin::Conversation`] when the owner unloads.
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

    /// The recipient's journal entries after `after_seq`; waits for the
    /// commit that delivers one if there are none yet.
    pub async fn wait_journal(
        &self,
        recipient: PrincipalKey,
        after_seq: i64,
    ) -> Result<Vec<JournalRecord>> {
        let woken = self
            .other(move |state| {
                let (waiter, woken) = oneshot::channel();
                let entries = journal::after(
                    &state.connection,
                    recipient.key,
                    after_seq,
                    journal::READ_LIMIT,
                )?;
                if entries.is_empty() {
                    state
                        .journal_waiters
                        .entry(recipient.key)
                        .or_default()
                        .push((after_seq, waiter));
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

    fn publish(&self) {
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
                    sql: &self.connection,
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
            if lone && ready.is_empty() && !aborted {
                // The lone job failed and its transaction is rolled back.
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
            for (after, waiter) in self.journal_waiters.remove(&recipient).unwrap_or_default() {
                if let Ok(entries) =
                    journal::after(&self.connection, recipient, after, journal::READ_LIMIT)
                {
                    let _ = waiter.send(entries);
                }
            }
        }
    }
}
