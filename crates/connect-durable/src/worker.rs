//! The ordered durable worker: one writer thread owns the connection, jobs
//! arrive on a bounded queue in order, and each caller awaits its own
//! completion. Waiters for an outcome or for new journal entries are woken by
//! the commit that makes them true; nothing sleeps or polls.
use crate::check::storage;
use crate::journal::{self, JournalRecord};
use crate::operations::{self, OperationKey, OperationRecord};
use crate::{meter, schema, Error, Result};
use rusqlite::{Connection, OpenFlags, TransactionBehavior};
use std::collections::HashMap;
use std::path::Path;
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
    pub owner_epoch: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            queue: 1024,
            busy_timeout: Duration::from_secs(5),
            meter: false,
            owner_epoch: format!("process-{}-{}", std::process::id(), crate::check::now_ms()),
        }
    }
}

/// SQL work one job did, counted by SQLite's hooks on the worker connection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cost {
    /// Every statement SQLite ran, BEGIN/COMMIT/ROLLBACK included.
    pub statements: u64,
    /// BEGIN, COMMIT and ROLLBACK among them.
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
    pub cost: Cost,
}

/// One short write transaction. Only the writer modules issue its SQL.
pub struct Tx<'c> {
    pub(crate) sql: rusqlite::Transaction<'c>,
    pub(crate) epoch: &'c str,
    pub(crate) finished: Vec<OperationRecord>,
    pub(crate) appended: Vec<String>,
    poisoned: Option<Error>,
}

impl Tx<'_> {
    /// A writer found a violation after its statement ran: the transaction
    /// rolls back even if the caller ignores the error.
    /// Reads inside this transaction, for example the unfinished rows that
    /// restart recovery judges and then closes in the same transaction.
    pub fn reads(&self) -> Reads<'_> {
        Reads { sql: &self.sql }
    }

    pub(crate) fn poison<T>(&mut self, error: Error) -> Result<T> {
        self.poisoned = Some(error.clone());
        Err(error)
    }
}

/// Reads on the worker connection, ordered after every earlier write.
pub struct Reads<'c> {
    pub(crate) sql: &'c Connection,
}

type Job = Box<dyn FnOnce(&mut State) + Send>;
type JournalWaiter = (i64, oneshot::Sender<Vec<JournalRecord>>);

struct State {
    connection: Connection,
    epoch: String,
    outcome_waiters: HashMap<OperationKey, Vec<oneshot::Sender<OperationRecord>>>,
    journal_waiters: HashMap<String, Vec<JournalWaiter>>,
}

/// The durable store: a handle to the worker. Share it behind an `Arc`.
pub struct Durable {
    epoch: String,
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
    // The same settings connect-store uses for its file.
    connection
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")
        .map_err(storage)?;
    schema::migrate(&mut connection)?;
    if config.meter {
        meter::install(&mut connection);
    }
    Ok(connection)
}

impl Durable {
    /// Open (or create) the database file, migrate the durable tables and
    /// start the worker thread. Restart recovery is the caller's: read
    /// [`Reads::unfinished_operations`] and [`Reads::unfinished_effects`],
    /// decide with the runtime's recovery function, then apply the close-outs.
    pub fn open(path: &Path, config: Config) -> Result<Self> {
        if config.queue == 0 {
            return Err(Error::Invalid("queue capacity"));
        }
        crate::check::id(&config.owner_epoch, "owner epoch")?;
        let (sender, mut receiver) = mpsc::channel::<Job>(config.queue);
        let (ready, opened) = std::sync::mpsc::sync_channel(1);
        let path = path.to_owned();
        let epoch = config.owner_epoch.clone();
        let thread = std::thread::Builder::new()
            .name("connect-durable".into())
            .spawn(move || {
                let connection = match open_connection(&path, &config) {
                    Ok(opened) => opened,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                let _ = ready.send(Ok(()));
                let mut state = State {
                    connection,
                    epoch: config.owner_epoch,
                    outcome_waiters: HashMap::new(),
                    journal_waiters: HashMap::new(),
                };
                while let Some(job) = receiver.blocking_recv() {
                    job(&mut state);
                }
            })
            .map_err(|_| Error::Storage)?;
        opened.recv().map_err(|_| Error::Storage)??;
        Ok(Self {
            epoch,
            sender: Some(sender),
            thread: Some(thread),
        })
    }

    /// The owner epoch this process stamps on its rows.
    pub fn owner_epoch(&self) -> &str {
        &self.epoch
    }

    fn sender(&self) -> Result<&mpsc::Sender<Job>> {
        self.sender.as_ref().ok_or(Error::Closed)
    }

    /// Run `body` in one write transaction on the worker. It commits when
    /// `body` returns Ok and no writer refused a change; otherwise it rolls
    /// back. Waits for queue space, then for the commit.
    pub async fn write<R, F>(&self, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let (job, done) = write_job(body);
        self.sender()?.send(job).await.map_err(|_| Error::Closed)?;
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
        let (job, done) = write_job(body);
        self.sender()?.try_send(job).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => Error::Busy,
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })?;
        Ok(Pending(done))
    }

    /// Run reads on the worker, after every earlier queued write.
    pub async fn read<R, F>(&self, body: F) -> Result<Done<R>>
    where
        F: for<'t, 'c> FnOnce(&'t Reads<'c>) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let (reply, done) = oneshot::channel();
        let job: Job = Box::new(move |state: &mut State| {
            let before = meter::snapshot();
            let value = body(&Reads {
                sql: &state.connection,
            });
            let cost = meter::since(before);
            let _ = reply.send(value.map(|value| Done { value, cost }));
        });
        self.sender()?.send(job).await.map_err(|_| Error::Closed)?;
        done.await.map_err(|_| Error::Closed)?
    }

    /// The operation's record once it is no longer Accepted or Committing:
    /// woken by the commit that finishes or closes it. `NotFound` if it was never accepted.
    pub async fn wait_outcome(&self, key: OperationKey) -> Result<OperationRecord> {
        let (reply, done) = oneshot::channel::<Result<oneshot::Receiver<OperationRecord>>>();
        let job: Job = Box::new(move |state: &mut State| {
            let (waiter, woken) = oneshot::channel();
            let answer = match operations::read_for_wait(&state.connection, &key) {
                Err(error) => Err(error),
                Ok(None) => Err(Error::NotFound),
                Ok(Some(record)) if !record.state.is_open() => {
                    let _ = waiter.send(record);
                    Ok(woken)
                }
                Ok(Some(_)) => {
                    state.outcome_waiters.entry(key).or_default().push(waiter);
                    Ok(woken)
                }
            };
            let _ = reply.send(answer);
        });
        self.sender()?.send(job).await.map_err(|_| Error::Closed)?;
        let woken = done.await.map_err(|_| Error::Closed)??;
        woken.await.map_err(|_| Error::Closed)
    }

    /// The recipient's journal entries after `after_sequence`; waits for the
    /// commit that appends one if there are none yet.
    pub async fn wait_journal(
        &self,
        recipient: String,
        after_sequence: i64,
    ) -> Result<Vec<JournalRecord>> {
        crate::check::id(&recipient, "recipient")?;
        let (reply, done) = oneshot::channel::<Result<oneshot::Receiver<Vec<JournalRecord>>>>();
        let job: Job = Box::new(move |state: &mut State| {
            let (waiter, woken) = oneshot::channel();
            let answer = journal::after(
                &state.connection,
                &recipient,
                after_sequence,
                journal::READ_LIMIT,
            )
            .map(|entries| {
                if entries.is_empty() {
                    state
                        .journal_waiters
                        .entry(recipient)
                        .or_default()
                        .push((after_sequence, waiter));
                } else {
                    let _ = waiter.send(entries);
                }
                woken
            });
            let _ = reply.send(answer);
        });
        self.sender()?.send(job).await.map_err(|_| Error::Closed)?;
        let woken = done.await.map_err(|_| Error::Closed)??;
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

type WriteReply<R> = oneshot::Receiver<Result<Done<R>>>;

fn write_job<R, F>(body: F) -> (Job, WriteReply<R>)
where
    F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R> + Send + 'static,
    R: Send + 'static,
{
    let (reply, done) = oneshot::channel();
    let job: Job = Box::new(move |state: &mut State| {
        let before = meter::snapshot();
        let result = state.transaction(body);
        let cost = meter::since(before);
        match result {
            Ok((value, finished, appended)) => {
                let _ = reply.send(Ok(Done { value, cost }));
                state.wake(finished, appended);
            }
            Err(error) => {
                let _ = reply.send(Err(error));
            }
        }
    });
    (job, done)
}

impl State {
    fn transaction<R, F>(&mut self, body: F) -> Result<(R, Vec<OperationRecord>, Vec<String>)>
    where
        F: for<'t, 'c> FnOnce(&'t mut Tx<'c>) -> Result<R>,
    {
        let sql = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage)?;
        let mut tx = Tx {
            sql,
            epoch: &self.epoch,
            finished: Vec::new(),
            appended: Vec::new(),
            poisoned: None,
        };
        let value = body(&mut tx);
        let Tx {
            sql,
            epoch: _,
            finished,
            appended,
            poisoned,
        } = tx;
        if let Some(error) = poisoned {
            drop(sql);
            return Err(error);
        }
        let value = value?;
        sql.commit().map_err(storage)?;
        Ok((value, finished, appended))
    }

    /// Wake the waiters this commit satisfied.
    fn wake(&mut self, finished: Vec<OperationRecord>, mut appended: Vec<String>) {
        for record in finished {
            for waiter in self.outcome_waiters.remove(&record.key).unwrap_or_default() {
                let _ = waiter.send(record.clone());
            }
        }
        appended.sort_unstable();
        appended.dedup();
        for recipient in appended {
            for (after, waiter) in self.journal_waiters.remove(&recipient).unwrap_or_default() {
                if let Ok(entries) =
                    journal::after(&self.connection, &recipient, after, journal::READ_LIMIT)
                {
                    let _ = waiter.send(entries);
                }
            }
        }
    }
}
