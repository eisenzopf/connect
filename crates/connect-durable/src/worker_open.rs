//! Worker configuration, database activation and the checkpoint thread.
use super::{Durable, Job, Live, Published, State, Tally};
use crate::check::storage;
use crate::ids::IdCodec;
use crate::journal::{self, Period};
use crate::keys::Keys;
use crate::{
    blocks, external_effects, meter, operations, provisioning, schema, Error, Result,
    TransitionJournal,
};
use rusqlite::{Connection, OpenFlags};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;
use tokio::sync::mpsc;

/// Worker settings.
#[derive(Clone, Debug)]
pub struct Config {
    /// Jobs that may wait in the queue. A full queue makes `write` wait and
    /// `try_write` refuse with [`Error::Busy`].
    pub queue: usize,
    /// How long a write waits for another writer of the same file.
    pub busy_timeout: Duration,
    /// Count statements (trace hook) and VM steps (progress handler, period 1)
    /// for every job and report them in [`crate::Done::cost`].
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
    /// ([`crate::Tx::append_transition_journal`]). None registers nothing.
    pub transition_journal: Option<TransitionJournal>,
}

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

fn open_connection(path: &Path, config: &Config, ephemeral: bool) -> Result<Connection> {
    let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
    if ephemeral {
        flags |= OpenFlags::SQLITE_OPEN_URI | OpenFlags::SQLITE_OPEN_PRIVATE_CACHE;
    }
    let mut connection = Connection::open_with_flags(path, flags).map_err(storage)?;
    #[cfg(feature = "test-support")]
    crate::statement_probe::attach(&mut connection);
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
    #[cfg(feature = "test-support")]
    let connection = {
        let mut connection = connection;
        crate::statement_probe::attach(&mut connection);
        connection
    };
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
fn seed(
    connection: &Connection,
    transition: Option<&TransitionJournal>,
) -> Result<(Keys, Tally, Vec<Period>)> {
    let mut keys = Keys::default();
    let mut tally = Tally::default();
    let mut periods = Vec::new();
    blocks::seed(connection, &mut keys)?;
    provisioning::seed(connection, &mut keys)?;
    operations::seed(connection, &mut keys, &mut tally)?;
    journal::seed(connection, &mut keys, &mut tally, &mut periods, transition)?;
    external_effects::seed(connection, &mut keys)?;
    crate::session_journal::seed(connection, &mut keys)?;
    Ok((keys, tally, periods))
}

impl Durable {
    /// Open (or create) the database file, migrate the durable tables,
    /// rebuild the counters in O(1) and start the worker thread. Restart
    /// recovery is the caller's: read [`crate::Reads::unfinished_operations`] and
    /// [`crate::Reads::unfinished_effects`], decide with the runtime's recovery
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
        // Reject foreign writers before creating or migrating a file. Hold
        // the physical installation through seeding and the ready handshake.
        let _installation = crate::transition_capacity::installation_lease(
            config.transition_journal.as_ref(),
            Some((path, lease.is_some())),
        )?;
        let claim = match config
            .transition_journal
            .as_ref()
            .and_then(|journal| journal.capacity.as_ref())
        {
            Some(capacity) => capacity.claim_writer()?,
            None => None,
        };
        let ids = IdCodec::new(&config.id_secret)?;
        let installation = config.installation_id;
        let retired = Arc::new(crate::replacement_expiry::Index::new(
            &config.id_secret,
            &installation,
        )?);
        let worker_retired = retired.clone();
        let (sender, mut receiver) = mpsc::channel::<Job>(config.queue);
        let (ready, opened) = std::sync::mpsc::sync_channel(1);
        let path = path.to_owned();
        let journal_database = config.transition_journal.as_ref().map(|_| path.clone());
        let published = Arc::new(Published::default());
        let shared = published.clone();
        let owner_epoch = config.owner_epoch;
        let thread = std::thread::Builder::new()
            .name("connect-durable".into())
            .spawn(move || {
                let lease = lease;
                let _claim = claim;
                let opened =
                    open_connection(&path, &config, lease.is_some()).and_then(|connection| {
                        let before = meter::snapshot();
                        let (mut keys, mut tally, periods) =
                            seed(&connection, config.transition_journal.as_ref())?;
                        let cost = meter::since(before);
                        let before = meter::snapshot();
                        let mut originals = crate::originals::Originals::new(worker_retired);
                        let mut accepted = operations::restore_names(
                            &connection,
                            &mut originals,
                            tally.closed_op_k,
                            keys.shared_operations,
                        )?;
                        let mut restored = crate::session_journal::Retention::default();
                        let moves = crate::movement_ledger::Ledger::restore(
                            &connection,
                            &installation,
                            IdCodec::new(&config.id_secret)?,
                            &mut keys,
                            &tally,
                            &mut accepted,
                            &mut restored,
                            &mut originals,
                            shared.devices.clone(),
                            config
                                .transition_journal
                                .as_ref()
                                .and_then(|j| j.capacity.as_deref()),
                        )?;
                        shared.sequence.install_operations(&moves, &originals)?;
                        tally.purged_total = restored.count;
                        if tally.purged_total > keys.op {
                            return Err(Error::Invalid("journal retirement count"));
                        }
                        let (tenants, period) = journal::rebuild_tenants(
                            &connection,
                            &tally,
                            accepted,
                            restored.tenants,
                            &periods,
                        )?;
                        let rebuild = meter::since(before);
                        let checkpoint = if config.checkpoint_every > 0 {
                            Some(checkpointer(&path, &config, shared.clone())?)
                        } else {
                            None
                        };
                        // A startup callback or concurrent shutdown can
                        // retire an installation before its worker is ready.
                        let _current = crate::transition_capacity::installation_lease(
                            config.transition_journal.as_ref(),
                            None,
                        )?;
                        Ok((
                            connection,
                            (keys, tally, periods, (tenants, period, originals, moves)),
                            (cost, rebuild),
                            checkpoint,
                        ))
                    });
                let (
                    connection,
                    (keys, tally, periods, (tenants, period, originals, moves)),
                    cost,
                    checkpoint,
                ) = match opened {
                    Ok(opened) => opened,
                    Err(error) => {
                        // Release a private writer claim before reporting a
                        // failed opening so immediate retry can reclaim it.
                        drop(lease);
                        drop(_claim);
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                shared
                    .sequence
                    .initialize(keys.session_seq, keys.shared_journal);
                let mut state = State {
                    fenced: false,
                    signals: Default::default(),
                    transition: config.transition_journal,
                    connection,
                    installation,
                    periods,
                    epoch,
                    keys,
                    tally,
                    live: Live {
                        store_identities: false,
                        moves,
                        tenants,
                        period,
                        originals,
                    },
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
                let _ = ready.send(Ok((cost, keys.writer)));
                state.serve(&mut receiver);
            })
            .map_err(|_| Error::Storage)?;
        let ((open_cost, tenant_rebuild_cost), writer) =
            opened.recv().map_err(|_| Error::Storage)??;
        // The file now exists. Name it as the Store names its own database
        // (resolved, so a symlinked directory such as macOS /var is one file),
        // once at open: journals_to is then an in-memory comparison.
        let journal_database = journal_database.map(|p| std::fs::canonicalize(&p).unwrap_or(p));
        Ok(Self {
            journal_database,
            writer,
            epoch: owner_epoch,
            installation,
            ids,
            retired,
            open_cost,
            tenant_rebuild_cost,
            published,
            sender: Some(sender),
            thread: Some(thread),
        })
    }
}
