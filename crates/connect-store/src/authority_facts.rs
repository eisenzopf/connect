//! Committed facts kept in memory while one runtime owns the Store.
//!
//! The installation lock excludes every other writing process, and each write
//! here passes one SQL Unit. Two kinds of fact are kept. An authority fact
//! (identity, credential, membership, audience) is dropped when a statement
//! touches one of its tables. A state fact is dropped by a commit that changed
//! a column it was read from, or by any commit when that cannot be said; see
//! `footprint`. Nothing of that kind is used or kept between the commit and the
//! end of its Unit, so the first read after a revocation commits sees it. A fact is a row or a value derived from
//! rows, never a grant: expiry, scopes and file custody are still checked by
//! every caller.
use crate::installation_ownership::InstallationOwnership;
use connect_protocol::{Error, Result};
use rusqlite::{functions::FunctionFlags, Connection, OptionalExtension};
use std::{
    any::Any,
    cell::RefCell,
    collections::HashMap,
    marker::PhantomData,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

pub(crate) mod footprint;
mod journal_size;
mod outside;
mod pending;
mod statements;
pub(crate) use journal_size::{active_owner, changed as rows_changed, fits as journal_fits};
pub(crate) use outside::{version, Version};
pub(crate) use pending::settle;
pub(crate) use statements::{all, one, row};

/// Run a check of the schema once per schema: a schema changed through this
/// owner forgets it. Without an owner it always runs.
pub(crate) fn schema_checked(
    connection: &Connection,
    name: &str,
    check: impl FnOnce() -> bool,
) -> bool {
    let tag = connection as *const Connection as usize;
    let owner = ACTIVE
        .try_with(|active| {
            let active = active.borrow();
            active
                .iter()
                .rev()
                .find(|e| e.connection == tag)
                .map(|e| e.owner.clone())
        })
        .ok()
        .flatten();
    match owner {
        Some(owner) => owner.facts().known().checked(name, check),
        None => check(),
    }
}

/// The same for a connection outside any interval, such as a write
/// transaction: the owner of the connection's installation remembers it.
pub(crate) fn schema_checked_by(
    owner: Option<&Arc<InstallationOwnership>>,
    connection: &Connection,
    name: &str,
    check: impl FnOnce() -> bool,
) -> bool {
    let tag = connection as *const Connection as usize;
    let interval = ACTIVE
        .try_with(|active| active.borrow().iter().any(|e| e.connection == tag))
        .unwrap_or(false);
    match owner {
        Some(owner) if !interval => owner.facts().known().checked(name, check),
        _ => schema_checked(connection, name, check),
    }
}

/// The installation's id and cursor key. Both are written once when the
/// database is created and never change, so an owner reads them once.
pub(crate) fn installation(connection: &Connection) -> Result<(String, String)> {
    let read = || {
        connection
            .query_row(
                "SELECT id,cursor_key FROM installation WHERE singleton=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(|_| Error::storage())
    };
    let tag = connection as *const Connection as usize;
    let owner = ACTIVE
        .try_with(|active| {
            let active = active.borrow();
            active
                .iter()
                .rev()
                .find(|e| e.connection == tag)
                .map(|e| e.owner.clone())
        })
        .ok()
        .flatten();
    let Some(owner) = owner else {
        return read();
    };
    if let Some(found) = owner.facts().3.get() {
        return Ok(found.clone());
    }
    let found = read()?;
    Ok(owner.facts().3.get_or_init(|| found).clone())
}

const CHANGE: &str = "connect_store_authority_fact_v1";
const OPERATION: &str = "connect_store_operation_row_v1";
const OPERATION_NAMES: &str = "connect_store_operation_names_v1";
const MAX_FACTS: usize = 8_192;
/// A state fact is read again after this long, so unused ones do not pile up.
const STATE_LIFE: Duration = Duration::from_secs(10);
/// Every table a cached fact reads, and the columns whose update changes one.
const TABLES: [(&str, &str); 16] = [
    ("identities", ""),
    ("credentials", ""),
    ("user_delegations", ""),
    ("participants", ""),
    ("conversations", " OF id,tenant_id"),
    ("audience_resources", ""),
    ("resource_audiences", ""),
    ("message_audiences", ""),
    ("artifact_audiences", ""),
    ("history_shares", ""),
    ("history_share_items", ""),
    ("client_enrollments", ""),
    ("peer_signing_keys", ""),
    ("credential_signing_keys", ""),
    ("devices", ""),
    ("endpoints", ""),
];

/// Changes by a handle that had no installation owner to tell.
static UNOWNED: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn unowned_writes() -> u64 {
    UNOWNED.load(Ordering::Acquire)
}

pub(crate) type Key = (&'static str, Vec<Box<str>>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Authority,
    State,
}

#[derive(Default)]
pub(crate) struct Facts(
    Mutex<Inner>,
    footprint::Known,
    pub(super) journal_size::Size,
    /// The installation's id and cursor key, written once at creation.
    std::sync::OnceLock<(String, String)>,
    Arc<crate::session_control::ending::budget::Book>,
);
#[derive(Default)]
struct Inner {
    unowned: u64,
    authority: Rows,
    state: Rows,
}
#[derive(Default)]
struct Rows {
    epoch: u64,
    /// Units changing these facts that have not ended. Nothing is kept then.
    changing: u64,
    /// Commits by this owner's Units. Other handles show in the log file.
    commits: u64,
    rows: HashMap<Key, Fact>,
}
#[derive(Clone)]
pub(crate) struct Fact {
    value: Arc<dyn Any + Send + Sync>,
    sources: footprint::Sources,
    read: Instant,
}
impl Rows {
    fn clear(&mut self) {
        self.epoch += 1;
        self.rows.clear();
    }
    /// Move to the next epoch with the facts this change did not alter.
    fn keep(&mut self, written: &footprint::Written) {
        self.epoch += 1;
        self.rows.retain(|_, fact| {
            fact.read.elapsed() < STATE_LIFE
                && fact
                    .sources
                    .as_ref()
                    .is_some_and(|sources| !sources.iter().any(|source| written.alters(source)))
        });
    }
    /// The epoch new reads belong to, or none while a change is in progress.
    fn current(&self) -> Option<u64> {
        (self.changing == 0).then_some(self.epoch)
    }
}
impl Inner {
    fn rows(&mut self, kind: Kind) -> &mut Rows {
        let unowned = UNOWNED.load(Ordering::Acquire);
        if self.unowned != unowned {
            self.unowned = unowned;
            self.authority.clear();
            self.state.clear();
        }
        match kind {
            Kind::Authority => &mut self.authority,
            Kind::State => &mut self.state,
        }
    }
}
impl Facts {
    pub(crate) fn session_budget(&self) -> &Arc<crate::session_control::ending::budget::Book> {
        &self.4
    }
    pub(crate) fn known(&self) -> &footprint::Known {
        &self.1
    }
    fn current(&self, kind: Kind) -> Option<u64> {
        self.0.lock().ok()?.rows(kind).current()
    }
    /// Forget every remembered fact, so the next read runs its SQL.
    #[cfg(test)]
    pub(crate) fn forget_for_test(&self) {
        if let Ok(mut inner) = self.0.lock() {
            inner.authority.clear();
            inner.state.clear();
        }
    }
    /// Commits so far, or none while one is in progress.
    fn commits(&self) -> Option<u64> {
        let inner = self.0.lock().ok()?;
        (inner.state.changing == 0).then_some(inner.state.commits)
    }
}

/// One SQL Unit's change, held from its first changed row (authority) or its
/// COMMIT (state) until the Unit has ended.
pub(crate) struct Change(
    Option<Arc<InstallationOwnership>>,
    Kind,
    Option<footprint::Written>,
    Vec<(Key, Fact)>,
);
impl Change {
    /// A real schema upgrade during connection setup is fenced by the
    /// verified installation owner, before normal SQL Units can run here.
    pub(crate) fn schema(owner: Arc<InstallationOwnership>) -> [Self; 2] {
        let authority = Self::begin(Some(owner.clone()), Kind::Authority);
        let state = Self::begin(Some(owner.clone()), Kind::State);
        owner.facts().known().forget();
        [authority, state]
    }
    pub(crate) fn begin(owner: Option<Arc<InstallationOwnership>>, kind: Kind) -> Self {
        match &owner {
            // A poisoned map stays unused, so every read goes to SQL.
            Some(owner) => {
                if let Ok(mut inner) = owner.facts().0.lock() {
                    let rows = inner.rows(kind);
                    // Nothing is used until this ends, and then in a new epoch.
                    rows.changing += 1;
                    if kind == Kind::Authority {
                        rows.clear();
                    }
                }
            }
            None => {
                UNOWNED.fetch_add(1, Ordering::AcqRel);
            }
        }
        Self(owner, kind, None, Vec::new())
    }
    /// Without this, the end of the change drops every fact of its kind.
    pub(crate) fn wrote(&mut self, written: Option<footprint::Written>) {
        self.2 = written;
    }
    /// What the transaction read after its own changes and then committed.
    pub(crate) fn read(&mut self, facts: Vec<(Key, Fact)>) {
        self.3 = facts;
    }
}
impl Drop for Change {
    fn drop(&mut self) {
        match &self.0 {
            Some(owner) => {
                if let Ok(mut inner) = owner.facts().0.lock() {
                    let rows = inner.rows(self.1);
                    rows.changing -= 1;
                    rows.commits += 1;
                    match &self.2 {
                        Some(written) if self.1 == Kind::State => {
                            rows.keep(written);
                            if rows.changing == 0 && rows.rows.len() < MAX_FACTS {
                                rows.rows.extend(self.3.drain(..));
                            }
                        }
                        _ => rows.clear(),
                    }
                }
            }
            None => {
                UNOWNED.fetch_add(1, Ordering::AcqRel);
            }
        }
    }
}

struct Active {
    id: u64,
    connection: usize,
    owner: Arc<InstallationOwnership>,
    authority: Option<u64>,
    state: Option<u64>,
    /// Rows this connection had written, so its own uncommitted ones count.
    written: u64,
}
thread_local! {
    // SQL guards stay on the thread that took them, so this names the facts
    // that belong to a borrowed Connection without changing every reader.
    static ACTIVE: RefCell<Vec<Active>> = const { RefCell::new(Vec::new()) };
}
thread_local! {
    static PROCESS_STATE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
static NEXT: AtomicU64 = AtomicU64::new(0);

/// The value being loaded used live process state, not only rows: no enclosing
/// read may keep it.
pub(crate) fn used_process_state() {
    PROCESS_STATE.set(PROCESS_STATE.get().wrapping_add(1));
}

/// What a derivation could see when it began: every commit so far, in this
/// second. Take it before the derivation opens its connection.
pub(crate) struct Seen {
    owner: Arc<InstallationOwnership>,
    epoch: u64,
    second: i64,
    process_state: u64,
}
impl Seen {
    pub(crate) fn begin(owner: Option<Arc<InstallationOwnership>>) -> Option<Self> {
        let owner = owner?;
        let epoch = owner.facts().current(Kind::State)?;
        Some(Self {
            owner,
            epoch,
            second: crate::now(),
            process_state: PROCESS_STATE.get(),
        })
    }
    /// Deriving again now would read the same rows in the same second, and the
    /// derivation used nothing else. This says nothing about file custody.
    pub(crate) fn holds(&self) -> bool {
        self.process_state == PROCESS_STATE.get()
            && self.second == crate::now()
            && self.owner.facts().current(Kind::State) == Some(self.epoch)
    }
}

/// Facts may be used on this connection until the guard drops. Take it before
/// the first read: that fixes the oldest state a transaction here can see.
#[must_use]
pub(crate) struct Interval {
    id: u64,
    _thread: PhantomData<*const ()>,
}
impl Interval {
    pub(crate) fn begin(
        connection: &Connection,
        owner: Option<&Arc<InstallationOwnership>>,
    ) -> Option<Self> {
        let owner = owner?.clone();
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let authority = owner.facts().current(Kind::Authority);
        let state = owner.facts().current(Kind::State);
        ACTIVE
            .try_with(|active| {
                active.borrow_mut().push(Active {
                    id,
                    connection: connection as *const Connection as usize,
                    owner,
                    authority,
                    state,
                    written: connection.total_changes(),
                })
            })
            .ok()?;
        Some(Self {
            id,
            _thread: PhantomData,
        })
    }
}
impl Drop for Interval {
    fn drop(&mut self) {
        // Release the owner outside the borrow: its last drop runs callbacks.
        let ended = ACTIVE.try_with(|active| {
            let mut active = active.borrow_mut();
            let at = active.iter().rposition(|entry| entry.id == self.id)?;
            Some(active.remove(at))
        });
        drop(ended);
    }
}

/// Read one committed authority fact from memory, or with `load` and remember
/// it. `load` may read only `TABLES`. Errors are never remembered.
pub(crate) fn read<T: Clone + Send + Sync + 'static>(
    connection: &Connection,
    name: &'static str,
    key: &[&str],
    load: impl FnOnce() -> Result<T>,
) -> Result<T> {
    read_kind(connection, Kind::Authority, name, key, None, load)
}

/// The same for any value `load` derives from this Store's rows and `key`. It
/// is valid until a commit changes what it was read from. A value that depends on the clock must
/// have the second in its key. `used_process_state` keeps a value out of memory.
pub(crate) fn read_state<T: Clone + Send + Sync + 'static>(
    connection: &Connection,
    name: &'static str,
    key: &[&str],
    load: impl FnOnce() -> Result<T>,
) -> Result<T> {
    read_kind(connection, Kind::State, name, key, None, load)
}

fn read_kind<T: Clone + Send + Sync + 'static>(
    connection: &Connection,
    kind: Kind,
    name: &'static str,
    key: &[&str],
    operations: Option<Arc<[Box<str>]>>,
    load: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let Some((owner, epoch, dirty)) = usable(connection, kind) else {
        return load();
    };
    let known = owner.facts().known();
    // This transaction has written: a fact still holds if none of those
    // statements changed what it was read from. What it reads now is its own.
    let own = if dirty {
        match footprint::unit_so_far(known, connection) {
            Some(own) => Some(own),
            None => return load(),
        }
    } else {
        None
    };
    let unchanged = |fact: &Fact| match (&own, &fact.sources) {
        (None, _) => true,
        (Some(own), Some(sources)) => !sources.iter().any(|source| own.alters(source)),
        (Some(_), None) => false,
    };
    let key = (name, key.iter().map(|part| Box::from(*part)).collect());
    let remembered = {
        let mut inner = owner.facts().0.lock().map_err(|_| Error::storage())?;
        let rows = inner.rows(kind);
        if rows.current() == Some(epoch) {
            rows.rows.get(&key).filter(|fact| unchanged(fact)).cloned()
        } else {
            None
        }
    };
    let remembered = match remembered {
        None if dirty => pending::get(known, connection, &key),
        remembered => remembered,
    };
    // A deferred transaction starts at its first SQL read. Start it before a
    // remembered value is used in its place, or a commit between the two would
    // mix an old value with new rows.
    let remembered = match remembered {
        Some(value) if start_snapshot(connection)? => {
            (owner.facts().current(kind) == Some(epoch)).then_some(value)
        }
        remembered => remembered,
    };
    if let Some(fact) = remembered {
        footprint::used(&fact.sources);
        return fact
            .value
            .downcast_ref::<T>()
            .cloned()
            .ok_or_else(Error::storage);
    }
    let process_state = PROCESS_STATE.get();
    let (point, changes) = (footprint::clock(), connection.total_changes());
    let reading = footprint::Load::begin();
    let value = load()?;
    let sources = reading.finish(known, connection, operations);
    if process_state != PROCESS_STATE.get() {
        return Ok(value);
    }
    let fact = Fact {
        value: Arc::new(value.clone()),
        sources,
        read: Instant::now(),
    };
    if dirty {
        if let Some(point) = point {
            pending::keep(connection, key, fact, point, changes);
        }
        return Ok(value);
    }
    if let Ok(mut inner) = owner.facts().0.lock() {
        let rows = inner.rows(kind);
        if rows.current() == Some(epoch) {
            if rows.rows.len() >= MAX_FACTS {
                rows.rows.clear();
            }
            rows.rows.insert(key, fact);
        }
    }
    Ok(value)
}

/// Several reads that must see one committed state. Each commit here is
/// counted, so when none happened meanwhile they did, without a transaction
/// and without any SQL when every fact is remembered. Otherwise `read` runs
/// again inside one. It may only read.
pub(crate) fn steady<T>(
    connection: &Connection,
    mut read: impl FnMut(&Connection) -> Result<T>,
) -> Result<T> {
    let state = || {
        if !connection.is_autocommit() {
            return None;
        }
        let tag = connection as *const Connection as usize;
        let owner = ACTIVE
            .try_with(|active| {
                let active = active.borrow();
                let entry = active.iter().rev().find(|e| e.connection == tag)?;
                Some(entry.owner.clone())
            })
            .ok()??;
        let facts = owner.facts();
        Some((
            UNOWNED.load(Ordering::Acquire),
            facts.current(Kind::Authority)?,
            facts.current(Kind::State)?,
        ))
    };
    if let Some(before) = state() {
        let value = read(connection);
        if state() == Some(before) {
            return value;
        }
    }
    let transaction = connection
        .unchecked_transaction()
        .map_err(|_| Error::storage())?;
    let value = read(&transaction)?;
    transaction.commit().map_err(|_| Error::storage())?;
    Ok(value)
}

/// Whether an open transaction had read nothing yet and now has its snapshot.
fn start_snapshot(connection: &Connection) -> Result<bool> {
    if connection.is_autocommit()
        || connection
            .transaction_state(None)
            .map_err(|_| Error::storage())?
            != rusqlite::TransactionState::None
    {
        return Ok(false);
    }
    connection
        .prepare_cached("SELECT 1 FROM sqlite_schema LIMIT 1")
        .and_then(|mut statement| statement.query_row([], |_| Ok(())))
        .map_err(|_| Error::storage())?;
    Ok(true)
}

/// The owner and epoch this connection may use, if what it sees is current, and
/// whether its open transaction has changed state of its own since.
fn usable(connection: &Connection, kind: Kind) -> Option<(Arc<InstallationOwnership>, u64, bool)> {
    let tag = connection as *const Connection as usize;
    ACTIVE
        .try_with(|active| {
            let mut active = active.borrow_mut();
            let entry = active.iter_mut().rev().find(|e| e.connection == tag)?;
            let current = entry.owner.facts().current(kind);
            let autocommit = connection.is_autocommit();
            let written = connection.total_changes();
            if autocommit {
                entry.written = written;
            }
            let dirty = kind == Kind::State && entry.written != written;
            let epoch = match kind {
                Kind::Authority => &mut entry.authority,
                Kind::State => &mut entry.state,
            };
            if autocommit {
                // No transaction pins an older state, so this read is current.
                *epoch = current;
            }
            let epoch = epoch.filter(|_| *epoch == current)?;
            Some((entry.owner.clone(), epoch, dirty))
        })
        .ok()
        .flatten()
}

/// `changed` runs for every changed row and keeps one `Change` for its Unit.
/// The statement fails if it cannot: an unseen change must not commit.
pub(crate) fn register(
    connection: &Connection,
    changed: impl Fn() -> bool + Send + 'static,
) -> Result<()> {
    connection
        .create_scalar_function(CHANGE, 0, FunctionFlags::SQLITE_UTF8, move |_| {
            if changed() {
                Ok(1_i64)
            } else {
                Err(rusqlite::Error::InvalidQuery)
            }
        })
        .and_then(|()| {
            connection.create_scalar_function(OPERATION, 1, FunctionFlags::SQLITE_UTF8, |context| {
                if footprint::operation_changed(context.get(0)?) {
                    Ok(1_i64)
                } else {
                    Err(rusqlite::Error::InvalidQuery)
                }
            })
        })
        .and_then(|()| {
            let flags = FunctionFlags::SQLITE_UTF8;
            connection.create_scalar_function(OPERATION_NAMES, -1, flags, |context| {
                // Only text can equal the name of an operation.
                let names = (0..context.len())
                    .filter_map(|index| context.get_raw(index).as_str().ok())
                    .map(Box::from);
                if footprint::operation_row(names) {
                    Ok(1_i64)
                } else {
                    Err(rusqlite::Error::InvalidQuery)
                }
            })
        })
        .map_err(|_| Error::storage())
}

/// TEMP triggers are connection-local, so every writable handle installs them.
pub(crate) fn install_triggers(connection: &Connection) -> Result<()> {
    let mut sql = String::new();
    for (table, columns) in TABLES {
        for (name, event) in [
            ("insert", "INSERT".to_owned()),
            ("update", format!("UPDATE{columns}")),
            ("delete", "DELETE".to_owned()),
        ] {
            let signed = if name == "update" {
                crate::authority_writer_boundary::signed_metadata_change(table)
            } else {
                String::new()
            };
            sql.push_str(&format!(
                "CREATE TEMP TRIGGER IF NOT EXISTS connect_fact_{table}_{name}
                 AFTER {event} ON main.{table} BEGIN SELECT {CHANGE}(){signed}; END;\n"
            ));
        }
    }
    operation_triggers(&mut sql);
    operation_name_triggers(&mut sql);
    connection.execute_batch(&sql).map_err(|_| Error::storage())
}

/// Report whether each changed row belongs to a replacement that had not
/// completed before or after the change.
fn operation_triggers(sql: &mut String) {
    const ROWS: [(&str, &str); 2] = [("NEW", "insert"), ("OLD", "delete")];
    let mut add = |table: &str, name: &str, unfinished: String| {
        sql.push_str(&format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS connect_operation_{table}_{name}
             AFTER {name} ON main.{table} BEGIN SELECT {OPERATION}({unfinished}); END;\n"
        ));
    };
    let own = |row: &str| {
        format!("({row}.command_type='connection.replace' AND {row}.state!='completed')")
    };
    for (row, name) in ROWS {
        add("operations", name, own(row));
    }
    add(
        "operations",
        "update",
        format!("{} AND {}", own("OLD"), own("NEW")),
    );
    for table in [
        "operation_effects",
        "native_replacement_steps",
        "native_replacement_media_steps",
    ] {
        let parent = |row: &str| {
            format!(
                "EXISTS(SELECT 1 FROM main.operations o WHERE o.record_id={row}.operation_record_id
                 AND o.command_type='connection.replace' AND o.state!='completed')"
            )
        };
        for (row, name) in ROWS {
            add(table, name, parent(row));
        }
        add(
            table,
            "update",
            format!(
                "NEW.operation_record_id=OLD.operation_record_id AND {}",
                parent("NEW")
            ),
        );
    }
}

/// Report the operation of each changed row, before and after the change.
fn operation_name_triggers(sql: &mut String) {
    for table in footprint::OPERATION_ROWS {
        let names = |row: &str| match table {
            "operations" => format!("{row}.record_id,{row}.operation_id"),
            // What the events of an operation are found by.
            "journal" => format!(
                "{row}.operation_record_id,json_extract({row}.data_json,'$.decision_record_id'),
                 json_extract({row}.data_json,'$.operation_id')"
            ),
            // Also found by the ID of its operation.
            "operation_control_receipts" => format!(
                "{row}.operation_record_id,(SELECT o.operation_id FROM main.operations o
                 WHERE o.record_id={row}.operation_record_id)"
            ),
            _ => format!("{row}.operation_record_id"),
        };
        for (event, names) in [
            ("insert", names("NEW")),
            ("update", format!("{},{}", names("OLD"), names("NEW"))),
            ("delete", names("OLD")),
        ] {
            if table == "journal" && event == "insert" {
                // journal_append::append reports the rows it inserts.
                continue;
            }
            sql.push_str(&format!(
                "CREATE TEMP TRIGGER IF NOT EXISTS connect_operation_names_{table}_{event}
                 AFTER {event} ON main.{table} BEGIN SELECT {OPERATION_NAMES}({names}); END;\n"
            ));
        }
    }
}

/// Names everything an authorization check reads from this actor.
pub(crate) fn actor_key(actor: &crate::Actor) -> Result<String> {
    serde_json::to_string(&(
        &actor.credential_id,
        &actor.identity_id,
        &actor.scope,
        actor.expires_at,
    ))
    .map_err(|_| Error::storage())
}

/// The tenant of an identity that is not revoked.
pub(crate) fn tenant(connection: &Connection, identity: &str) -> Result<Option<String>> {
    read(connection, "tenant", &[identity], || {
        connection
            .prepare_cached("SELECT tenant_id FROM identities WHERE id=?1 AND revoked=0")
            .and_then(|mut statement| statement.query_row([identity], |r| r.get(0)).optional())
            .map_err(|_| Error::storage())
    })
}

/// The identity behind a participant, whether or not it is still a member.
pub(crate) fn participant_identity(
    connection: &Connection,
    conversation: &str,
    participant: &str,
) -> Result<Option<String>> {
    let key = [conversation, participant];
    read(connection, "participant-identity", &key, || {
        connection
            .prepare_cached(
                "SELECT identity_id FROM participants WHERE participant_id=?1 AND conversation_id=?2",
            )
            .and_then(|mut statement| {
                statement
                    .query_row([participant, conversation], |r| r.get(0))
                    .optional()
            })
            .map_err(|_| Error::storage())
    })
}

#[cfg(test)]
mod tests;
