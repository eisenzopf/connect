//! Which columns a statement reads and which it changes, as SQLite reports
//! them when it compiles the statement. Nobody declares a dependency by hand.
//!
//! SQLite names each statement that ran on this thread (the original text,
//! never a bound value), and its authorizer lists what compiling that text
//! touches, triggers included. The second is asked once for each text.
use rusqlite::{
    hooks::{AuthAction, AuthContext, Authorization},
    Connection,
};
use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

const MAX_TEXTS: usize = 4_096;

#[derive(Default, Debug)]
pub(crate) struct Access {
    reads: BTreeSet<(Box<str>, Box<str>)>,
    /// Tables with inserted or deleted rows.
    rows: BTreeSet<Box<str>>,
    updates: BTreeSet<(Box<str>, Box<str>)>,
    /// Its result depends on more than the columns above: the time of day,
    /// this process, or the connection.
    unstable: bool,
    /// Changes tables themselves, or something this module does not know.
    schema: bool,
    seen: bool,
}
impl Access {
    fn note(&mut self, action: AuthAction<'_>) {
        self.seen = true;
        match action {
            AuthAction::Select
            | AuthAction::Recursive
            | AuthAction::Transaction { .. }
            | AuthAction::Savepoint { .. } => {}
            AuthAction::Read {
                table_name,
                column_name,
            } => {
                self.reads.insert((table_name.into(), column_name.into()));
            }
            AuthAction::Insert { table_name } | AuthAction::Delete { table_name } => {
                self.rows.insert(table_name.into());
            }
            AuthAction::Update {
                table_name,
                column_name,
            } => {
                // A row with another rowid is another row.
                if column_name.eq_ignore_ascii_case("rowid") {
                    self.rows.insert(table_name.into());
                }
                self.updates.insert((table_name.into(), column_name.into()));
            }
            AuthAction::Function { function_name } => {
                let name = function_name.to_ascii_lowercase();
                self.unstable |= name.starts_with("connect_")
                    || matches!(
                        name.as_str(),
                        "strftime"
                            | "unixepoch"
                            | "datetime"
                            | "date"
                            | "time"
                            | "julianday"
                            | "timediff"
                            | "current_timestamp"
                            | "current_date"
                            | "current_time"
                            | "random"
                            | "randomblob"
                            | "changes"
                            | "total_changes"
                            | "last_insert_rowid"
                    );
            }
            AuthAction::Pragma { .. } => self.unstable = true,
            _ => self.schema = true,
        }
    }
    fn writes(&self) -> bool {
        !self.rows.is_empty() || !self.updates.is_empty()
    }
}

/// Everything one Unit changed.
#[derive(Default)]
pub(crate) struct Written {
    rows: HashSet<Box<str>>,
    updates: HashSet<(Box<str>, Box<str>)>,
}
impl Written {
    /// Whether this change can alter what `access` read.
    pub(super) fn alters(&self, access: &Access) -> bool {
        access
            .reads
            .iter()
            .any(|read| self.rows.contains(&read.0) || self.updates.contains(read))
    }
}

pub(crate) type Texts = HashSet<Box<str>>;
/// What a remembered value was read from. None: any commit may change it.
pub(super) type Sources = Option<Arc<[Arc<Access>]>>;

#[derive(Default)]
struct Reading {
    texts: Texts,
    remembered: Vec<Arc<[Arc<Access>]>>,
    unknown: bool,
}

#[derive(Default)]
struct Thread {
    /// One entry for each load in progress, innermost last.
    loads: Vec<Reading>,
    units: usize,
    unit: Texts,
    learning: Option<Access>,
}
thread_local! {
    static THREAD: RefCell<Thread> = RefCell::new(Thread::default());
}

fn with<T>(act: impl FnOnce(&mut Thread) -> T) -> Option<T> {
    THREAD
        .try_with(|thread| {
            thread
                .try_borrow_mut()
                .ok()
                .map(|mut thread| act(&mut thread))
        })
        .ok()
        .flatten()
}

/// Called by SQLite when a statement has finished.
fn finished(text: &str, _: Duration) {
    #[cfg(feature = "test-support")]
    crate::native_handoff_pilot_for_test::observe(text);
    with(|thread| {
        let Thread {
            loads, units, unit, ..
        } = thread;
        let load = loads.last_mut().map(|load| &mut load.texts);
        for texts in load.into_iter().chain((*units > 0).then_some(unit)) {
            if !texts.contains(text) {
                texts.insert(text.into());
            }
        }
    });
}

fn authorize(context: AuthContext<'_>) -> Authorization {
    with(|thread| {
        if let Some(access) = &mut thread.learning {
            access.note(context.action);
        }
    });
    Authorization::Allow
}

/// Before the connection's first statement: a new authorizer makes SQLite
/// compile every cached statement again.
pub(crate) fn watch(connection: &mut Connection) {
    connection.profile(Some(finished));
    connection.authorizer(Some(authorize));
}

/// What each statement text touches. None: it could not be asked.
#[derive(Default)]
pub(crate) struct Known(Mutex<HashMap<Box<str>, Option<Arc<Access>>>>);
impl Known {
    fn access(&self, connection: &Connection, text: &str) -> Option<Arc<Access>> {
        if let Some(known) = self.0.lock().ok()?.get(text) {
            return known.clone();
        }
        with(|thread| thread.learning = Some(Access::default()))?;
        let compiled = connection.prepare(text).is_ok();
        let mut access = with(|thread| thread.learning.take())??;
        // SQLite does not mention the rows this deletes.
        if text.to_ascii_lowercase().contains("update or replace") {
            let tables = access.updates.iter().map(|update| update.0.clone());
            access.rows.extend(tables.collect::<Vec<_>>());
        }
        let access = (compiled && access.seen).then(|| Arc::new(access));
        let mut known = self.0.lock().ok()?;
        if known.len() >= MAX_TEXTS {
            known.clear();
        }
        known.insert(text.into(), access.clone());
        access
    }
    fn forget(&self) {
        if let Ok(mut known) = self.0.lock() {
            known.clear();
        }
    }
}

/// Collects the statements of one load, until `finish` or an early return.
pub(super) struct Load(bool);
impl Load {
    pub(super) fn begin() -> Self {
        Self(with(|thread| thread.loads.push(Reading::default())).is_some())
    }
    fn take(&mut self) -> Option<Reading> {
        std::mem::take(&mut self.0).then(|| with(|thread| thread.loads.pop()).flatten())?
    }
    /// What the load read. An enclosing load has read the same.
    pub(super) fn finish(mut self, known: &Known, connection: &Connection) -> Sources {
        let sources = self
            .take()
            .and_then(|reading| sources(reading, known, connection));
        used(&sources);
        sources
    }
}
impl Drop for Load {
    fn drop(&mut self) {
        // It failed: whatever encloses it cannot say what it read.
        if self.take().is_some() {
            used(&None);
        }
    }
}
fn sources(reading: Reading, known: &Known, connection: &Connection) -> Sources {
    if reading.unknown {
        return None;
    }
    let mut result: Vec<Arc<Access>> = Vec::new();
    for access in reading.remembered.iter().flat_map(|one| one.iter()) {
        if !result.iter().any(|old| Arc::ptr_eq(old, access)) {
            result.push(access.clone());
        }
    }
    for text in reading.texts {
        let access = known.access(connection, &text)?;
        if access.unstable || access.schema || access.writes() {
            super::used_process_state();
            return None;
        }
        if !result.iter().any(|old| Arc::ptr_eq(old, &access)) {
            result.push(access);
        }
    }
    Some(result.into())
}
/// A remembered value took the place of its statements in the enclosing load.
pub(super) fn used(sources: &Sources) {
    with(|thread| {
        if let Some(load) = thread.loads.last_mut() {
            match sources {
                Some(sources) => load.remembered.push(sources.clone()),
                None => load.unknown = true,
            }
        }
    });
}

pub(crate) fn unit_begins() {
    with(|thread| thread.units += 1);
}
/// The statements since the outermost Unit on this thread began.
pub(crate) fn unit_ends() -> Option<Texts> {
    with(|thread| {
        thread.units = thread.units.saturating_sub(1);
        if thread.units == 0 {
            std::mem::take(&mut thread.unit)
        } else {
            thread.unit.clone()
        }
    })
}
/// What the Unit in progress on this thread has changed so far.
pub(super) fn unit_so_far(known: &Known, connection: &Connection) -> Option<Written> {
    let texts = with(|thread| (thread.units > 0).then(|| thread.unit.clone())).flatten()?;
    written(known, connection, &texts)
}
/// What those statements changed, or None when that cannot be said.
pub(crate) fn written(known: &Known, connection: &Connection, texts: &Texts) -> Option<Written> {
    // Something was committed, so a watched connection has named statements.
    if texts.is_empty() {
        return None;
    }
    let mut written = Written::default();
    for text in texts {
        let access = known.access(connection, text);
        let Some(access) = access.filter(|access| !access.schema) else {
            // A changed schema can change what every other text touches.
            known.forget();
            return None;
        };
        written.rows.extend(access.rows.iter().cloned());
        written.updates.extend(access.updates.iter().cloned());
    }
    Some(written)
}
