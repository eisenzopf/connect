//! Measurements for one exclusive local pilot process. Start before constructing its Store.
//! The SQLite trace records executed statement kinds only. Expanded SQL and values never leave
//! the callback. Administrative backup/repair databases and the fixture's external inspection
//! connections are outside the runtime Store observation.
use crate::Store;
use arc_swap::ArcSwapOption;
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use serde::Serialize;
use std::{
    cell::Cell,
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Instant,
};

static ACTIVE: ArcSwapOption<Run> = ArcSwapOption::const_empty();
pub use connect_durable::statement_probe;
static REGISTRATION: Mutex<()> = Mutex::new(());

/// The standalone live process runs one test. In a full parallel Store unit suite,
/// serialize the tests that deliberately register a process-wide probe.
#[cfg(test)]
pub(crate) fn exclusive_unit_test() -> std::sync::MutexGuard<'static, ()> {
    static EXCLUSIVE: Mutex<()> = Mutex::new(());
    EXCLUSIVE.lock().unwrap_or_else(|err| err.into_inner())
}
thread_local! {
    // Each synchronous Store closure gets its own exclusive count. Nested calls
    // temporarily replace this slot. No thread-local guard may cross an await.
    static THREAD_SQL: Cell<SqlCounts> = Cell::new(SqlCounts::default());
    static LOCAL: Cell<Option<SqlCounts>> = const { Cell::new(None) };
    static SCOPE: Cell<Option<&'static str>> = const { Cell::new(None) };
    static TAKER: Cell<Option<&'static std::panic::Location<'static>>> = const { Cell::new(None) };
}

#[derive(Clone, Copy)]
enum Kind {
    Select,
    With,
    Dml,
    Transaction,
    Pragma,
    Other,
    Nested,
}

// CAUSAL_PAGE itself starts with "--". Compare the entire read-only
// statement, including comments, without using the truncated display shape.
// profile gives the original SQL. trace expands precisely four text bindings
// (repeated in several predicates) and escapes a quote by doubling it.
fn causal_page_read(mut sql: &str) -> Option<()> {
    let mut template = crate::runtime_sql_indexes::CAUSAL_PAGE.trim();
    if sql == template {
        return Some(());
    }
    let mut bound = [None; 4];
    while let Some((prefix, parameter)) = template.split_once("=?") {
        let index = match *parameter.as_bytes().first()? {
            b'1' => 0,
            b'2' => 1,
            b'3' => 2,
            b'4' => 3,
            _ => return None,
        };
        let literal = sql.strip_prefix(prefix)?.strip_prefix("='")?;
        let mut rest = literal;
        loop {
            let (_, tail) = rest.split_once('\'')?;
            if let Some(next) = tail.strip_prefix('\'') {
                rest = next;
            } else {
                sql = tail;
                break;
            }
        }
        let value = &literal[..literal.len() - sql.len()];
        if bound[index].replace(value).is_some_and(|old| old != value) {
            return None;
        }
        template = &parameter[1..];
    }
    (sql == template).then_some(())
}

impl Kind {
    fn from_sql(sql: &str) -> Self {
        let text = sql.trim_start();
        // sqlite3_trace emits trigger subprograms with a double-hyphen prefix.
        if text.starts_with("--") {
            if causal_page_read(text.trim_end()).is_some() {
                return Self::Select;
            }
            return Self::Nested;
        }
        let end = text.bytes().take_while(u8::is_ascii_alphabetic).count();
        match &text[..end] {
            word if word.eq_ignore_ascii_case("SELECT") => Self::Select,
            word if word.eq_ignore_ascii_case("WITH") => Self::With,
            word if ["INSERT", "UPDATE", "DELETE", "REPLACE"]
                .iter()
                .any(|k| word.eq_ignore_ascii_case(k)) =>
            {
                Self::Dml
            }
            word if ["BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE"]
                .iter()
                .any(|k| word.eq_ignore_ascii_case(k)) =>
            {
                Self::Transaction
            }
            word if word.eq_ignore_ascii_case("PRAGMA") => Self::Pragma,
            _ => Self::Other,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct SqlCounts {
    /// Single atomic counter across all registered runtime connections and tasks.
    /// Use this delta for a strict process-wide zero, including trigger work.
    pub statements: u64,
    pub select: u64,
    pub with_cte: u64,
    pub dml: u64,
    pub transaction: u64,
    pub pragma: u64,
    pub other: u64,
    pub nested: u64,
}

impl SqlCounts {
    pub fn top_level(self) -> u64 {
        self.select + self.with_cte + self.dml + self.transaction + self.pragma + self.other
    }

    fn count(&mut self, kind: Kind) {
        self.statements += 1;
        *match kind {
            Kind::Select => &mut self.select,
            Kind::With => &mut self.with_cte,
            Kind::Dml => &mut self.dml,
            Kind::Transaction => &mut self.transaction,
            Kind::Pragma => &mut self.pragma,
            Kind::Other => &mut self.other,
            Kind::Nested => &mut self.nested,
        } += 1;
    }

    fn combine(self, other: Self, f: impl Fn(u64, u64) -> u64) -> Self {
        Self {
            statements: f(self.statements, other.statements),
            select: f(self.select, other.select),
            with_cte: f(self.with_cte, other.with_cte),
            dml: f(self.dml, other.dml),
            transaction: f(self.transaction, other.transaction),
            pragma: f(self.pragma, other.pragma),
            other: f(self.other, other.other),
            nested: f(self.nested, other.nested),
        }
    }

    pub fn since(self, previous: Self) -> Self {
        self.combine(previous, u64::saturating_sub)
    }
}

#[derive(Default)]
struct Counters {
    total: AtomicU64,
    kinds: [AtomicU64; 7],
}

impl Counters {
    fn count(&self, kind: Kind) {
        self.total.fetch_add(1, Ordering::SeqCst);
        self.kinds[kind as usize].fetch_add(1, Ordering::Relaxed);
    }

    fn read(&self) -> SqlCounts {
        // Each diagnostic category is sampled separately. The total has one
        // linearization point even with simultaneous callbacks on multiple workers.
        let statements = self.total.load(Ordering::SeqCst);
        let [select, with_cte, dml, transaction, pragma, other, nested] =
            self.kinds.each_ref().map(|v| v.load(Ordering::Relaxed));
        SqlCounts {
            statements,
            select,
            with_cte,
            dml,
            transaction,
            pragma,
            other,
            nested,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ScopeCount {
    pub calls: u64,
    pub unwound: u64,
    pub elapsed_us: u64,
    /// Statement executions directly attributed to this scope.
    pub sql: SqlCounts,
    /// All synchronous statement executions on this worker during this scope.
    pub inclusive_sql: SqlCounts,
    /// When each of the first 64 calls started, in ms from the window start.
    pub started_ms: Vec<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Mark {
    pub elapsed_us: u64,
    pub sql: SqlCounts,
    pub hits: u64,
    #[serde(skip)]
    instant: Instant,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub calibrated: bool,
    pub traced_writers: u64,
    pub traced_readers: u64,
    pub connection_read_canaries: u64,
    pub calibration_writer_sql: SqlCounts,
    pub calibration_reader_sql: SqlCounts,
    pub sql: SqlCounts,
    pub unscoped: SqlCounts,
    pub marks: BTreeMap<&'static str, Mark>,
    pub scopes: BTreeMap<&'static str, ScopeCount>,
    /// The most frequent unscoped statement shapes in the measured window.
    /// Literals are replaced by `?` inside the callback; no value is kept.
    pub unscoped_shapes: Vec<(String, u64)>,
    /// The same for every statement, scoped or not.
    pub all_shapes: Vec<(String, u64)>,
    /// Every statement shape of each scope, or of the source line that last
    /// took a connection when there was no scope.
    pub step_shapes: Vec<(String, String, u64)>,
    /// Unscoped statements by the source line that last took a connection on
    /// the thread that ran them.
    pub unscoped_takers: Vec<(String, u64)>,
    /// With CONNECT_SQL_CALLERS set: sampled Connect call paths (function
    /// names only) per unscoped shape, one capture every 256 statements.
    pub unscoped_callers: Vec<(String, String, u64)>,
}

struct Window {
    epoch: Instant,
    base: SqlCounts,
    unscoped_base: SqlCounts,
    marks: BTreeMap<&'static str, Mark>,
    scopes: BTreeMap<&'static str, ScopeCount>,
    calibration: Option<(SqlCounts, SqlCounts)>,
}

#[derive(Default)]
struct Progress {
    ticks: AtomicU64,
    triggers: AtomicU64,
}

struct Run {
    marked: tokio::sync::Notify,
    progress: Option<Arc<Progress>>,
    window: Mutex<Window>,
    sql: Counters,
    unscoped: Counters,
    readers: AtomicU64,
    writers: AtomicU64,
    read_canaries: AtomicU64,
    measuring: AtomicBool,
    shapes: Mutex<BTreeMap<String, u64>>,
    all_shapes: Mutex<BTreeMap<String, u64>>,
    step_shapes: Mutex<BTreeMap<(String, String), u64>>,
    takers: Mutex<BTreeMap<(&'static str, u32), u64>>,
    /// Raw stack captures, resolved to names only when the report is built.
    callers: Option<Mutex<Vec<(String, std::backtrace::Backtrace)>>>,
}

pub struct PilotRun(Arc<Run>);

impl PilotRun {
    pub fn start() -> Self {
        Self::register(None)
    }

    /// Isolated cost run. Use SQLite's trigger-aware trace plus period-one
    /// progress on every Store handle. Ordinary pilots keep their profiler.
    pub fn start_with_progress() -> Self {
        Self::register(Some(Arc::default()))
    }

    /// Cumulative progress callbacks (VM steps plus any preparation work)
    /// and trigger invocations, including calibration until the window reset.
    pub fn vm_progress_and_triggers(&self) -> (u64, u64) {
        let progress = self.0.progress.as_ref().expect("progress pilot");
        (
            progress.ticks.load(Ordering::Relaxed),
            progress.triggers.load(Ordering::Relaxed),
        )
    }

    fn register(progress: Option<Arc<Progress>>) -> Self {
        let _guard = REGISTRATION.lock().expect("pilot registration");
        assert!(
            ACTIVE.load().is_none(),
            "only one pilot may own the current process"
        );
        let run = Arc::new(Run {
            marked: Default::default(),
            progress,
            window: Mutex::new(Window {
                epoch: Instant::now(),
                base: Default::default(),
                unscoped_base: Default::default(),
                marks: BTreeMap::new(),
                scopes: BTreeMap::new(),
                calibration: None,
            }),
            sql: Default::default(),
            unscoped: Default::default(),
            readers: Default::default(),
            writers: Default::default(),
            read_canaries: Default::default(),
            measuring: Default::default(),
            shapes: Default::default(),
            all_shapes: Default::default(),
            step_shapes: Default::default(),
            takers: Default::default(),
            callers: std::env::var_os("CONNECT_SQL_CALLERS").map(|_| Default::default()),
        });
        ACTIVE.store(Some(run.clone()));
        Self(run)
    }

    /// Fixture setup and positive controls are excluded from the measurement, never from the calibration record.
    pub fn reset_after_calibration(&self) {
        let mut w = self.0.window.lock().expect("pilot window");
        assert!(w.calibration.is_some(), "SQL calibration is required");
        assert!(
            !self.0.measuring.swap(true, Ordering::AcqRel),
            "one measured handoff per pilot"
        );
        w.epoch = Instant::now();
        w.base = self.0.sql.read();
        if let Some(progress) = &self.0.progress {
            progress.ticks.store(0, Ordering::Relaxed);
            progress.triggers.store(0, Ordering::Relaxed);
        }
        w.unscoped_base = self.0.unscoped.read();
        w.marks.clear();
        w.scopes.clear();
        self.0.shapes.lock().expect("pilot shapes").clear();
        self.0.all_shapes.lock().expect("pilot shapes").clear();
        self.0.step_shapes.lock().expect("pilot shapes").clear();
        self.0.takers.lock().expect("pilot takers").clear();
        if let Some(callers) = &self.0.callers {
            callers.lock().expect("pilot callers").clear();
        }
    }

    pub fn start_instant(&self) -> Instant {
        self.0.window.lock().expect("pilot window").epoch
    }

    pub fn mark_instant(&self, name: &'static str) -> Option<Instant> {
        self.0
            .window
            .lock()
            .expect("pilot window")
            .marks
            .get(name)
            .map(|m| m.instant)
    }

    pub fn report(&self) -> Report {
        let w = self.0.window.lock().expect("pilot window");
        let (calibration_writer_sql, calibration_reader_sql) = w.calibration.unwrap_or_default();
        Report {
            calibrated: w.calibration.is_some(),
            traced_writers: self.0.writers.load(Ordering::Relaxed),
            traced_readers: self.0.readers.load(Ordering::Relaxed),
            connection_read_canaries: self.0.read_canaries.load(Ordering::Relaxed),
            calibration_writer_sql,
            calibration_reader_sql,
            sql: self.0.sql.read().since(w.base),
            unscoped: self.0.unscoped.read().since(w.unscoped_base),
            marks: w.marks.clone(),
            scopes: w.scopes.clone(),
            unscoped_shapes: {
                let shapes = self.0.shapes.lock().expect("pilot shapes");
                let mut top: Vec<_> = shapes.iter().map(|(k, v)| (k.clone(), *v)).collect();
                top.sort_by(|a, b| b.1.cmp(&a.1));
                top.truncate(40);
                top
            },
            all_shapes: {
                let shapes = self.0.all_shapes.lock().expect("pilot shapes");
                let mut top: Vec<_> = shapes.iter().map(|(k, v)| (k.clone(), *v)).collect();
                top.sort_by(|a, b| b.1.cmp(&a.1));
                top.truncate(80);
                top
            },
            step_shapes: {
                let shapes = self.0.step_shapes.lock().expect("pilot shapes");
                let mut top: Vec<_> = shapes
                    .iter()
                    .map(|((step, shape), n)| (step.clone(), shape.clone(), *n))
                    .collect();
                top.sort_by(|a, b| (&a.0, b.2).cmp(&(&b.0, a.2)));
                top
            },
            unscoped_takers: {
                let takers = self.0.takers.lock().expect("pilot takers");
                let mut top: Vec<_> = takers
                    .iter()
                    .map(|((file, line), n)| (format!("{file}:{line}"), *n))
                    .collect();
                top.sort_by(|a, b| b.1.cmp(&a.1));
                top.truncate(60);
                top
            },
            unscoped_callers: self.0.callers.as_ref().map_or_else(Vec::new, |callers| {
                let callers = callers.lock().expect("pilot callers");
                let mut counts: BTreeMap<(String, String), u64> = BTreeMap::new();
                for (shape, trace) in callers.iter() {
                    *counts
                        .entry((shape.clone(), call_path(&trace.to_string())))
                        .or_default() += 256;
                }
                let mut top: Vec<_> = counts
                    .into_iter()
                    .map(|((shape, path), n)| (shape, path, n))
                    .collect();
                top.sort_by(|a, b| b.2.cmp(&a.2));
                top.truncate(60);
                top
            }),
        }
    }
}

impl Drop for PilotRun {
    fn drop(&mut self) {
        let _guard = REGISTRATION.lock().expect("pilot registration");
        ACTIVE.store(None);
    }
}

pub fn snapshot() -> SqlCounts {
    let active = ACTIVE.load();
    active.as_ref().map_or_else(SqlCounts::default, |run| {
        let w = run.window.lock().expect("pilot window");
        run.sql.read().since(w.base)
    })
}

/// The same for the statements of the calling thread only.
pub(crate) fn thread_snapshot() -> SqlCounts {
    THREAD_SQL.get()
}

/// Preserve the first observation across retries and count later observations separately.
pub fn mark(name: &'static str) {
    let active = ACTIVE.load();
    let Some(run) = active.as_ref() else { return };
    let instant = Instant::now();
    let sql = run.sql.read();
    let mut w = run.window.lock().expect("pilot window");
    let elapsed_us =
        u64::try_from(instant.saturating_duration_since(w.epoch).as_micros()).unwrap_or(u64::MAX);
    let counts = sql.since(w.base);
    let m = w.marks.entry(name).or_insert(Mark {
        elapsed_us,
        sql: counts,
        hits: 0,
        instant,
    });
    if instant < m.instant {
        m.instant = instant;
        m.elapsed_us = elapsed_us;
        m.sql = counts;
    }
    m.hits += 1;
    drop(w);
    run.marked.notify_waiters();
}

struct LocalCount(Option<SqlCounts>);
impl Drop for LocalCount {
    fn drop(&mut self) {
        LOCAL.set(self.0);
    }
}

fn measured<T>(body: impl FnOnce() -> T) -> (T, SqlCounts) {
    let saved = LocalCount(LOCAL.replace(Some(SqlCounts::default())));
    let result = body();
    let sql = LOCAL.get().expect("pilot local counter");
    drop(saved);
    (result, sql)
}

/// Attribute synchronous SQL exclusively to its innermost scope. For async work
/// put this inside each executing synchronous callback or blocking worker.
pub fn scope<T>(name: &'static str, body: impl FnOnce() -> T) -> T {
    let active = ACTIVE.load_full();
    let Some(run) = active else { return body() };
    // Record calls even if the code under observation panics. An early exit cannot
    // leave the report with a fabricated successful zero or leak the TLS scope.
    let _count = NamedScope {
        run,
        name,
        start: Instant::now(),
        initial_sql: THREAD_SQL.get(),
        previous: LOCAL.replace(Some(SqlCounts::default())),
        outer: SCOPE.replace(Some(name)),
    };
    body()
}

/// Remember which source line took a connection on this thread.
pub(crate) fn taken_by(caller: &'static std::panic::Location<'static>) {
    TAKER.set(Some(caller));
}

/// A stable scope name for a source line.
pub fn line_scope(caller: &'static std::panic::Location<'static>) -> &'static str {
    static NAMES: Mutex<BTreeMap<(&'static str, u32), &'static str>> = Mutex::new(BTreeMap::new());
    let mut names = NAMES.lock().expect("pilot names");
    names
        .entry((caller.file(), caller.line()))
        .or_insert_with(|| {
            let file = caller.file().rsplit("/src/").next().unwrap_or_default();
            Box::leak(format!("{file}:{}", caller.line()).into_boxed_str())
        })
}

/// Guard form of [`scope`] for a whole method body: statements run while the
/// guard lives are attributed to `name`. Inactive outside a pilot run.
#[must_use]
pub struct ScopeGuard(#[allow(dead_code)] NamedScope);

pub fn enter(name: &'static str) -> Option<ScopeGuard> {
    let run = ACTIVE.load_full()?;
    Some(ScopeGuard(NamedScope {
        run,
        name,
        start: Instant::now(),
        initial_sql: THREAD_SQL.get(),
        previous: LOCAL.replace(Some(SqlCounts::default())),
        outer: SCOPE.replace(Some(name)),
    }))
}

struct NamedScope {
    run: Arc<Run>,
    name: &'static str,
    start: Instant,
    initial_sql: SqlCounts,
    previous: Option<SqlCounts>,
    outer: Option<&'static str>,
}

impl Drop for NamedScope {
    fn drop(&mut self) {
        SCOPE.set(self.outer);
        let elapsed_us = u64::try_from(self.start.elapsed().as_micros()).unwrap_or(u64::MAX);
        let sql = LOCAL.replace(self.previous).expect("pilot scope");
        let mut w = self.run.window.lock().expect("pilot window");
        if self.start < w.epoch {
            // A preflight callback spanning reset cannot be cleanly attributed to a
            // named interval. Its actual statements remain in the process-wide total.
            return;
        }
        let epoch = w.epoch;
        let count = w.scopes.entry(self.name).or_default();
        count.calls += 1;
        if count.started_ms.len() < 64 {
            let at = self.start.saturating_duration_since(epoch).as_millis();
            count.started_ms.push(u64::try_from(at).unwrap_or(u64::MAX));
        }
        count.unwound += u64::from(std::thread::panicking());
        count.elapsed_us = count.elapsed_us.saturating_add(elapsed_us);
        count.sql = count.sql.combine(sql, u64::saturating_add);
        let inclusive = THREAD_SQL.get().since(self.initial_sql);
        count.inclusive_sql = count.inclusive_sql.combine(inclusive, u64::saturating_add);
    }
}

/// Time SQLite spent in this thread's finished statements (each statement's
/// own profile time, trigger programs and registered functions included).
#[derive(Clone, Copy, Debug, Default)]
pub struct SqlTime {
    pub statements: u64,
    pub total: std::time::Duration,
    pub commits: u64,
    pub commit_time: std::time::Duration,
}
thread_local! {
    static SQL_TIME: std::cell::Cell<SqlTime> = const { std::cell::Cell::new(SqlTime {
        statements: 0,
        total: std::time::Duration::ZERO,
        commits: 0,
        commit_time: std::time::Duration::ZERO,
    }) };
}
/// Reports one finished statement's time; COMMIT/END carry the WAL sync.
pub(crate) fn observe_time(sql: &str, elapsed: std::time::Duration) {
    let word: String = sql
        .trim_start()
        .chars()
        .take(6)
        .collect::<String>()
        .to_ascii_uppercase();
    SQL_TIME.with(|t| {
        let mut now = t.get();
        now.statements += 1;
        now.total += elapsed;
        if word.starts_with("COMMIT") || word.starts_with("END") {
            now.commits += 1;
            now.commit_time += elapsed;
        }
        t.set(now);
    });
}
/// This thread's SQLite time so far.
pub fn sql_time() -> SqlTime {
    SQL_TIME.with(|t| t.get())
}

thread_local! {
    /// Time this thread spent blocked in a Store wait (sleep, timed condvar
    /// wait, channel receive), keyed by the waiting call site.
    static WAITS: std::cell::RefCell<BTreeMap<(&'static str, u32), (u64, std::time::Duration)>> =
        const { std::cell::RefCell::new(BTreeMap::new()) };
}
/// Reports one blocking wait at `site` that lasted `elapsed`.
pub(crate) fn observe_wait(
    site: &'static std::panic::Location<'static>,
    elapsed: std::time::Duration,
) {
    WAITS.with(|waits| {
        let mut waits = waits.borrow_mut();
        let entry = waits.entry((site.file(), site.line())).or_default();
        entry.0 += 1;
        entry.1 += elapsed;
    });
}
/// This thread's blocking waits so far: (file, line) -> (count, total).
pub fn waits() -> BTreeMap<(&'static str, u32), (u64, std::time::Duration)> {
    WAITS.with(|waits| waits.borrow().clone())
}
/// CPU time this thread has consumed (user and system).
#[cfg(all(test, unix))]
pub fn thread_cpu_time() -> std::time::Duration {
    let now = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    std::time::Duration::new(now.tv_sec as u64, now.tv_nsec as u32)
}

pub(crate) fn observe(sql: &str) {
    let active = ACTIVE.load();
    let Some(run) = active.as_ref() else { return };
    let kind = Kind::from_sql(sql);
    if let Some(progress) = &run.progress {
        if sql.starts_with("-- TRIGGER ") {
            progress.triggers.fetch_add(1, Ordering::Relaxed);
        }
    }
    run.sql.count(kind);
    if run.measuring.load(Ordering::Relaxed) {
        let shape = shape(sql);
        let step = match (SCOPE.get(), TAKER.get()) {
            (Some(name), _) => name.to_owned(),
            (None, Some(taker)) => format!("{}:{}", taker.file(), taker.line()),
            _ => "unknown".to_owned(),
        };
        if let Ok(mut shapes) = run.step_shapes.lock() {
            *shapes.entry((step, shape.clone())).or_default() += 1;
        }
        if let Ok(mut shapes) = run.all_shapes.lock() {
            *shapes.entry(shape).or_default() += 1;
        }
    }
    let mut thread_sql = THREAD_SQL.get();
    thread_sql.count(kind);
    THREAD_SQL.set(thread_sql);
    if let Some(mut count) = LOCAL.get() {
        count.count(kind);
        LOCAL.set(Some(count));
    } else {
        run.unscoped.count(kind);
        if run.measuring.load(Ordering::Relaxed) {
            if let (Some(taker), Ok(mut takers)) = (TAKER.get(), run.takers.lock()) {
                *takers.entry((taker.file(), taker.line())).or_default() += 1;
            }
            let shape = shape(sql);
            let seen = run.shapes.lock().ok().map(|mut shapes| {
                let n = shapes.entry(shape.clone()).or_default();
                *n += 1;
                *n
            });
            if let (Some(callers), Some(seen)) = (&run.callers, seen) {
                if seen % 256 == 1 {
                    let trace = std::backtrace::Backtrace::force_capture();
                    if let Ok(mut callers) = callers.lock() {
                        if callers.len() < 4096 {
                            callers.push((shape, trace));
                        }
                    }
                }
            }
        }
    }
}

/// Connect function names on the current stack, innermost first, without the
/// trace machinery itself. Names only: no arguments, values or SQL.
fn call_path(trace: &str) -> String {
    let mut path: Vec<String> = Vec::new();
    for line in trace.lines() {
        let Some((_, name)) = line.trim_start().split_once(": ") else {
            continue;
        };
        if !(name.starts_with("connect_store::") || name.starts_with("connect_service::"))
            || name.contains("native_handoff_pilot_for_test")
        {
            continue;
        }
        // Drop the symbol hash suffix (`::h` and 16 hex digits) only.
        let name = match name.rsplit_once("::h") {
            Some((head, hash))
                if hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit()) =>
            {
                head
            }
            _ => name,
        };
        // Generic closures carry long type lists; keep the item path.
        let name = name.split("::<").next().unwrap_or(name);
        if path.last().map(String::as_str) != Some(name) {
            path.push(name.to_owned());
        }
        if path.len() == 16 {
            break;
        }
    }
    path.join(" < ")
}

/// Statement shape without values: quoted strings, blobs and numbers become
/// `?`, whitespace collapses, and the text is cut to 200 characters.
fn shape(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len().min(256));
    let mut chars = sql.chars().peekable();
    let mut space = false;
    while let Some(c) = chars.next() {
        if out.len() >= 200 {
            break;
        }
        match c {
            '\'' => {
                // A quoted literal, with '' escapes; a blob's X prefix is dropped.
                if out.ends_with('X') || out.ends_with('x') {
                    out.pop();
                }
                while let Some(n) = chars.next() {
                    if n == '\'' {
                        if chars.peek() == Some(&'\'') {
                            chars.next();
                        } else {
                            break;
                        }
                    }
                }
                out.push('?');
                space = false;
            }
            c if c.is_ascii_digit()
                && !out
                    .chars()
                    .last()
                    .is_some_and(|p| p.is_ascii_alphanumeric() || p == '_') =>
            {
                while chars
                    .peek()
                    .is_some_and(|n| n.is_ascii_alphanumeric() || *n == '.')
                {
                    chars.next();
                }
                out.push('?');
                space = false;
            }
            c if c.is_whitespace() => {
                if !space && !out.is_empty() {
                    out.push(' ');
                }
                space = true;
            }
            c => {
                out.push(c);
                space = false;
            }
        }
    }
    out
}

#[cfg(test)]
mod shape_tests {
    #[test]
    fn only_the_complete_causal_read_is_exempt_from_nested_accounting() {
        use super::Kind;
        let query = crate::runtime_sql_indexes::CAUSAL_PAGE;
        let expanded = query
            .replace("=?1", "='a''b'")
            .replace("=?2", "='record'")
            .replace("=?3", "='operation'")
            .replace("=?4", "='room'");
        for text in [query, expanded.as_str()] {
            assert!(matches!(Kind::from_sql(text), Kind::Select));
        }
        for text in [
            format!("-- {expanded}"),
            expanded.replacen("='record'", "='foreign'", 1),
            expanded.replacen("='room'", "='another'", 1),
            expanded.replace("LIMIT 100", "LIMIT 101"),
            format!("{expanded}; DELETE FROM journal"),
            "-- TRIGGER pilot_canary".into(),
            "-- INSERT INTO journal VALUES(1)".into(),
        ] {
            assert!(matches!(Kind::from_sql(&text), Kind::Nested));
        }
        assert!(matches!(
            Kind::from_sql("WITH x AS (SELECT 1) DELETE FROM journal"),
            Kind::With
        ));
    }

    #[test]
    fn values_never_survive_the_shape() {
        assert_eq!(
            super::shape(
                "SELECT a FROM t WHERE id='secret''s' AND n=42 AND b=X'0aff'\n  AND c2=1.5"
            ),
            "SELECT a FROM t WHERE id=? AND n=? AND b=? AND c2=?"
        );
    }
}

/// Keep profiling out of production. SQLite allows only one trace observer.
pub(crate) fn watch(connection: &mut Connection) {
    if let Some(progress) = ACTIVE.load().as_ref().and_then(|run| run.progress.clone()) {
        connection.trace(Some(observe));
        connection.progress_handler(
            1,
            Some(move || {
                progress.ticks.fetch_add(1, Ordering::Relaxed);
                false
            }),
        );
        return;
    }
    connection.profile(Some(|text, elapsed| {
        observe(text);
        observe_time(text, elapsed);
    }));
}

pub(crate) fn attach(mut connection: Connection, reader: bool) -> Result<Connection> {
    watch(&mut connection);
    let active = ACTIVE.load();
    let Some(run) = active.as_ref() else {
        return Ok(connection);
    };
    if reader { &run.readers } else { &run.writers }.fetch_add(1, Ordering::Relaxed);
    // Prove EACH original runtime handle actually invokes its installed hook. Never
    // manufacture database work for a connection opened during the measured move.
    if !run.measuring.load(Ordering::Acquire) {
        let (value, observed) =
            measured(|| connection.query_row("SELECT 1", [], |r| r.get::<_, i64>(0)));
        if value.map_err(|_| Error::storage())? != 1 || observed.select != 1 {
            return Err(Error::storage());
        }
        run.read_canaries.fetch_add(1, Ordering::Relaxed);
    }
    Ok(connection)
}

impl Store {
    /// Exercise the actual Store writer (one TEMP-only insert) and a pooled committed reader.
    pub fn check_native_handoff_pilot_sql_tracing_for_test(&self) -> Result<()> {
        let active = ACTIVE.load();
        let run = active.as_ref().ok_or_else(Error::storage)?;
        if run.measuring.load(Ordering::Acquire) {
            return Err(Error::storage());
        }
        let mut writer = self.connection()?;
        // A future change to the matched template must never hide a write.
        {
            let causal = writer
                .prepare(crate::runtime_sql_indexes::CAUSAL_PAGE)
                .map_err(|_| Error::storage())?;
            if !causal.readonly() || causal.parameter_count() != 4 {
                return Err(Error::storage());
            }
        }
        let (result, writer_sql) = measured(|| -> rusqlite::Result<()> {
            let mut tx = writer.savepoint()?;
            tx.query_row("SELECT 1", [], |r| r.get::<_, i64>(0))?;
            tx.execute_batch("CREATE TEMP TABLE native_handoff_pilot_canary(n INTEGER)")?;
            if run.progress.is_some() {
                tx.execute_batch(
                    "CREATE TEMP TRIGGER pilot_canary AFTER INSERT ON native_handoff_pilot_canary
                     BEGIN SELECT NEW.n; END;",
                )?;
            }
            tx.execute_batch("INSERT INTO native_handoff_pilot_canary VALUES(1)")?;
            tx.rollback()?;
            tx.commit()
        });
        result.map_err(|_| Error::storage())?;
        drop(writer);
        let reader = self.snapshot_reader.take(None)?;
        let (result, reader_sql) =
            measured(|| reader.query_row("SELECT 1", [], |r| r.get::<_, i64>(0)));
        if result.map_err(|_| Error::storage())? != 1
            || writer_sql.select != 1
            || writer_sql.dml != 1
            || writer_sql.transaction < 2
            || (run.progress.is_some() && writer_sql.nested != 2)
            || reader_sql.select != 1
            || reader_sql.statements != 1
        {
            return Err(Error::storage());
        }
        let mut window = run.window.lock().expect("pilot window");
        window.calibration = Some((writer_sql, reader_sql));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn progress_pilot_calibrates_trigger_work_and_counts_a_pooled_reader() {
        let _exclusive = exclusive_unit_test();
        let pilot = PilotRun::start_with_progress();
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("steps.sqlite3"), Default::default())
                .unwrap();
        store
            .check_native_handoff_pilot_sql_tracing_for_test()
            .unwrap();
        let (steps, triggers) = pilot.vm_progress_and_triggers();
        assert!(steps > 0 && triggers > 0);
        let calibration = pilot.report();
        assert_eq!(calibration.calibration_writer_sql.nested, 2);
        assert_eq!(calibration.calibration_reader_sql.select, 1);
        pilot.reset_after_calibration();
        let before = pilot.vm_progress_and_triggers().0;
        std::thread::scope(|threads| {
            threads
                .spawn(|| {
                    let reader = store.snapshot_reader.take(None).unwrap();
                    reader
                        .query_row("SELECT 9", [], |row| row.get::<_, i32>(0))
                        .unwrap()
                })
                .join()
                .unwrap();
        });
        assert!(pilot.vm_progress_and_triggers().0 > before);
        assert!(pilot.report().sql.select > 0);
    }

    #[test]
    fn pilot_trace_counts_real_reader_writer_and_a_separate_worker() {
        let _exclusive = exclusive_unit_test();
        let pilot = PilotRun::start();
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("pilot.sqlite3"), Default::default())
                .unwrap();
        store
            .check_native_handoff_pilot_sql_tracing_for_test()
            .unwrap();
        pilot.reset_after_calibration();
        mark("begin");
        let before = snapshot();
        std::thread::scope(|threads| {
            threads
                .spawn(|| {
                    scope("blocking_worker", || {
                        let reader = store.snapshot_reader.take(None).unwrap();
                        reader
                            .query_row("SELECT 7", [], |row| row.get::<_, i32>(0))
                            .unwrap()
                    })
                })
                .join()
                .unwrap();
        });
        scope("outer_reservation", || {
            scope("nested_journal", || {
                let reader = store.snapshot_reader.take(None).unwrap();
                reader
                    .query_row("SELECT 8", [], |r| r.get::<_, i64>(0))
                    .unwrap();
            });
        });
        let counts = pilot.report();
        assert_eq!(counts.scopes["outer_reservation"].sql.select, 0);
        assert_eq!(counts.scopes["outer_reservation"].inclusive_sql.select, 1);
        assert_eq!(counts.scopes["nested_journal"].sql.select, 1);
        let outside = snapshot();
        assert!(outside.since(before).select >= 1);
        scope("no_sql_here", || mark("published"));
        mark("published");
        let mut closed = false;
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            scope("error_path", || {
                closed = true;
                panic!("test unwinding")
            })
        }));
        assert!(panicked.is_err() && closed);
        let report = pilot.report();
        assert!(report.calibrated);
        assert!(report.traced_readers > 1 && report.traced_writers >= 1);
        assert!(report.connection_read_canaries > 1);
        assert_eq!(report.calibration_writer_sql.dml, 1);
        assert_eq!(report.calibration_reader_sql.select, 1);
        assert_eq!(report.scopes["blocking_worker"].sql.select, 1);
        assert_eq!(report.scopes["no_sql_here"].sql.statements, 0);
        assert_eq!(report.scopes["no_sql_here"].calls, 1);
        assert_eq!(report.scopes["error_path"].unwound, 1);
        assert_eq!(report.marks["published"].hits, 2);
        assert!(pilot.mark_instant("published").unwrap() >= pilot.mark_instant("begin").unwrap());
    }
}

impl PilotRun {
    /// Register first so a mark between lookup and suspension cannot be lost.
    pub async fn wait_for_mark(&self, name: &'static str) -> Instant {
        loop {
            let changed = self.0.marked.notified();
            if let Some(time) = self.mark_instant(name) {
                return time;
            }
            changed.await;
        }
    }
}
