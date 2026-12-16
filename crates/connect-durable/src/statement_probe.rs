//! SQLite trace across the real worker and checkpoint connections. Start
//! before opening a single isolated installation. Never retain expanded SQL.
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;

#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
pub struct Counts {
    /// Top-level statements, including control statements.
    pub statements: u64,
    /// Trigger invocations are markers, not statements.
    pub triggers: u64,
    pub bodies: u64,
    pub commits: u64,
    pub controls: u64,
    /// Top-level statement counts exclude trigger markers and bodies.
    pub top_level_reads: u64,
    pub top_level_writes: u64,
    pub reads: u64,
    /// Includes trigger writes. Unexpected statement shapes count against
    /// the write budget until their read-only status is established.
    pub writes: u64,
    pub journal_writes: u64,
}

impl Counts {
    pub fn executed(self) -> u64 {
        self.statements + self.bodies
    }
}

static ACTIVE: AtomicBool = AtomicBool::new(false);
static PROGRESS: AtomicU64 = AtomicU64::new(0);
static COUNTS: Mutex<Counts> = Mutex::new(Counts {
    statements: 0,
    triggers: 0,
    bodies: 0,
    commits: 0,
    controls: 0,
    top_level_reads: 0,
    top_level_writes: 0,
    reads: 0,
    writes: 0,
    journal_writes: 0,
});

/// Completed append scopes, counted separately from phase snapshots. A scope
/// with no traced writes can be refused or uninstrumented. It proves no cost.
#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
pub struct AppendCounts {
    pub observed: u64,
    pub without_writes: u64,
    pub writes: u64,
    pub max_writes: u64,
    pub over_limit: u64,
    /// Scopes that used a legacy destination or the wrong INSERT order.
    pub noncanonical: u64,
    pub fact_inserts: u64,
    pub delivery_inserts: u64,
}

static APPENDS: Mutex<AppendCounts> = Mutex::new(AppendCounts {
    observed: 0,
    without_writes: 0,
    writes: 0,
    max_writes: 0,
    over_limit: 0,
    noncanonical: 0,
    fact_inserts: 0,
    delivery_inserts: 0,
});
static GENERATION: AtomicU64 = AtomicU64::new(0);

pub struct Probe(());

/// Each sample is local to one synchronous append on its actual connection.
/// SQLite's total_changes includes trigger rows and work subsequently rolled
/// back. Commit and rollback controls are counted separately around the job.
#[derive(Debug, Clone, Copy)]
pub struct AppendSample {
    pub sql: Counts,
    pub changed_rows: Option<u64>,
    pub vm_steps: u64,
    pub elapsed: std::time::Duration,
}
static SAMPLES: Mutex<Vec<AppendSample>> = Mutex::new(Vec::new());

// A transition callback can append to the ordinary journal. An append
// scope alone proves neither the destination nor the two-table protocol.
// Recognize only the actual templates. Never retain expanded SQL.
#[derive(Default, Clone, Copy)]
struct Append {
    writes: u64,
    facts: u64,
    deliveries: u64,
    invalid: bool,
    sql: Counts,
    vm_steps: u64,
}

impl Append {
    fn write(mut self, sql: &str) -> Self {
        let insert = sql.trim_start().strip_prefix("INSERT INTO ");
        let table = insert
            .and_then(|s| s.split_once('('))
            .map(|(t, _)| t.trim_end());
        match table {
            Some("durable_journal_facts") => {
                self.invalid |= self.writes != 0;
                self.facts += 1;
            }
            Some("durable_journal_deliveries") => {
                self.invalid |= self.writes != 1 || self.facts != 1;
                self.deliveries += 1;
            }
            _ => self.invalid = true,
        }
        self.writes += 1;
        self
    }
}

thread_local! {
    static JOURNAL: Cell<Option<Append>> = const { Cell::new(None) };
    static LOCAL: Cell<Option<Counts>> = const { Cell::new(None) };
}

/// Nested helpers share the outer append. SQLite invokes all trace callbacks
/// synchronously, so no global lock needs to be held across an INSERT.
pub(crate) struct JournalScope<'a> {
    connection: Option<(&'a rusqlite::Connection, u64)>,
    start: std::time::Instant,
    outer: bool,
    generation: u64,
}
impl<'a> JournalScope<'a> {
    pub(crate) fn on(connection: &'a rusqlite::Connection) -> Self {
        let mut scope = Self::enter();
        if scope.outer && ACTIVE.load(Ordering::Acquire) {
            scope.connection = Some((connection, connection.total_changes()));
        }
        scope
    }

    pub(crate) fn enter() -> Self {
        let outer = JOURNAL.get().is_none();
        if outer {
            JOURNAL.set(Some(Append::default()));
        }
        Self {
            outer,
            start: std::time::Instant::now(),
            connection: None,
            generation: GENERATION.load(Ordering::Acquire),
        }
    }
}
impl Drop for JournalScope<'_> {
    fn drop(&mut self) {
        if !self.outer {
            return;
        }
        let append = JOURNAL.take().unwrap_or_default();
        let writes = append.writes;
        if !ACTIVE.load(Ordering::Acquire) {
            return;
        }
        let mut totals = APPENDS.lock().unwrap_or_else(|e| e.into_inner());
        if self.generation != GENERATION.load(Ordering::Acquire) {
            return;
        }
        let sample = AppendSample {
            sql: append.sql,
            vm_steps: append.vm_steps,
            changed_rows: self.connection.map(|(c, start)| c.total_changes() - start),
            elapsed: self.start.elapsed(),
        };
        SAMPLES
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(sample);
        if writes == 0 {
            totals.without_writes += 1;
        } else {
            totals.observed += 1;
            totals.noncanonical += u64::from(append.invalid || append.facts != 1);
            totals.fact_inserts += append.facts;
            totals.delivery_inserts += append.deliveries;
            totals.writes += writes;
            totals.max_writes = totals.max_writes.max(writes);
            totals.over_limit += u64::from(writes > 2);
        }
    }
}

/// Count a synchronous region on one already-metered writer. No process-wide
/// reset or collection, so unrelated installations and workers can run tests
/// concurrently. The caller independently checks the job's raw trace cost.
pub fn count_here<T>(body: impl FnOnce() -> T) -> (T, Counts) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            LOCAL.set(None);
        }
    }
    assert!(LOCAL.get().is_none(), "nested statement measurement");
    LOCAL.set(Some(Counts::default()));
    let _reset = Reset;
    let value = body();
    (value, LOCAL.get().expect("measurement still active"))
}

impl Probe {
    pub fn start() -> Self {
        let mut counts = COUNTS.lock().unwrap_or_else(|e| e.into_inner());
        assert!(
            !ACTIVE.swap(true, Ordering::AcqRel),
            "one installation per probe"
        );
        let mut appends = APPENDS.lock().unwrap_or_else(|e| e.into_inner());
        GENERATION.fetch_add(1, Ordering::AcqRel);
        *appends = AppendCounts::default();
        SAMPLES.lock().unwrap_or_else(|e| e.into_inner()).clear();
        *counts = Counts::default();
        PROGRESS.store(0, Ordering::Relaxed);
        Self(())
    }

    /// Cumulative period-one SQLite progress across both durable connections.
    /// Counts trigger instructions too. Preparing a complex statement may
    /// add planner callbacks beyond SQLITE_STMTSTATUS_VM_STEP.
    pub fn vm_progress(&self) -> u64 {
        PROGRESS.load(Ordering::Relaxed)
    }

    /// Read completed appends only. An append spanning several phase
    /// snapshots is counted once with all its writes, including trigger SQL.
    pub fn take_appends(&self) -> AppendCounts {
        std::mem::take(&mut *APPENDS.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Drain measurements from the same isolated installation. Read only
    /// after the measured work has finished. No SQL text, IDs or payloads.
    pub fn take_samples(&self) -> Vec<AppendSample> {
        std::mem::take(&mut *SAMPLES.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Close one measured interval and begin the next under the same lock.
    pub fn take(&self) -> Counts {
        std::mem::take(&mut *COUNTS.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        ACTIVE.store(false, Ordering::Release);
    }
}

pub(crate) fn attach(connection: &mut rusqlite::Connection) {
    if ACTIVE.load(Ordering::Acquire) {
        connection.trace(Some(record));
        connection.progress_handler(1, Some(progress));
    }
}

/// The worker meter replaces SQLite's single progress handler when enabled.
pub(crate) fn progress() -> bool {
    if ACTIVE.load(Ordering::Relaxed) {
        PROGRESS.fetch_add(1, Ordering::Relaxed);
        if let Some(mut app) = JOURNAL.get() {
            app.vm_steps += 1;
            JOURNAL.set(Some(app));
        }
    }
    false
}

pub(crate) fn record(sql: &str) {
    if let Some(mut counts) = LOCAL.get() {
        count(&mut counts, sql);
        LOCAL.set(Some(counts));
    }
    if !ACTIVE.load(Ordering::Acquire) {
        return;
    }
    let mut counts = COUNTS.lock().unwrap_or_else(|e| e.into_inner());
    let before = counts.journal_writes;
    count(&mut counts, sql);
    // Only this process-wide trace advances the append counter. A local
    // measurement can run at the same time without counting the SQL twice.
    if let Some(mut app) = JOURNAL.get() {
        count(&mut app.sql, sql);
        if counts.journal_writes != before {
            app = app.write(sql)
        }
        JOURNAL.set(Some(app));
    }
}

fn count(counts: &mut Counts, sql: &str) {
    if sql.starts_with("-- TRIGGER ") {
        counts.triggers += 1;
        return;
    }
    let nested = sql.strip_prefix("-- ");
    let statement = if let Some(body) = nested {
        counts.bodies += 1;
        body
    } else {
        counts.statements += 1;
        sql
    };
    let first = statement
        .trim_start()
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or_default();
    if ["BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE"]
        .iter()
        .any(|word| first.eq_ignore_ascii_case(word))
    {
        counts.controls += 1;
        if first.eq_ignore_ascii_case("commit") || first.eq_ignore_ascii_case("end") {
            counts.commits += 1;
        }
    } else if first.eq_ignore_ascii_case("select") {
        counts.top_level_reads += u64::from(nested.is_none());
        counts.reads += 1;
    } else {
        counts.top_level_writes += u64::from(nested.is_none());
        counts.writes += 1;
        if JOURNAL.get().is_some() {
            counts.journal_writes += 1;
        }
    }
}

#[cfg(test)]
#[path = "../tests/common/append_meter.rs"]
mod append_meter;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_actual_trigger_counts_only_the_statements_that_execute() {
        // Probe aggregates writer activity across threads. Concurrent worker
        // tests would otherwise add their appends to this trigger measurement.
        const ISOLATED: &str = "CONNECT_DURABLE_ISOLATED_TRIGGER_PROBE";
        if std::env::var_os(ISOLATED).is_none() {
            let test = concat!(
                module_path!(),
                "::an_actual_trigger_counts_only_the_statements_that_execute"
            )
            .split_once("::")
            .unwrap()
            .1;
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test, "--test-threads=1"])
                .env(ISOLATED, "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let probe = Probe::start();
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        attach(&mut db);
        db.execute_batch(
            "
            CREATE TABLE items(n);
            CREATE TABLE events(n);
            CREATE TRIGGER positive AFTER INSERT ON items WHEN new.n > 0
            BEGIN INSERT INTO events VALUES(new.n); END;",
        )
        .unwrap();
        assert_eq!(probe.take().statements, 3);
        for metered in [false, true] {
            if metered {
                crate::meter::install(&mut db);
            }
            let (result, local) = count_here(|| {
                let _guard = JournalScope::enter();
                db.execute_batch("BEGIN; INSERT INTO items VALUES(1),(-1); COMMIT;")
            });
            result.unwrap();
            assert_eq!(local.executed(), 4);
            assert_eq!(local.triggers, 2);
            assert_eq!(local.bodies, 1);
            assert_eq!(
                probe.take(),
                Counts {
                    statements: 3,
                    triggers: 2,
                    bodies: 1,
                    commits: 1,
                    controls: 2,
                    top_level_reads: 0,
                    top_level_writes: 1,
                    reads: 0,
                    writes: 2,
                    journal_writes: 2,
                }
            );
            assert_eq!(probe.take().executed(), 0);
            assert_eq!(
                probe.take_appends(),
                AppendCounts {
                    observed: 1,
                    noncanonical: 1,
                    writes: 2,
                    max_writes: 2,
                    ..Default::default()
                }
            );

            // Start after prepare so the progress count is directly comparable
            // with SQLite's exact per-statement status. Exercise both outcomes
            // of the trigger guard and both worker instrumentation modes.
            let mut insert = db.prepare("INSERT INTO items VALUES(?1)").unwrap();
            let mut costs = Vec::new();
            for n in [-1, 1] {
                let before = probe.vm_progress();
                insert.execute([n]).unwrap();
                let steps = probe.vm_progress() - before;
                let exact = insert.reset_status(rusqlite::StatementStatus::VmStep);
                assert_eq!(steps, u64::try_from(exact).unwrap());
                let activity = probe.take();
                assert_eq!(activity.statements, 1);
                assert_eq!(activity.triggers, 1);
                assert_eq!(activity.bodies, u64::from(n > 0));
                assert_eq!(activity.writes, 1 + u64::from(n > 0));
                assert_eq!(activity.journal_writes, 0);
                costs.push(steps);
            }
            assert!(costs[1] > costs[0] && costs[0] > 0);
            // A trigger write and a nested helper straddling a phase reset
            // must still expose a single over-budget append.
            {
                let _first = JournalScope::enter();
                insert.execute([1]).unwrap();
                assert_eq!(probe.take().writes, 2);
                assert_eq!(probe.take_appends(), AppendCounts::default());
                let _nested = JournalScope::enter();
                insert.execute([-1]).unwrap();
            }
            {
                let _second = JournalScope::enter();
                insert.execute([-1]).unwrap();
            }
            drop(JournalScope::enter());
            assert_eq!(
                probe.take_appends(),
                AppendCounts {
                    observed: 2,
                    without_writes: 1,
                    writes: 4,
                    max_writes: 3,
                    over_limit: 1,
                    noncanonical: 2,
                    ..Default::default()
                }
            );
            assert_eq!(probe.take().writes, 2);
            assert_eq!(probe.take_appends(), AppendCounts::default());
        }

        super::append_meter::check_destinations(&db, &probe);
    }
}
