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
    reads: 0,
    writes: 0,
    journal_writes: 0,
});

pub struct Probe(());

thread_local! {
    static JOURNAL: Cell<bool> = const { Cell::new(false) };
    static LOCAL: Cell<Option<Counts>> = const { Cell::new(None) };
}

/// Bracket only the journal INSERTs on the worker. SQLite calls the
/// trace hook synchronously for their trigger programs as well.
pub(crate) struct JournalScope(bool);
impl JournalScope {
    pub(crate) fn enter() -> Self {
        Self(JOURNAL.replace(true))
    }
}
impl Drop for JournalScope {
    fn drop(&mut self) {
        JOURNAL.set(self.0);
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
    count(&mut counts, sql);
}

fn count(counts: &mut Counts, sql: &str) {
    if sql.starts_with("-- TRIGGER ") {
        counts.triggers += 1;
        return;
    }
    let statement = if let Some(body) = sql.strip_prefix("-- ") {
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
        counts.reads += 1;
    } else {
        counts.writes += 1;
        if JOURNAL.get() {
            counts.journal_writes += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_actual_trigger_counts_only_the_statements_that_execute() {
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
                    reads: 0,
                    writes: 2,
                    journal_writes: 2,
                }
            );
            assert_eq!(probe.take().executed(), 0);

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
        }
    }
}
