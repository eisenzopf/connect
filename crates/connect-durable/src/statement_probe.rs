//! SQLite trace across the real worker and checkpoint connections. Start
//! before opening a single isolated installation. Never retain expanded SQL.
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

#[derive(Debug, Default, Clone, Copy, Eq, PartialEq)]
pub struct Counts {
    /// Top-level statements, including control statements.
    pub statements: u64,
    /// Trigger invocations are markers, not statements.
    pub triggers: u64,
    pub bodies: u64,
    pub commits: u64,
}

impl Counts {
    pub fn executed(self) -> u64 {
        self.statements + self.bodies
    }
}

static ACTIVE: AtomicBool = AtomicBool::new(false);
static COUNTS: Mutex<Counts> = Mutex::new(Counts {
    statements: 0,
    triggers: 0,
    bodies: 0,
    commits: 0,
});

pub struct Probe(());

thread_local! {
    static LOCAL: Cell<Option<Counts>> = const { Cell::new(None) };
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
        Self(())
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
    }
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
    } else if sql.starts_with("-- ") {
        counts.bodies += 1;
    } else {
        counts.statements += 1;
        let first = sql
            .trim_start()
            .split(|c: char| !c.is_ascii_alphabetic())
            .next()
            .unwrap_or_default();
        if first.eq_ignore_ascii_case("commit") || first.eq_ignore_ascii_case("end") {
            counts.commits += 1;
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
            let (result, local) =
                count_here(|| db.execute_batch("BEGIN; INSERT INTO items VALUES(1),(-1); COMMIT;"));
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
                    commits: 1
                }
            );
            assert_eq!(probe.take().executed(), 0);
        }
    }
}
