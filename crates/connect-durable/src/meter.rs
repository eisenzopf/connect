//! Statement and VM-step counters for the worker connection. Both come from
//! SQLite's own hooks, not from the writers, so a writer cannot under-report:
//! the trace hook fires for every statement SQLite starts and the progress
//! handler (period 1) for every virtual-machine step. SQLite can also report
//! progress during complex query preparation. Only the worker thread
//! uses the connection, so the counters are thread-local.
use crate::worker::Cost;
use std::cell::Cell;

thread_local! {
    static STATEMENTS: Cell<u64> = const { Cell::new(0) };
    static CONTROL: Cell<u64> = const { Cell::new(0) };
    static STEPS: Cell<u64> = const { Cell::new(0) };
}

fn traced(sql: &str) {
    #[cfg(feature = "test-support")]
    crate::statement_probe::record(sql);
    STATEMENTS.set(STATEMENTS.get() + 1);
    let head = sql.trim_start().as_bytes();
    let control = [
        &b"BEGIN"[..],
        b"COMMIT",
        b"ROLLBACK",
        b"END",
        b"SAVEPOINT",
        b"RELEASE",
    ]
    .iter()
    .any(|word| head.len() >= word.len() && head[..word.len()].eq_ignore_ascii_case(word));
    if control {
        CONTROL.set(CONTROL.get() + 1);
    }
}

pub(crate) fn install(connection: &mut rusqlite::Connection) {
    connection.trace(Some(traced));
    connection.progress_handler(
        1,
        Some(|| {
            STEPS.set(STEPS.get() + 1);
            #[cfg(feature = "test-support")]
            crate::statement_probe::progress();
            false
        }),
    );
}

pub(crate) fn snapshot() -> Cost {
    Cost {
        statements: STATEMENTS.get(),
        control_statements: CONTROL.get(),
        vm_steps: STEPS.get(),
    }
}

pub(crate) fn since(before: Cost) -> Cost {
    let now = snapshot();
    Cost {
        statements: now.statements - before.statements,
        control_statements: now.control_statements - before.control_statements,
        vm_steps: now.vm_steps - before.vm_steps,
    }
}
