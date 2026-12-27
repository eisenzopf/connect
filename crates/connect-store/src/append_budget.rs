//! Measure one Store operation on its owning connection. Never retain SQL
//! bindings. The progress interval is one SQLite VM instruction.
use crate::Store;
use std::{cell::Cell, time::Instant};
#[derive(Copy, Clone, Default, Debug)]
pub(crate) struct Cost {
    controls: u64,
    pub(crate) reads: u64,
    triggers: u64,
    bodies: u64,
    facts: u64,
    deliveries: u64,
    pub(crate) other: u64,
    steps: u64,
}
thread_local! {
    pub(crate) static COUNTS: Cell<Cost> = Cell::new(Cost::default());
}

// The public connection projection checks the private content floor before
// granting media. A recursive CTE is not necessarily read-only, so recognize
// only the exact ancestor lookup for this fixture, including the outer SELECT.
fn ancestry_read(text: &str) -> bool {
    const START: &str = "WITH /*completed replacements only*/ RECURSIVE ancestry(id) AS (SELECT ";
    const END: &str = concat!(
        " UNION SELECT o.connection_id FROM ancestry a JOIN native_replacements n ",
        "ON n.candidate_connection_id=a.id JOIN private_execution_operations o ",
        "ON o.record_id=n.operation_record_id WHERE o.connection_id IS NOT NULL) ",
        "SELECT EXISTS(SELECT 1 FROM ancestry a JOIN native_private_content_floors f ON f.connection_id=a.id)"
    );
    matches!(
        text.strip_prefix(START).and_then(|s| s.strip_suffix(END)),
        Some("'connection-native'" | "?1")
    )
}

pub(crate) fn trace(text: &str) {
    let text = text.trim_start();
    let mut cost = COUNTS.get();
    if text.starts_with("-- TRIGGER ") {
        cost.triggers += 1;
    } else if text.starts_with("--") {
        cost.bodies += 1;
    } else if text.starts_with("INSERT INTO durable_journal_facts ") && cost.deliveries == 0 {
        cost.facts += 1;
    } else if text.starts_with("INSERT INTO durable_journal_deliveries(") && cost.facts == 1 {
        cost.deliveries += 1;
    } else {
        match text
            .split_ascii_whitespace()
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase()
            .as_str()
        {
            "SELECT" => cost.reads += 1,
            "WITH" if ancestry_read(text) => cost.reads += 1,
            "BEGIN" | "COMMIT" | "ROLLBACK" | "SAVEPOINT" | "RELEASE" | "END" => cost.controls += 1,
            _ => cost.other += 1,
        }
    }
    COUNTS.set(cost);
}

pub(crate) fn measure<T>(
    store: &Store,
    label: &str,
    expected: (u64, u64),
    apply: impl FnOnce() -> T,
) -> T {
    measure_cost(store, label, expected, apply).0
}

/// As `measure`, and return the counted cost so a caller can bound reads.
pub(crate) fn measure_cost<T>(
    store: &Store,
    label: &str,
    expected: (u64, u64),
    apply: impl FnOnce() -> T,
) -> (T, Cost) {
    assert!(matches!(expected, (0, 0) | (1, 0) | (1, 1)));
    let base = {
        let mut c = store.connection().unwrap();
        c.trace(Some(trace));
        c.progress_handler(
            1,
            Some(|| {
                let mut cost = COUNTS.get();
                cost.steps += 1;
                COUNTS.set(cost);
                false
            }),
        );
        c.total_changes()
    };
    COUNTS.set(Cost::default());
    let start = Instant::now();
    let value = apply();
    let elapsed = start.elapsed();
    let mut c = store.connection().unwrap();
    c.trace(None);
    c.progress_handler(0, None::<fn() -> bool>);
    let cost = COUNTS.take();
    let rows = c.total_changes() - base;
    eprintln!("{label} {cost:?} changed_rows={rows} elapsed={elapsed:?}");
    assert_eq!(
        (cost.triggers, cost.bodies, cost.other),
        (0, 0, 0),
        "{label}: {cost:?}"
    );
    assert_eq!((cost.facts, cost.deliveries), expected, "{label}: {cost:?}");
    // total_changes includes the actual work in a subsequently aborted turn.
    if expected.0 > 0 {
        assert!(rows >= expected.0 + expected.1 && cost.steps > 0 && cost.controls >= 2);
    } else {
        assert_eq!(rows, 0);
    }
    (value, cost)
}
