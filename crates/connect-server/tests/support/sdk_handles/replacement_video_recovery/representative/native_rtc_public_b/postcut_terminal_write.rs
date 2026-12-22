//! Abort only the issued cut's actual terminal journal append. Physical
//! publication and the next signed status are independently observed.
use super::{movement, OperationState, MIXED};
use rusqlite::Connection;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::time::{timeout_at, Instant};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

pub(super) const TARGET: &str = "connect_durable::movement_terminal_sql";

#[derive(Default)]
struct StatementFailure {
    original: Option<i64>,
    attempt: Option<i64>,
    code: Option<i64>,
}

impl Visit for StatementFailure {
    fn record_i64(&mut self, field: &Field, value: i64) {
        match field.name() {
            "original_seq" => self.original = Some(value),
            "attempt_seq" => self.attempt = Some(value),
            "sqlite_extended_code" => self.code = Some(value),
            _ => {}
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

#[derive(Clone, Default)]
pub(super) struct FailedAppends {
    first: Arc<Mutex<Option<(i64, i64)>>>,
    observed: Arc<Notify>,
}

impl<S: Subscriber> Layer<S> for FailedAppends {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut failure = StatementFailure::default();
        event.record(&mut failure);
        if failure.code == Some(i64::from(rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER)) {
            if let (Some(original), Some(attempt)) = (failure.original, failure.attempt) {
                self.first
                    .lock()
                    .unwrap()
                    .get_or_insert((original, attempt));
                self.observed.notify_one();
            }
        }
    }
}

pub(super) struct AbortOriginalCompletion {
    db: Connection,
    original: i64,
    attempt: i64,
}

impl AbortOriginalCompletion {
    /// Hold the same SQLite writer from before owner projection through
    /// installation. Commit only the trigger, so no terminal INSERT can
    /// race between dropping the writer and arming the fault.
    pub(super) fn install(db: Connection, record: &str, candidate: &str) -> Self {
        assert!(!db.is_autocommit());
        let pending = movement::cut(&db, record, candidate, false);
        let original = pending["original_seq"].as_i64().unwrap();
        let attempt = pending["attempt_seq"].as_i64().unwrap();
        db.execute_batch(&format!(
            "CREATE TRIGGER cos05_abort_original_completion BEFORE INSERT ON durable_journal_facts
             WHEN NEW.subject_kind=12 AND NEW.original_seq={original} AND NEW.attempt_seq={attempt}
                 AND NEW.kind=5 AND NEW.terminal=1
             BEGIN SELECT RAISE(ABORT,'COS-05 original terminal append failure'); END;
             COMMIT"
        ))
        .expect("install the original cut fault before releasing SQLite");
        Self {
            db,
            original,
            attempt,
        }
    }

    pub(super) async fn require_original(&self, failures: &FailedAppends, until: Instant) {
        timeout_at(until, failures.observed.notified())
            .await
            .expect("the actual terminal journal INSERT must fail after Core switched");
        assert_eq!(
            *failures.first.lock().unwrap(),
            Some((self.original, self.attempt))
        );
        // The failed statement is observed inside the writer. Require the
        // writer transaction to have ended before inspecting the ledger.
        self.db
            .busy_timeout(until.saturating_duration_since(Instant::now()))
            .unwrap();
        self.db.execute_batch("BEGIN IMMEDIATE; ROLLBACK").unwrap();
    }

    pub(super) fn failed_projection(
        &self,
        record: &str,
        target: &str,
        state: OperationState,
    ) -> Value {
        assert_eq!(state, OperationState::Committing);
        let pending = projection(&self.db, record, target, state);
        assert_eq!(pending["original_seq"], self.original);
        assert_eq!(pending["attempt_seq"], self.attempt);
        assert_eq!(pending["confirmed"], 0);
        assert_eq!(pending["activated"], 0);
        pending
    }

    pub(super) fn restore(self) {
        self.db
            .execute_batch("DROP TRIGGER cos05_abort_original_completion")
            .expect("restore the ordinary terminal append");
    }
}

impl Drop for AbortOriginalCompletion {
    fn drop(&mut self) {
        let _ = self
            .db
            .execute_batch("DROP TRIGGER IF EXISTS cos05_abort_original_completion");
    }
}

pub(super) fn projection(
    db: &Connection,
    record: &str,
    target: &str,
    state: OperationState,
) -> Value {
    let settled = match state {
        OperationState::Committing => false,
        OperationState::Completed => true,
        _ => panic!("unexpected signed movement status {state:?}"),
    };
    let cut = movement::cut(db, record, target, settled);
    json!({"operation_id":MIXED,"record_id":record,"target":target,"state":state.as_str(),
        "original_seq":cut["original_seq"],"attempt_seq":cut["attempt_seq"],"journal_revision":cut["revision"],
        "effect_id":cut["effect"],"commit_effects":cut["attempts"],"attempts":cut["attempts"],
        "confirmed":cut["confirmed"],"activated":cut["activated"]})
}
