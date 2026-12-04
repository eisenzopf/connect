//! A real failed UPDATE on the original operation after Core published the cut.
use rusqlite::Connection;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

pub(super) const TARGET: &str = "connect_store::replacement_terminal_sql";

#[derive(Default)]
struct StatementFailure {
    record: Option<String>,
    code: Option<i64>,
}

impl Visit for StatementFailure {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "operation_record" {
            self.record = Some(value.to_owned());
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == "sqlite_extended_code" {
            self.code = Some(value);
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

#[derive(Clone, Default)]
pub(super) struct FailedUpdates {
    first: Arc<Mutex<Option<String>>>,
    observed: Arc<Notify>,
}

impl<S: Subscriber> Layer<S> for FailedUpdates {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut failure = StatementFailure::default();
        event.record(&mut failure);
        if failure.code == Some(i64::from(rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER)) {
            if let Some(record) = failure.record {
                self.first.lock().unwrap().get_or_insert(record);
                self.observed.notify_one();
            }
        }
    }
}

impl FailedUpdates {
    pub(super) async fn require_original(&self, record: &str, until: Instant) {
        timeout_at(until, self.observed.notified())
            .await
            .expect("ordinary terminal UPDATE must really fail at SQLite after Core switched");
        assert_eq!(self.first.lock().unwrap().as_deref(), Some(record));
    }
}

pub(super) struct AbortOriginalCompletion {
    db: Connection,
}

impl AbortOriginalCompletion {
    pub(super) fn install(path: &Path, record: &str, until: Instant) -> rusqlite::Result<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(until.saturating_duration_since(Instant::now()))?;
        let literal: String = db.query_row("SELECT quote(?1)", [record], |row| row.get(0))?;
        db.execute_batch(&format!(
            "CREATE TRIGGER cos05_abort_original_completion BEFORE UPDATE OF state ON operations
             WHEN NEW.record_id={literal} AND NEW.state='completed'
             BEGIN SELECT RAISE(ABORT,'COS-05 original terminal write failure'); END"
        ))?;
        Ok(Self { db })
    }

    pub(super) fn failed_projection(&self, record: &str, target: &str) -> Value {
        let state = projection(&self.db, record, target);
        assert_eq!(state["state"], "preparing");
        assert_eq!(state["activated"], 0);
        state
    }

    pub(super) fn restore(self) {
        self.db
            .execute_batch("DROP TRIGGER cos05_abort_original_completion")
            .expect("restore the ordinary terminal write");
    }
}

impl Drop for AbortOriginalCompletion {
    fn drop(&mut self) {
        let _ = self
            .db
            .execute_batch("DROP TRIGGER IF EXISTS cos05_abort_original_completion");
    }
}

pub(super) fn projection(db: &Connection, record: &str, target: &str) -> Value {
    let (operation, state, candidate, effect, effects, attempts, confirmed, activated):
        (String, String, String, String, i64, i64, i64, i64) = db.query_row(
        "SELECT o.operation_id,o.state,n.candidate_connection_id,e.id,
            (SELECT count(*) FROM operation_effects WHERE operation_record_id=o.record_id AND provider='native-replacement-commit'),
            e.attempt,e.state='confirmed',
            (SELECT count(*) FROM native_replacement_public_video_phases WHERE operation_record_id=o.record_id AND phase='activated')
         FROM operations o JOIN native_replacements n ON n.operation_record_id=o.record_id
         JOIN operation_effects e ON e.operation_record_id=o.record_id AND e.provider='native-replacement-commit'
         WHERE o.record_id=?1",
        [record], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?)),
    ).unwrap();
    assert_eq!(operation, super::MIXED);
    assert_eq!(candidate, target);
    assert_eq!((effects, attempts, confirmed), (1, 1, 1));
    json!({"operation_id":operation,"record_id":record,"target":candidate,"state":state,
        "effect_id":effect,"commit_effects":effects,"attempts":attempts,"confirmed":confirmed,"activated":activated})
}
