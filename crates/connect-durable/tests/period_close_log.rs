//! The failed-close warning carries the running failure count the
//! `period_close_failures` counter publishes. Its own test binary, because
//! it installs the process-wide tracing subscriber.
mod common;
use common::*;
use connect_durable::*;
use std::sync::{Arc, Mutex};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata};

/// The `failures` field of every failed-close warning, in order.
#[derive(Clone, Default)]
struct Failures(Arc<Mutex<Vec<i64>>>);

struct Fields {
    message: String,
    failures: Option<i64>,
}

impl Visit for Fields {
    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == "failures" {
            self.failures = Some(value);
        }
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "failures" {
            self.failures = i64::try_from(value).ok();
        }
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

impl tracing::Subscriber for Failures {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target().starts_with("connect_durable")
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields {
            message: String::new(),
            failures: None,
        };
        event.record(&mut fields);
        if fields.message.contains("journal period close failed") {
            if let Ok(mut seen) = self.0.lock() {
                seen.push(fields.failures.unwrap_or(i64::MIN));
            }
        }
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

#[tokio::test]
async fn the_failed_close_warning_reports_the_running_failure_count() {
    let failures = Failures::default();
    tracing::subscriber::set_global_default(failures.clone()).expect("the only subscriber");
    let path = db("close-log");
    let durable = Durable::open(
        &path,
        Config {
            period_rows: 20,
            ..metered()
        },
    )
    .expect("open");
    let fx = fixture(&durable).await;
    // The next period's events table already exists, so every close fails.
    rusqlite::Connection::open(&path)
        .expect("side")
        .execute_batch("CREATE TABLE durable_journal_events_p2 (blocker INTEGER)")
        .expect("blocker");
    let append = move |tx: &mut Tx<'_>| {
        tx.append(&event(
            fx,
            EventKind::ConnectionReplaced,
            None,
            &[member(fx)],
        ))
    };
    // 1 event + 1 delivery = 2 rows per append: attempts at 20, 40 and 60.
    for _ in 0..30 {
        durable.write(append).await.expect("writes continue");
    }
    durable
        .periods()
        .await
        .expect("ordered after the last attempt");
    assert_eq!(durable.period_close_failures(), 3);
    let seen = failures.0.lock().expect("log").clone();
    assert_eq!(seen, vec![1, 2, 3], "one warning per attempt, counting up");
}
