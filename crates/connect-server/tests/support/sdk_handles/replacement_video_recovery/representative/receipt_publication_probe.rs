//! Counts successful Core switches independently of the journal, notices and SDK.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

#[derive(Clone, Default)]
pub(super) struct CorePublications(Arc<Mutex<BTreeMap<String, Vec<String>>>>);

impl CorePublications {
    pub(super) fn total(&self) -> usize {
        self.0.lock().unwrap().values().map(Vec::len).sum()
    }

    pub(super) fn for_record(&self, record: &str) -> usize {
        self.0.lock().unwrap().get(record).map_or(0, Vec::len)
    }

    pub(super) fn attempt(&self, record: &str) -> String {
        let all = self.0.lock().unwrap();
        let [attempt] = all[record].as_slice() else {
            panic!("expected exactly one physical publication")
        };
        assert!(!attempt.is_empty(), "missing Core attempt identity");
        attempt.clone()
    }
}

#[derive(Default)]
struct Published {
    record: Option<String>,
    attempt: Option<String>,
}

impl Visit for Published {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "operation_record" => self.record = Some(value.into()),
            "attempt_id" => self.attempt = Some(value.into()),
            _ => {}
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

impl<S: Subscriber> Layer<S> for CorePublications {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut published = Published::default();
        event.record(&mut published);
        if let Some(record) = published.record {
            self.0
                .lock()
                .unwrap()
                .entry(record)
                .or_default()
                .push(published.attempt.unwrap_or_default());
        }
    }
}
