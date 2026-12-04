//! Counts successful Core switches independently of the journal, notices and SDK.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

#[derive(Clone, Default)]
pub(super) struct CorePublications(Arc<Mutex<BTreeMap<String, usize>>>);

impl CorePublications {
    pub(super) fn total(&self) -> usize {
        self.0.lock().unwrap().values().sum()
    }

    pub(super) fn for_record(&self, record: &str) -> usize {
        self.0.lock().unwrap().get(record).copied().unwrap_or(0)
    }
}

impl Visit for CorePublications {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "operation_record" {
            *self.0.lock().unwrap().entry(value.to_owned()).or_default() += 1;
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

impl<S: Subscriber> Layer<S> for CorePublications {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        event.record(&mut self.clone());
    }
}
