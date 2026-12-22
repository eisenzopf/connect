//! CO-R043: records each Core old receive-only drain end, independently of the
//! SDK, the journal and the receipt custody that produced the takeover.
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

pub(super) const TARGET: &str = "rvoip_core::receive_drain";

#[derive(Clone, Default)]
pub(super) struct DrainEnds(Arc<Mutex<Vec<Value>>>, Arc<tokio::sync::Notify>);

impl DrainEnds {
    pub(super) async fn ended(&self) {
        if self.0.lock().unwrap().is_empty() {
            self.1.notified().await;
        }
    }
    pub(super) fn ends(&self) -> Vec<Value> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Default)]
struct Fields(serde_json::Map<String, Value>);

impl Visit for Fields {
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().into(), json!(format!("{value:?}")));
    }
}

impl<S: Subscriber> Layer<S> for DrainEnds {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        if fields.0.contains_key("end") {
            self.0.lock().unwrap().push(Value::Object(fields.0));
            self.1.notify_one();
        }
    }
}
