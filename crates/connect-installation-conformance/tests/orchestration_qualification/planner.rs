//! Actual planner entry counts indexed by original record, inclusive of worker threads.
use std::{
    collections::BTreeMap,
    sync::{Mutex, OnceLock},
};
use tracing::{
    field::{Field, Visit},
    Event, Subscriber,
};
use tracing_subscriber::{filter::Targets, layer::Context, prelude::*, Layer};

pub(super) struct Planners(Mutex<BTreeMap<String, (u64, u64)>>);
pub(super) fn observe() -> &'static Planners {
    static COUNTERS: OnceLock<Planners> = OnceLock::new();
    let counts = COUNTERS.get_or_init(|| Planners(Mutex::default()));
    static SUBSCRIBER: std::sync::Once = std::sync::Once::new();
    SUBSCRIBER.call_once(|| {
        let events = CounterLayer(counts).with_filter(Targets::new().with_target(
            "connect_store::native_handoff_planner",
            tracing::Level::DEBUG,
        ));
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(events))
            .unwrap();
    });
    counts
}
impl Planners {
    pub(super) fn counts(&self, record: &str) -> (u64, u64) {
        self.0
            .lock()
            .unwrap()
            .get(record)
            .copied()
            .unwrap_or_default()
    }
}
#[derive(Default)]
struct Fields {
    record: String,
    lane: String,
}
impl Visit for Fields {
    fn record_str(&mut self, key: &Field, value: &str) {
        match key.name() {
            "record" => self.record = value.into(),
            "lane" => self.lane = value.into(),
            _ => {}
        }
    }
    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}
struct CounterLayer(&'static Planners);
impl<S: Subscriber> Layer<S> for CounterLayer {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        assert!(
            !fields.record.is_empty(),
            "planner must record its durable original ID"
        );
        let mut counts = self.0 .0.lock().unwrap();
        let pair = counts.entry(fields.record).or_default();
        match fields.lane.as_str() {
            "rust" => pair.0 += 1,
            "sqlite" => pair.1 += 1,
            _ => panic!("unrecognized scene planner {}", fields.lane),
        }
    }
}
