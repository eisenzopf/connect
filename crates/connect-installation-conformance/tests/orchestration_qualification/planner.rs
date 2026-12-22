//! Actual planner entry counts indexed by original record, inclusive of worker threads.
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, OnceLock},
};
use tracing::{
    field::{Field, Visit},
    Event, Subscriber,
};
use tracing_subscriber::{filter::Targets, layer::Context, prelude::*, Layer};

#[derive(Clone, Default, Debug)]
pub(super) struct Counts {
    transfer: Option<tokio::sync::watch::Sender<Option<bool>>>,
    pub(super) rust_scenes: u64,
    pub(super) missing_candidate_audio: u64,
    pub(super) duplex_candidates: BTreeSet<String>,
    pub(super) predecessors: BTreeSet<String>,
    pub(super) physical_publications: u64,
    pub(super) offer_custody: Vec<(String, String)>,
    pub(super) sqlite_scenes: u64,
    prepared_begins: u64,
    legacy_begins: u64,
    projected_routes: Vec<u64>,
    legacy_projections: u64,
}
impl Counts {
    pub(super) fn verify_sqlite(&self) {
        assert_eq!(self.rust_scenes, 0, "{self:?}");
        assert!(
            self.sqlite_scenes > 0,
            "SQLite scene counter positive control: {self:?}"
        );
        assert_eq!(
            self.prepared_begins, 1,
            "one committed prepared Begin for the original: {self:?}"
        );
        assert!(
            !self.projected_routes.is_empty(),
            "no committed route projection: {self:?}"
        );
        assert!(
            self.projected_routes.iter().all(|&routes| routes == 6),
            "all six directed routes must be projected in one snapshot: {self:?}"
        );
        assert_eq!(self.legacy_begins, 0, "{self:?}");
        assert_eq!(self.legacy_projections, 0, "{self:?}");
    }
    pub(super) fn verify_rust(&self) {
        assert!(
            self.rust_scenes > 0,
            "original never entered the Rust scene planner: {self:?}"
        );
        assert_eq!(self.sqlite_scenes, 0, "{self:?}");
        assert_eq!(self.prepared_begins, 0, "{self:?}");
        assert_eq!(self.legacy_begins, 0, "{self:?}");
        assert!(self.projected_routes.is_empty(), "{self:?}");
        assert_eq!(self.legacy_projections, 0, "{self:?}");
    }
    pub(super) fn sqlite_receipt(&self) -> serde_json::Value {
        serde_json::json!({"committed_prepared_begins": self.prepared_begins, "committed_legacy_begins": self.legacy_begins,
            "committed_projected_route_counts": self.projected_routes,"committed_legacy_route_selections": self.legacy_projections})
    }
}

pub(super) struct Planners(Mutex<BTreeMap<String, Counts>>);
pub(super) fn observe() -> &'static Planners {
    static COUNTERS: OnceLock<Planners> = OnceLock::new();
    let counts = COUNTERS.get_or_init(|| Planners(Mutex::default()));
    static SUBSCRIBER: std::sync::Once = std::sync::Once::new();
    SUBSCRIBER.call_once(|| {
        let events = CounterLayer(counts).with_filter(
            Targets::new()
                .with_target(
                    "connect_store::native_handoff_planner",
                    tracing::Level::DEBUG,
                )
                .with_target("connect_service::canonical_handoff", tracing::Level::DEBUG)
                .with_target(
                    "connect_service::native_offer_custody",
                    tracing::Level::DEBUG,
                )
                .with_target(
                    "connect_service::canonical_consultation",
                    tracing::Level::DEBUG,
                ),
        );
        // Keep failure-only control diagnostics separate from original-keyed
        // planner counters and from packet-path tracing.
        let mut targets = Targets::new()
            .with_target(
                "connect_service::canonical_consultation",
                tracing::Level::DEBUG,
            )
            .with_target("rvoip_core::replacement_commit", tracing::Level::DEBUG);
        if std::env::var("CONNECT_COS05_TRACE_HANDOFF").as_deref() == Ok("1") {
            // Scope the additional output to control operations. Their stage,
            // original and error distinguish preflight retries from physical custody.
            targets = targets
                .with_target("connect_service::session_runtime", tracing::Level::DEBUG)
                .with_target(
                    "connect_service::canonical_transitions",
                    tracing::Level::DEBUG,
                )
                .with_target("connect_service::peer_authority", tracing::Level::DEBUG)
                .with_target("connect_service::canonical_media", tracing::Level::DEBUG)
                .with_target("connect_store::peer_admission", tracing::Level::DEBUG)
                .with_target("connect_service::operation_delivery", tracing::Level::DEBUG)
                .with_target("connect_service::canonical_handoff", tracing::Level::DEBUG);
        }
        // Keep diagnostic lines with the test that emitted them. A direct
        // stdout write can split libtest's result line in a multi-case run.
        let diagnostics = tracing_subscriber::fmt::layer()
            .with_test_writer()
            .with_ansi(false)
            .with_filter(targets);
        // Native custody ends once per connection. Select only the four lifetime
        // exit events, and print structural fields from those events.
        let native_lifetimes =
            NativeLifetimes.with_filter(tracing_subscriber::filter::filter_fn(|meta| {
                meta.target() == "connect_service::canonical_native"
                    && *meta.level() == tracing::Level::DEBUG
                    && meta.fields().field("connection").is_some()
                    && meta.fields().field("stage").is_none()
            }));
        let store_errors =
            StoreRefusals::default().with_filter(tracing_subscriber::filter::filter_fn(|meta| {
                meta.target() == "connect_service::packet_refusal"
                    && *meta.level() == tracing::Level::DEBUG
                    && ["caller", "code", "detail"]
                        .iter()
                        .all(|name| meta.fields().field(*name).is_some())
            }));
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry()
                .with(events)
                .with(diagnostics)
                .with(native_lifetimes)
                .with(store_errors),
        )
        .unwrap();
        assert!(
            !tracing::enabled!(target: "connect_service::packet_refusal", tracing::Level::DEBUG),
            "fieldless measurement probe would enable per-packet timing"
        );
    });
    counts
}
impl Planners {
    fn transfer(&self, record: &str) -> tokio::sync::watch::Sender<Option<bool>> {
        self.0
            .lock()
            .unwrap()
            .entry(record.to_owned())
            .or_default()
            .transfer
            .get_or_insert_with(|| tokio::sync::watch::channel(None).0)
            .clone()
    }

    // A fast enrollment can finish before the signed completion arrives.
    // Retain the decision for this consultation only, including refusal.
    pub(super) async fn installed(&self, record: &str) -> bool {
        let mut result = self.transfer(record).subscribe();
        let observed = *result.wait_for(Option::is_some).await.unwrap();
        observed.unwrap()
    }

    pub(super) fn counts(&self, record: &str) -> Counts {
        self.0
            .lock()
            .unwrap()
            .get(record)
            .cloned()
            .unwrap_or_default()
    }
}
#[derive(Default)]
struct Fields {
    record: String,
    lane: String,
    routes: Option<u64>,
    phase: String,
    installed: Option<bool>,
    code: String,
    detail: String,
    predecessor: String,
    candidate: String,
    connection: String,
    runtime_connection: String,
}
impl Visit for Fields {
    fn record_str(&mut self, key: &Field, value: &str) {
        match key.name() {
            "record" | "original" => self.record = value.into(),
            "predecessor" => self.predecessor = value.into(),
            "incoming" => self.candidate = value.into(),
            "connection" => self.connection = value.into(),
            "runtime_connection" => self.runtime_connection = value.into(),
            "lane" => self.lane = value.into(),
            "phase" => self.phase = value.into(),
            "code" => self.code = value.into(),
            "detail" => self.detail = value.into(),
            _ => {}
        }
    }
    fn record_bool(&mut self, key: &Field, value: bool) {
        if key.name() == "installed" {
            self.installed = Some(value);
        }
    }
    fn record_u64(&mut self, key: &Field, value: u64) {
        if key.name() == "routes" {
            self.routes = Some(value);
        }
    }
    fn record_debug(&mut self, key: &Field, value: &dyn std::fmt::Debug) {
        if matches!(
            key.name(),
            "record"
                | "original"
                | "predecessor"
                | "phase"
                | "code"
                | "detail"
                | "incoming"
                | "connection"
                | "runtime_connection"
        ) {
            self.record_str(key, &format!("{value:?}"));
        }
    }
}
struct CounterLayer(&'static Planners);
impl<S: Subscriber> Layer<S> for CounterLayer {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        if event.metadata().target() == "connect_service::native_offer_custody" {
            self.0
                 .0
                .lock()
                .unwrap()
                .entry(fields.record)
                .or_default()
                .offer_custody
                .push((fields.connection, fields.runtime_connection));
            return;
        }
        if event.metadata().target() == "connect_service::canonical_consultation" {
            if fields.phase == "session-owner-transfer" {
                self.0
                    .transfer(&fields.record)
                    .send_replace(fields.installed);
            } else if fields.phase == "plan-after-handoff" {
                assert!(!fields.record.is_empty() && !fields.predecessor.is_empty());
                self.0
                     .0
                    .lock()
                    .unwrap()
                    .entry(fields.record)
                    .or_default()
                    .predecessors
                    .insert(fields.predecessor);
            }
            return;
        }
        if event.metadata().target() == "connect_service::canonical_handoff" {
            super::successive_reserved_stale::observed(&fields.record, &fields.phase);
            if fields.phase == "physical-published-pending-ledger" {
                self.0
                     .0
                    .lock()
                    .unwrap()
                    .entry(fields.record.clone())
                    .or_default()
                    .physical_publications += 1;
            }
            if matches!(
                fields.phase.as_str(),
                "physical-published-pending-ledger" | "applied-recorded-pending-completion"
            ) {
                super::successive_interruption::publication_observed(&fields.record, &fields.phase);
            }
            if fields.phase == "candidate-duplex-confirmed" {
                assert!(!fields.candidate.is_empty() && !fields.record.is_empty());
                self.0
                     .0
                    .lock()
                    .unwrap()
                    .entry(fields.record)
                    .or_default()
                    .duplex_candidates
                    .insert(fields.candidate);
                return;
            }
            if fields.phase == "core-cold-plan"
                && fields.code == "not-ready"
                && fields.detail == "Incoming native audio is not ready for handoff"
            {
                self.0
                     .0
                    .lock()
                    .unwrap()
                    .entry(fields.record)
                    .or_default()
                    .missing_candidate_audio += 1;
            }
            return;
        }
        assert!(
            !fields.record.is_empty(),
            "planner must record its durable original ID"
        );
        let mut counts = self.0 .0.lock().unwrap();
        let original = counts.entry(fields.record).or_default();
        match fields.lane.as_str() {
            "rust" => original.rust_scenes += 1,
            "sqlite" => original.sqlite_scenes += 1,
            "sqlite_prepared_begin" => original.prepared_begins += 1,
            "sqlite_legacy_begin" => original.legacy_begins += 1,
            "sqlite_projected_routes" => original.projected_routes.push(
                fields
                    .routes
                    .expect("committed projection reports its route count"),
            ),
            "sqlite_legacy_routes" => original.legacy_projections += 1,
            _ => panic!("unrecognized handoff planner lane {}", fields.lane),
        }
    }
}

// Report the source location and stable protocol code once per pair. This
// deliberately excludes the free-form detail field from the diagnostic log.
#[derive(Default)]
struct StoreRefusals(Mutex<BTreeSet<(String, String)>>);
#[derive(Default)]
struct StoreErrorFields {
    caller: String,
    code: String,
}
impl Visit for StoreErrorFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "caller" => self.caller = format!("{value:?}"),
            "code" => self.code = format!("{value:?}"),
            _ => (),
        }
    }
}
impl<S: Subscriber> Layer<S> for StoreRefusals {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = StoreErrorFields::default();
        event.record(&mut fields);
        if self
            .0
            .lock()
            .unwrap()
            .insert((fields.caller.clone(), fields.code.clone()))
        {
            eprintln!(
                "store-authority-refusal caller={} code={}",
                fields.caller, fields.code
            );
        }
    }
}

fn closed_physical_routes() -> &'static Mutex<BTreeSet<String>> {
    static CLOSED: OnceLock<Mutex<BTreeSet<String>>> = OnceLock::new();
    CLOSED.get_or_init(Mutex::default)
}

pub(super) fn observed_physical_close(connection: &str) -> bool {
    closed_physical_routes()
        .lock()
        .unwrap()
        .contains(connection)
}

struct NativeLifetimes;

#[derive(Default)]
struct NativeLifetimeFields(BTreeMap<&'static str, String>);

impl Visit for NativeLifetimeFields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if matches!(
            field.name(),
            "message" | "connection" | "stopped" | "physical_closed" | "route_live" | "code"
        ) {
            self.0.insert(field.name(), format!("{value:?}"));
        }
    }
}

impl<S: Subscriber> Layer<S> for NativeLifetimes {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = NativeLifetimeFields::default();
        event.record(&mut fields);
        if fields
            .0
            .get("physical_closed")
            .is_some_and(|closed| closed == "true")
            && fields
                .0
                .get("stopped")
                .is_some_and(|stopped| stopped == "false")
        {
            let connection = fields
                .0
                .get("connection")
                .expect("physical close has a connection");
            closed_physical_routes()
                .lock()
                .unwrap()
                .insert(connection.clone());
            super::successive_reserved_stale::observed(
                connection,
                super::successive_reserved_stale::PHYSICAL_CLOSED,
            );
        }
        eprintln!("native-custodian-lifetime {}", serde_json::json!(fields.0));
    }
}
