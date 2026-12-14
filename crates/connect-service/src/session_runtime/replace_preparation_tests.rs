//! C1 preparation runs on events only. The media fake refuses busy exactly
//! as rvoip does (a control metadata try-lock that is held) and arms the
//! same release wait as the rvoip adapter, so `CoreAvailable` comes from a
//! real lock release, never from a timer.
use super::*;
use crate::session_runtime::replace_participant_control::{
    core_available_on_release, OwnerEventPump,
};
use connect_media::replace::live::{
    ConnectionProjection, NativeMedia, OwnerConnection, OwnerScope, OwnerSnapshot,
    Preparation as LivePreparation, ReplaceContext, Scene, SessionProjection, SourceMedia,
    TargetEndpoint, TargetMedia,
};
use connect_media::replace::preparation::Capture;
use connect_media::replace::{
    Confirmation, ControlError, EndpointSignal, LeaseKind, LiveGenerations, OwnerEvents, Revisions,
    SlotRef,
};
use connect_protocol::connection_control::PreparedConnection;
use connect_protocol::membership::MemberView;
use connect_protocol::provisioning::{EndpointTransport, IdentityKind};
use connect_protocol::session_control::SessionView;
use connect_session_runtime::CutPlan;
use rvoip_core::staged_streams::metadata_release::{self, ReleaseMutex};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const OP: &str = "op-1";
const PHONE: &str = "phone";

fn session() -> SessionProjection {
    let session: SessionView = serde_json::from_value(json!({
        "id": "s", "conversation_id": "c", "state": "active", "media": [],
        "intent": null, "capabilities_offer": null, "codec_preferences": [],
        "is_main": true, "revision": 1, "topology_revision": 1,
        "created_at": 0, "updated_at": 0, "ended_reason": null
    }))
    .expect("session view");
    SessionProjection {
        session,
        actor: MemberView {
            participant_id: "p".into(),
            conversation_id: "c".into(),
            identity_id: "i".into(),
            kind: IdentityKind::Human,
            role: "agent".into(),
            membership_epoch: 9,
            active: true,
            removal_reason: None,
        },
        conversation_revision: 1,
        present: true,
    }
}

fn projection(runtime: &str) -> ConnectionProjection {
    ConnectionProjection {
        session: session(),
        connection: PreparedConnection {
            connection_id: format!("wire-{runtime}"),
            conversation_id: "c".into(),
            session_id: "s".into(),
            participant_id: "p".into(),
            membership_epoch: 9,
            endpoint_id: "e".into(),
            generation: 3,
            revision: 1,
            state: "active".into(),
        },
        runtime_connection_id: runtime.into(),
        device_id: "d".into(),
        endpoint_address: "addr".into(),
        endpoint_transport: EndpointTransport::Quic,
        endpoint_capabilities: vec![],
        accepted_capabilities: json!({}),
        presence_role: "agent".into(),
        offer: json!({}),
        private_consultation: None,
        handoff_preparation: false,
        publication_suspended: false,
    }
}

fn native(runtime: &str) -> NativeMedia {
    NativeMedia {
        target: projection(runtime),
        source: None,
        snapshot_stamp: None,
        packet_epoch: None,
        permits_subscriptions: true,
        expires_at: 100,
    }
}

fn context() -> ReplaceContext {
    ReplaceContext::of(
        &OwnerScope {
            operation_record_id: "rec".into(),
            conversation_id: "c".into(),
            session_id: "s".into(),
            participant_id: "p".into(),
            identity_id: "i".into(),
            membership_epoch: 9,
            role: "agent".into(),
            source: OwnerConnection {
                connection_id: "wire-source".into(),
                runtime_connection_id: "source".into(),
                generation: 2,
            },
            retained: OwnerConnection {
                connection_id: "wire-retained".into(),
                runtime_connection_id: "retained".into(),
                generation: 1,
            },
            candidate_connection_id: None,
        },
        &TargetEndpoint {
            endpoint_id: "e".into(),
            endpoint_revision: 1,
            device_id: "d".into(),
            device_kind: "phone".into(),
            device_platform: "ios".into(),
            transport: EndpointTransport::Quic,
            address: "addr".into(),
            capabilities: vec![],
            secret_ref: None,
            route_owner_id: "owner".into(),
        },
    )
}

fn scene() -> Arc<Scene> {
    Arc::new(Scene {
        media: Arc::new(TargetMedia {
            source: Arc::new(LivePreparation {
                context: context(),
                caller: session(),
                source: SourceMedia::Native(Box::new(native("source"))),
                source_session: session(),
                accepted_capabilities: json!({}),
                retained: native("retained"),
                expires_at: 100,
            }),
            target: projection(PHONE),
            expires_at: 100,
        }),
        existing: BTreeMap::new(),
        current_sources: Default::default(),
        receive: Default::default(),
        supports_native_quic_established_cut: false,
        expires_at: 100,
    })
}

fn slot() -> SlotRef {
    let runtime = connect_session_runtime::Runtime::new(1, 8);
    runtime
        .open(connect_session_runtime::SessionKey {
            tenant: connect_session_runtime::TenantId::new("t1").expect("tenant"),
            session: connect_session_runtime::SessionId::new("s1").expect("session"),
        })
        .expect("slot")
}

/// Owner memory: leases and the live progress the run applied.
#[derive(Default)]
struct Owner {
    leases: Mutex<LiveGenerations>,
    applied: Mutex<Vec<MediaEffect>>,
    reserved: Mutex<u64>,
}

impl PreparationOwner for Owner {
    fn snapshot(&self, original: &str) -> ReplaceLive {
        let mut live = ReplaceLive::assemble(OwnerSnapshot {
            original: original.into(),
            leases: self.leases.lock().expect("leases").snapshot(),
            ..OwnerSnapshot::default()
        });
        live.scene.plain = Some(scene());
        live
    }
    fn now(&self) -> i64 {
        50
    }
    fn apply(&self, effect: MediaEffect) -> Option<u64> {
        assert!(
            !effect.is_durable(),
            "preparation wrote durable: {effect:?}"
        );
        self.applied.lock().expect("applied").push(effect);
        let mut reserved = self.reserved.lock().expect("reserved");
        *reserved += 1;
        Some(*reserved)
    }
    fn preparation_lease(&self, original: &str) -> Result<Lease, LiveRefusal> {
        Ok(self
            .leases
            .lock()
            .expect("leases")
            .issue(LeaseKind::Preparation, original))
    }
}

/// The owner side of the event pump: routes to the running preparation, as
/// the media path's `ReplaceMedia::event` does.
#[derive(Default)]
struct Route(OnceLock<PreparationHandle>, Mutex<Vec<OwnerEvent>>);

impl OwnerEvents for Route {
    fn deliver(&self, _: SlotRef, event: OwnerEvent) {
        self.1.lock().expect("seen").push(event.clone());
        if let Some(run) = self.0.get() {
            run.event(event);
        }
    }
}

/// Core, as far as preparation can tell: its metadata is "busy" while the
/// test holds `metadata`, and a busy refusal arms the adapter's release
/// wait. `start_endpoint` fires the endpoint callbacks when `callbacks` is
/// set (duplex I/O and the decoder report, as rvoip and the readiness
/// handler raise them).
struct Media {
    metadata: Arc<ReleaseMutex<()>>,
    events: OwnerEventPump,
    slot: SlotRef,
    runtime: tokio::runtime::Handle,
    calls: Mutex<Vec<&'static str>>,
    probes: Mutex<Vec<bool>>,
    callbacks: bool,
    called: tokio::sync::mpsc::UnboundedSender<&'static str>,
}

impl Media {
    fn call(&self, method: &'static str) {
        self.calls.lock().expect("calls").push(method);
        let _ = self.called.send(method);
    }
    /// A Core call under the control metadata try-lock.
    fn core<T>(&self, method: &'static str, ok: T) -> Result<T, ControlError> {
        self.call(method);
        let (attempt, refused) = metadata_release::recording(|| self.metadata.try_lock());
        match attempt {
            Ok(_) => Ok(ok),
            Err(_) => {
                core_available_on_release(
                    &self.runtime,
                    self.events.clone(),
                    self.slot,
                    OP.into(),
                    refused,
                    CancellationToken::new(),
                );
                Err(ControlError::MetadataBusy)
            }
        }
    }
    fn signal(&self, signal: EndpointSignal) {
        self.events.send(
            self.slot,
            OwnerEvent::EndpointMedia {
                original: OP.into(),
                connection: PHONE.into(),
                signal,
                on: true,
            },
        );
    }
}

impl ParticipantControl for Media {
    fn prepare(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        unreachable!("not C1")
    }
    fn takeover(&self, _: &str, _: &CutPlan) -> Result<(), LiveRefusal> {
        unreachable!("not C1")
    }
    fn discard(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        unreachable!("not C1")
    }
    fn drain(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        unreachable!("not C1")
    }
    fn retire(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        unreachable!("not C1")
    }
    fn fence(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        unreachable!("not C1")
    }
    fn attach(&self, _: &str, _: &str) -> Result<(), ControlError> {
        self.call("attach");
        Ok(())
    }
    fn plan(&self, _: &str, _: &str) -> Result<Plan, LiveRefusal> {
        self.call("plan");
        Ok(Plan { muted_only: true })
    }
    fn activate(&self, _: &str, _: &str, _: Plan) -> Result<Revisions, ControlError> {
        self.core(
            "activate",
            Revisions {
                by_connection: BTreeMap::from([(PHONE.to_owned(), (3, 4))]),
            },
        )
    }
    fn preroll(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        self.call("preroll");
        Ok(())
    }
    fn observe(&self, _: &str, _: &str) -> Result<Confirmation, ControlError> {
        self.core("observe", Confirmation::NotRequired)
    }
}

impl PreparationMedia for Media {
    fn start_endpoint(&self, _: &str, _: &str) -> Result<(), LiveRefusal> {
        self.call("start_endpoint");
        if self.callbacks {
            self.signal(EndpointSignal::DuplexIo);
            self.signal(EndpointSignal::DecoderObserved);
        }
        Ok(())
    }
    fn probe(&self, _: &str, _: &str, on: bool) {
        self.probes.lock().expect("probes").push(on);
    }
    fn interrupt(&self, _: &str) {}
}

struct Rig {
    media: Arc<Media>,
    owner: Arc<Owner>,
    route: Arc<Route>,
    called: tokio::sync::mpsc::UnboundedReceiver<&'static str>,
    run: tokio::task::JoinHandle<Settled>,
}

fn rig(metadata: Arc<ReleaseMutex<()>>, callbacks: bool) -> Rig {
    registered(metadata, callbacks, Pending::new(slot()))
}

fn registered(metadata: Arc<ReleaseMutex<()>>, callbacks: bool, pending: Pending) -> Rig {
    let route = Arc::new(Route::default());
    let events = OwnerEventPump::start(route.clone());
    let (tx, called) = tokio::sync::mpsc::unbounded_channel();
    let media = Arc::new(Media {
        metadata,
        events,
        slot: slot(),
        runtime: tokio::runtime::Handle::current(),
        calls: Mutex::default(),
        probes: Mutex::default(),
        callbacks,
        called: tx,
    });
    let owner = Arc::new(Owner::default());
    let (handle, run) = pending.start(OP, PHONE, media.clone(), owner.clone());
    route.0.set(handle).ok().expect("one run");
    Rig {
        media,
        owner,
        route,
        called,
        run,
    }
}

impl Rig {
    async fn until(&mut self, method: &'static str) {
        while self.called.recv().await.expect("media call") != method {}
    }
    fn calls(&self) -> Vec<&'static str> {
        self.media.calls.lock().expect("calls").clone()
    }
}

fn proceeded(settled: &Settled) -> bool {
    matches!(
        settled,
        Settled::Proceed {
            activation: Some(Capture::Applied { .. }),
            lease: Some(_),
        }
    )
}

#[tokio::test(start_paused = true)]
async fn cancellation_queued_before_the_worker_starts_prevents_private_attach() {
    let pending = Pending::new(slot());
    pending.events.send(
        pending.slot,
        OwnerEvent::Deadline {
            original: OP.into(),
        },
    );
    let mut rig = registered(Arc::new(ReleaseMutex::new(())), false, pending);
    assert_eq!(
        (&mut rig.run).await.unwrap(),
        Settled::Failed(LiveRefusal::Expired)
    );
    assert!(rig.calls().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_full_callback_queue_cannot_turn_stale_readiness_into_a_switch() {
    let pending = Pending::new(slot());
    for _ in 0..129 {
        pending.events.send(
            pending.slot,
            OwnerEvent::CoreAvailable {
                original: OP.into(),
            },
        );
    }
    let mut rig = registered(Arc::new(ReleaseMutex::new(())), true, pending);
    assert_eq!(
        (&mut rig.run).await.unwrap(),
        Settled::Failed(LiveRefusal::Busy)
    );
    assert!(rig.calls().is_empty());
}

/// Preparation settles from callbacks alone: the clock is paused and
/// auto-advances only to a pending timer, so any timer on the way would
/// move it. It does not move.
#[tokio::test(start_paused = true)]
async fn preparation_settles_from_callbacks_with_no_timer() {
    let started = tokio::time::Instant::now();
    let mut rig = rig(Arc::new(ReleaseMutex::new(())), true);
    let settled = (&mut rig.run).await.expect("run");
    assert!(proceeded(&settled), "{settled:?}");
    assert_eq!(tokio::time::Instant::now(), started, "a timer fired");
    assert_eq!(
        rig.media.calls.lock().expect("calls").clone(),
        [
            "attach",
            "plan",
            "activate",
            "preroll",
            "start_endpoint",
            "observe"
        ]
    );
    // The probe never outlives the preparation.
    assert_eq!(
        rig.media.probes.lock().expect("probes").last(),
        Some(&false)
    );
    let applied = rig.owner.applied.lock().expect("applied").clone();
    assert!(applied.iter().all(|e| !e.is_durable()));
    assert!(applied
        .iter()
        .any(|e| matches!(e, MediaEffect::PreparationSnapshotRegistered { .. })));
}

/// C1b counter-test: a busy Core is not retried on a timer (the old path
/// retried every 20 ms). Nothing happens for a whole second while Core's
/// metadata stays held; the release delivers `CoreAvailable` and only then
/// is the activation planned and run again, once. The same holds for the
/// readiness observation.
#[tokio::test(start_paused = true)]
async fn a_busy_core_waits_for_its_release_never_for_a_timer() {
    let metadata = Arc::new(ReleaseMutex::new(()));
    let held = metadata.lock().expect("hold Core metadata");
    let mut rig = rig(metadata.clone(), false);
    rig.until("activate").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    // An unrelated release must not wake this replacement.
    drop(ReleaseMutex::new(()).lock().unwrap());
    tokio::task::yield_now().await;
    assert_eq!(rig.calls().iter().filter(|m| **m == "activate").count(), 1);
    drop(held);
    rig.until("start_endpoint").await;
    let calls = rig.calls();
    assert_eq!(calls[..3], ["attach", "plan", "activate"]);
    assert_eq!(
        calls[calls.len() - 4..],
        ["plan", "activate", "preroll", "start_endpoint"]
    );
    let available = |r: &Rig| {
        r.route
            .1
            .lock()
            .expect("seen")
            .iter()
            .filter(|e| matches!(e, OwnerEvent::CoreAvailable { .. }))
            .count()
    };
    assert_eq!(available(&rig), 1);

    // Readiness: busy again while the endpoint shows duplex media.
    let held = metadata.lock().expect("hold Core metadata");
    rig.media.signal(EndpointSignal::DuplexIo);
    rig.media.signal(EndpointSignal::DecoderObserved);
    rig.until("observe").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(rig.calls().iter().filter(|m| **m == "observe").count(), 1);
    drop(held);
    let settled = (&mut rig.run).await.expect("run");
    assert!(proceeded(&settled), "{settled:?}");
    assert_eq!(rig.calls().iter().filter(|m| **m == "observe").count(), 2);
    assert_eq!(available(&rig), 2);
}

/// Without the decoder report the duplex wait holds (probe on) and nothing
/// is observed; the owner's deadline ends it `Expired`, with no Core call
/// after it.
#[tokio::test(start_paused = true)]
async fn duplex_without_the_decoder_report_waits_until_the_deadline() {
    let mut rig = rig(Arc::new(ReleaseMutex::new(())), false);
    rig.until("start_endpoint").await;
    rig.media.signal(EndpointSignal::DuplexIo);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!rig.calls().contains(&"observe"));
    rig.media.events.send(
        rig.media.slot,
        OwnerEvent::Deadline {
            original: OP.into(),
        },
    );
    assert_eq!(
        (&mut rig.run).await.expect("run"),
        Settled::Failed(LiveRefusal::Expired)
    );
    assert!(!rig.calls().contains(&"observe"));
    assert_eq!(
        rig.media.probes.lock().expect("probes").first(),
        Some(&true)
    );
    assert_eq!(
        rig.media.probes.lock().expect("probes").last(),
        Some(&false)
    );
}

/// Owner events reach the owner on the pump's task: a callback that sends
/// while the owner is busy returns at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_event_pump_never_blocks_the_sender() {
    struct Busy(std::sync::Mutex<()>, Mutex<usize>);
    impl OwnerEvents for Busy {
        fn deliver(&self, _: SlotRef, _: OwnerEvent) {
            let _held = self.0.lock().expect("owner");
            *self.1.lock().expect("count") += 1;
        }
    }
    let owner = Arc::new(Busy(std::sync::Mutex::new(()), Mutex::new(0)));
    let pump = OwnerEventPump::start(owner.clone());
    let slot = slot();
    let busy = owner.0.lock().expect("owner busy");
    let sender = std::thread::spawn(move || {
        for _ in 0..100 {
            pump.send(
                slot,
                OwnerEvent::CoreAvailable {
                    original: OP.into(),
                },
            );
        }
    });
    sender
        .join()
        .expect("the sender returned while the owner was busy");
    drop(busy);
    while *owner.1.lock().expect("count") < 100 {
        tokio::task::yield_now().await;
    }
}
