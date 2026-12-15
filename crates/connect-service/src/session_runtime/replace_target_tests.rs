//! E-b: the target path through C3 and the runtime Replacer, owner memory
//! only. One counter-test per adapter obligation B1–B5, the real endpoint
//! bind filling the context, and no write on the target path.
use super::*;
use crate::session_runtime::durable_sink::{MemorySink, Writes};
use connect_media::replace::control::FakeParticipantControl;
use connect_media::replace::target::{Direction as Dir, Medium};
use connect_session_runtime::{Direction, Edge, SessionId, SessionKey, TenantId, TrackId};
use std::time::Duration;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

fn c(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}
fn p(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
fn audio(direction: Direction) -> TrackKey {
    TrackKey {
        track: TrackId::new("audio").unwrap(),
        direction,
    }
}

/// Prepares every replace at once and wakes the test on prepare and cut
/// (no polling).
#[derive(Default)]
struct Media {
    prepared: Notify,
    cut: Notify,
}
impl ReplaceMedia for Media {
    fn media(&self, _: SlotRef, effect: Effect, _: &ReplaceLive) -> Vec<MediaEffect> {
        match effect {
            Effect::Prepare { original, .. } => {
                self.prepared.notify_one();
                vec![MediaEffect::Prepared {
                    original: original.as_str().into(),
                }]
            }
            _ => Vec::new(),
        }
    }
    fn cut(&self, _: SlotRef, _: CutPlan, _: &ReplaceLive) -> Vec<MediaEffect> {
        self.cut.notify_one();
        Vec::new()
    }
    fn notice(&self, _: SlotRef, _: Effect, _: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
    fn event(&self, _: SlotRef, _: OwnerEvent, _: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
}

struct Always;
impl FreshAuthority for Always {
    fn still_authorized(&self, _: &str) -> bool {
        true
    }
}

struct Rig {
    replacer: Replacer<MemorySink, Media>,
    carriers: Arc<ReplaceCarriers<MemorySink, Media>>,
    sink: Arc<MemorySink>,
    media: Arc<Media>,
    slot: SlotRef,
    stop: CancellationToken,
    original: OriginalId,
}

const KEYS: DurableKeys = DurableKeys {
    tenant: 3,
    principal: 5,
};
const QUIC: Physical = Physical {
    id: 7,
    transport: PhysicalTransport::Quic,
    native_media: true,
};
const NONCE: &str = "n-1";

fn now() -> i64 {
    i64::try_from(wall_ms().unwrap() / 1000).unwrap()
}

async fn woken(notify: &Notify, what: &str) {
    tokio::time::timeout(Duration::from_secs(5), notify.notified())
        .await
        .unwrap_or_else(|_| panic!("timed out: {what}"));
}

/// An accepted, prepared replace of alice's laptop by `phone`, with bob
/// retained, every value from the owner and admission.
async fn rig() -> Rig {
    use connect_protocol::transitions::{TransitionIntent, TransitionRequest};
    let sink = Arc::new(MemorySink::default());
    let media = Arc::new(Media::default());
    let budget = Budget {
        limit: 1_000,
        consumed: 0,
        other: 0,
    };
    let carriers = ReplaceCarriers::new(
        sink.clone(),
        media.clone(),
        Arc::new(Always),
        Arc::new(FixedBudgets {
            journal: budget,
            receipts: budget,
        }),
        tokio::runtime::Handle::current(),
    );
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, carriers.clone(), stop.clone());
    let replacer = Replacer::new(owner.clone(), carriers.clone());
    let key = SessionKey {
        tenant: TenantId::new("tnt").unwrap(),
        session: SessionId::new("ses").unwrap(),
    };
    let slot = owner
        .project_attach(key.clone(), c("laptop"), p("alice"), 1, "cnv", 1)
        .unwrap();
    assert_eq!(
        owner
            .project_attach(key, c("bob"), p("bob"), 1, "cnv", 1)
            .unwrap(),
        slot
    );
    owner
        .turn(slot, |s| {
            for (a, b) in [("laptop", "bob"), ("bob", "laptop")] {
                s.subscribe(Edge {
                    source: c(a),
                    receiver: c(b),
                    track: TrackId::new("audio").unwrap(),
                })
                .unwrap();
            }
            ((), Vec::new())
        })
        .unwrap();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", slot, "cnv");
    owner.project_role(c("laptop"), "speaker");
    owner.project_role(c("bob"), "speaker");
    let operation = "op-target";
    let grant = ReplaceGrant {
        engagement: connect_session_runtime::SessionEngagement::Active,
        session: crate::session_runtime::session_key(Some("tnt"), "ses").unwrap(),
        tenant: "tnt".to_owned(),
        credential: "cred".into(),
        identity: "idn-alice".into(),
        may_replace: true,
        participant_identity: "idn-alice".into(),
        target_identity: "idn-alice".into(),
        revocable_elsewhere: false,
        keys: KEYS,
        credential_expires_at: Some(i64::MAX),
    };
    let submit = ReplaceSubmit {
        key: OperationKey {
            tenant: "tnt".into(),
            owner: "idn-alice".into(),
            operation: operation.into(),
            keys: KEYS,
        },
        digest: "digest".into(),
        conversation: "cnv".into(),
        conversation_k: 7,
        authority: None,
        session: "ses".into(),
        participant: p("alice"),
        old: c("laptop"),
        new: c("phone"),
        required: vec![audio(Direction::Receive), audio(Direction::Send)],
        within: 60_000,
        recipients: vec!["idn-alice".into()],
        named: crate::session_runtime::replace_submit::Named {
            expected_revision: Some(1),
            ..Default::default()
        },
        scope: ReplaceScope {
            native: None,
            telephone: None,
            request: Some(TransitionRequest {
                operation_id: operation.into(),
                conversation_id: "cnv".into(),
                session_id: "ses".into(),
                connection_id: Some("conn-laptop".into()),
                expected_revision: 1,
                expires_at: 1_900_000_000,
                intent: TransitionIntent::Replace {
                    endpoint_id: Some("end-phone".into()),
                    candidate_connid: None,
                    retained_connid: "conn-bob".into(),
                    video: None,
                },
                payload_extensions: Default::default(),
            }),
            retained: Some(c("bob")),
            candidate: None,
        },
    };
    replacer.submit(slot, &grant, submit).unwrap();
    let original = crate::session_runtime::durable_sink::replacement_id(
        KEYS.tenant,
        KEYS.principal,
        operation,
    )
    .unwrap();
    replacer.accepted(slot, &original).await.unwrap();
    woken(&media.prepared, "prepare").await;
    Rig {
        replacer,
        carriers,
        sink,
        media,
        slot,
        stop,
        original,
    }
}

fn endpoint() -> TargetEndpoint {
    TargetEndpoint {
        endpoint_id: "end-phone".into(),
        endpoint_revision: 4,
        device_id: "dev-phone".into(),
        device_kind: "phone".into(),
        device_platform: "ios".into(),
        transport: connect_protocol::provisioning::EndpointTransport::Quic,
        address: "quic://phone".into(),
        capabilities: vec!["audio".into()],
        secret_ref: None,
        route_owner_id: "idn-alice".into(),
    }
}

/// The provisioned endpoints (boundary entry 12), by ID.
struct Provisioned(Vec<(String, String, TargetEndpoint)>);
impl TargetEndpoints for Provisioned {
    fn endpoint(&self, id: &str) -> Option<(String, TargetEndpoint)> {
        self.0
            .iter()
            .find(|(endpoint, _, _)| endpoint == id)
            .map(|(_, owner, e)| (owner.clone(), e.clone()))
    }
}

fn provisioned() -> Provisioned {
    Provisioned(vec![("end-phone".into(), "idn-alice".into(), endpoint())])
}

fn view() -> TargetView {
    TargetView {
        session: SessionView {
            id: "ses".into(),
            conversation_id: "cnv".into(),
            state: "active".into(),
            media: vec!["audio".into()],
            intent: None,
            capabilities_offer: None,
            codec_preferences: Vec::new(),
            is_main: true,
            revision: 1,
            topology_revision: 1,
            created_at: 1,
            updated_at: 1,
            ended_reason: None,
        },
        conversation_revision: 1,
        connection: PreparedConnection {
            connection_id: "conn-phone".into(),
            conversation_id: "cnv".into(),
            session_id: "ses".into(),
            participant_id: "alice".into(),
            membership_epoch: 1,
            endpoint_id: "end-phone".into(),
            generation: 1,
            revision: 1,
            state: "active".into(),
        },
        accepted_capabilities: serde_json::json!({}),
        kind: IdentityKind::Human,
    }
}

fn intent(op: &str) -> OfferIntent {
    OfferIntent {
        operation_id: op.into(),
        conversation_id: "cnv".into(),
        session_id: "ses".into(),
        connection_id: "conn-phone".into(),
        by_participant: None,
        expected_revision: Some(1),
        offer: serde_json::json!({"substrate": "quic"}),
    }
}

fn arrival(r: &Rig, op: &str) -> TargetArrival {
    TargetArrival {
        original: r.original.clone(),
        intent: intent(op),
        principal: "idn-alice".into(),
        device: "dev-phone".into(),
        physical: QUIC,
        physical_valid: true,
        webrtc: None,
        webrtc_host: false,
        now: now(),
    }
}

const LIVE: Observed = Observed {
    replacement_live: true,
    same_credential: true,
};

fn plan() -> GatePlan {
    GatePlan {
        streams: vec![Stream {
            medium: Medium::Audio,
            direction: Dir::Both,
            logical_id: "a1".into(),
        }],
        mapped: None,
        counted_video_required: false,
        nonce: NONCE.into(),
    }
}

fn allocate(r: &Rig) -> Result<TargetReply, Refusal> {
    let control = FakeParticipantControl::default();
    r.replacer.allocate_target(
        r.slot,
        &arrival(r, "t-alloc"),
        &provisioned(),
        &view(),
        &control,
        || LIVE,
    )
}

fn start(r: &Rig) -> Result<TargetReply, Refusal> {
    r.replacer
        .start_target(r.slot, &arrival(r, "t-start"), plan(), true, |_| true)
}

fn observation(source_generation: u64) -> serde_json::Value {
    serde_json::json!({
        "nonce": NONCE,
        "source_generation": source_generation,
        "target_generation": source_generation + 1,
        "stream_revision": 2,
        "audio": {"stream_id": "a1", "decoded_samples": 960},
        "video": null,
    })
}

struct Current;
impl Preroll for Current {
    fn is_current(&self) -> bool {
        true
    }
}
static CURRENT: Current = Current;

fn source_generation(r: &Rig) -> u64 {
    r.replacer
        .owner()
        .read(r.slot, |s| s.attachment(&c("laptop")).map(|a| a.generation))
        .unwrap()
        .unwrap()
}

fn ready<'a>(r: &Rig, observation: &'a serde_json::Value) -> ReadyArrival<'a> {
    let generation = source_generation(r);
    ReadyArrival {
        original: r.original.clone(),
        profile: READY_PROFILE,
        physical: QUIC,
        physical_valid: true,
        webrtc: None,
        observation,
        facts: ReadyFacts {
            committed: false,
            cancelled: false,
            replacement_live: true,
            controller_revision: 2,
            confirmed_generation: Some(generation + 1),
        },
        audio: Some(&CURRENT),
        video: None,
        now: now(),
    }
}

fn code<T: std::fmt::Debug>(result: Result<T, Refusal>) -> &'static str {
    result.expect_err("refused").code
}

/// The real path: allocation binds the endpoint the signed target proved,
/// the context is filled from the owner and that endpoint, and allocation,
/// start and readiness proceed to the owner's cut. Only the accept was
/// written; the takeover attempt follows at the cut, nothing earlier.
#[tokio::test]
async fn the_target_path_binds_the_endpoint_fills_the_context_and_reaches_the_cut() {
    let r = rig().await;
    assert!(r.carriers.snapshot(Some(&r.original)).context.is_none());
    assert_eq!(allocate(&r), Ok(TargetReply::Done));
    let live = r.carriers.snapshot(Some(&r.original));
    let context = live.context.clone().expect("context from the real bind");
    assert_eq!(
        (
            context.target_device_id.as_str(),
            context.source_connection_id.as_str(),
            context.role.as_str()
        ),
        ("dev-phone", "conn-laptop", "speaker")
    );
    assert!(live.preparation.is_some() && live.allocation.is_some());
    assert_eq!(allocate(&r), Ok(TargetReply::Replay), "same signed target");
    assert_eq!(start(&r), Ok(TargetReply::Done));
    assert_eq!(start(&r), Ok(TargetReply::Replay));
    assert!(r.replacer.target_challenge(&r.original).is_some());
    let seen = observation(source_generation(&r));
    assert_eq!(
        r.replacer.target_ready(r.slot, &ready(&r, &seen)),
        Ok(ReadyReply::Captured { observed: true })
    );
    assert_eq!(
        r.replacer.target_ready(r.slot, &ready(&r, &seen)),
        Ok(ReadyReply::Replay)
    );
    woken(&r.media.cut, "the owner's cut").await;
    assert_eq!(r.sink.writes().finishes, 0);
    r.stop.cancel();
}

/// No Store (the carriers hold none) and no durable write on the target
/// path: allocation, start and readiness leave the writer at the accept.
#[tokio::test]
async fn the_target_path_writes_nothing() {
    let r = rig().await;
    let accepted = Writes {
        accepts: 1,
        ..Default::default()
    };
    assert_eq!(r.sink.writes(), accepted);
    allocate(&r).unwrap();
    start(&r).unwrap();
    let seen = observation(source_generation(&r));
    // Captured but not yet observed by the owner's cut: hold the cut back
    // by refusing the generation once, then check the writer.
    let mut early = ready(&r, &seen);
    early.facts.controller_revision = 1;
    assert_eq!(code(r.replacer.target_ready(r.slot, &early)), "forbidden");
    assert_eq!(r.sink.writes(), accepted, "no write before the cut");
    r.stop.cancel();
}

/// B1: the marker profile and the physical transport.
#[tokio::test]
async fn b1_a_wrong_profile_or_transport_is_refused() {
    let r = rig().await;
    allocate(&r).unwrap();
    start(&r).unwrap();
    let seen = observation(source_generation(&r));
    let mut wrong = ready(&r, &seen);
    wrong.profile = "connect-replacement-media-v1";
    assert_eq!(code(r.replacer.target_ready(r.slot, &wrong)), "forbidden");
    let mut webrtc = ready(&r, &seen);
    webrtc.physical.transport = PhysicalTransport::WebRtc;
    assert_eq!(code(r.replacer.target_ready(r.slot, &webrtc)), "forbidden");
    // The right marker on the right transport is accepted.
    assert!(r.replacer.target_ready(r.slot, &ready(&r, &seen)).is_ok());
    r.stop.cancel();
}

/// B2: the record must name a live original; an unknown or finished one
/// is refused, and so is an allocation for it.
#[tokio::test]
async fn b2_an_original_that_is_not_live_is_refused() {
    let r = rig().await;
    let seen = observation(source_generation(&r));
    let mut unknown = ready(&r, &seen);
    unknown.original = OriginalId::new("op-nobody").unwrap();
    assert_eq!(code(r.replacer.target_ready(r.slot, &unknown)), "forbidden");
    let mut other = arrival(&r, "t-alloc");
    other.original = OriginalId::new("op-nobody").unwrap();
    let control = FakeParticipantControl::default();
    let refused =
        r.replacer
            .allocate_target(r.slot, &other, &provisioned(), &view(), &control, || LIVE);
    assert_eq!(code(refused), "forbidden");
    assert!(control.calls().is_empty(), "no Core call");
    r.stop.cancel();
}

/// B3: the WebRTC reservation must match the WebSocket transport and the
/// physical binding must be the allocation's own.
#[tokio::test]
async fn b3_another_physical_binding_or_a_reservation_mismatch_is_refused() {
    let r = rig().await;
    allocate(&r).unwrap();
    start(&r).unwrap();
    let seen = observation(source_generation(&r));
    let mut elsewhere = ready(&r, &seen);
    elsewhere.physical.id = 8;
    assert_eq!(
        code(r.replacer.target_ready(r.slot, &elsewhere)),
        "forbidden"
    );
    // A WebSocket arrival for a QUIC allocation (no reservation).
    let mut websocket = ready(&r, &seen);
    websocket.physical.transport = PhysicalTransport::WebSocket;
    websocket.webrtc = Some(1);
    assert_eq!(
        code(r.replacer.target_ready(r.slot, &websocket)),
        "forbidden"
    );
    // A reservation claimed on the QUIC binding.
    let mut claimed = ready(&r, &seen);
    claimed.webrtc = Some(1);
    assert_eq!(code(r.replacer.target_ready(r.slot, &claimed)), "forbidden");
    assert!(r.replacer.target_ready(r.slot, &ready(&r, &seen)).is_ok());
    r.stop.cancel();
}

/// B4: no start is not-ready; a start whose gate could not be built
/// (plan without a send-and-receive audio stream) is refused.
#[tokio::test]
async fn b4_readiness_needs_the_start_and_its_gate() {
    let r = rig().await;
    allocate(&r).unwrap();
    let seen = observation(source_generation(&r));
    assert_eq!(
        code(r.replacer.target_ready(r.slot, &ready(&r, &seen))),
        "not-ready"
    );
    let no_audio = GatePlan {
        streams: Vec::new(),
        ..plan()
    };
    r.replacer
        .start_target(r.slot, &arrival(&r, "t-start"), no_audio, true, |_| true)
        .unwrap();
    assert!(r.replacer.target_challenge(&r.original).is_none());
    assert_eq!(
        code(r.replacer.target_ready(r.slot, &ready(&r, &seen))),
        "forbidden"
    );
    r.stop.cancel();
}

/// B5: an invocation whose physical binding did not validate is refused at
/// every step, before any Core call.
#[tokio::test]
async fn b5_an_unvalidated_physical_binding_is_refused_everywhere() {
    let r = rig().await;
    let control = FakeParticipantControl::default();
    let mut invalid = arrival(&r, "t-alloc");
    invalid.physical_valid = false;
    let refused =
        r.replacer
            .allocate_target(r.slot, &invalid, &provisioned(), &view(), &control, || LIVE);
    assert_eq!(code(refused), "forbidden");
    assert!(control.calls().is_empty());
    assert!(
        r.carriers.snapshot(Some(&r.original)).context.is_none(),
        "not bound"
    );
    allocate(&r).unwrap();
    let mut invalid = arrival(&r, "t-start");
    invalid.physical_valid = false;
    let mut ran = false;
    let refused = r
        .replacer
        .start_target(r.slot, &invalid, plan(), true, |_| {
            ran = true;
            true
        });
    assert_eq!(code(refused), "forbidden");
    assert!(!ran, "no resource start");
    start(&r).unwrap();
    let seen = observation(source_generation(&r));
    let mut invalid = ready(&r, &seen);
    invalid.physical_valid = false;
    assert_eq!(code(r.replacer.target_ready(r.slot, &invalid)), "forbidden");
    r.stop.cancel();
}

/// A signing principal that is not the moving participant's identity is
/// refused before Core: the member is the owner's, never the request's.
#[tokio::test]
async fn another_principal_cannot_allocate_the_target() {
    let r = rig().await;
    let control = FakeParticipantControl::default();
    let mut mallory = arrival(&r, "t-alloc");
    mallory.principal = "idn-mallory".into();
    let refused =
        r.replacer
            .allocate_target(r.slot, &mallory, &provisioned(), &view(), &control, || LIVE);
    assert_eq!(code(refused), "forbidden");
    assert!(control.calls().is_empty());
    r.stop.cancel();
}

/// A lost target drops the target memory: readiness then finds no
/// allocation.
#[tokio::test]
async fn a_lost_target_forgets_its_allocation() {
    let r = rig().await;
    allocate(&r).unwrap();
    start(&r).unwrap();
    r.replacer.target_lost(r.slot, &c("phone"));
    let seen = observation(source_generation(&r));
    assert_eq!(
        code(r.replacer.target_ready(r.slot, &ready(&r, &seen))),
        "forbidden"
    );
    assert!(r.carriers.snapshot(Some(&r.original)).allocation.is_none());
    r.stop.cancel();
}

/// Validator point 3: the endpoint comes from the replace's own request and
/// must belong to the signed binding. A device whose authenticated binding
/// is another device cannot take the phone's endpoint, and an endpoint
/// provisioned for another identity is refused, before any Core call.
#[tokio::test]
async fn another_devices_endpoint_is_refused() {
    let r = rig().await;
    let control = FakeParticipantControl::default();
    let mut tablet = arrival(&r, "t-alloc");
    tablet.device = "dev-tablet".into();
    let refused =
        r.replacer
            .allocate_target(r.slot, &tablet, &provisioned(), &view(), &control, || LIVE);
    assert_eq!(code(refused), "forbidden");
    let theirs = Provisioned(vec![("end-phone".into(), "idn-bob".into(), endpoint())]);
    let refused = r.replacer.allocate_target(
        r.slot,
        &arrival(&r, "t-alloc"),
        &theirs,
        &view(),
        &control,
        || LIVE,
    );
    assert_eq!(code(refused), "forbidden");
    let missing = Provisioned(Vec::new());
    let refused = r.replacer.allocate_target(
        r.slot,
        &arrival(&r, "t-alloc"),
        &missing,
        &view(),
        &control,
        || LIVE,
    );
    assert_eq!(code(refused), "forbidden");
    assert!(control.calls().is_empty(), "no Core call");
    assert!(
        r.carriers.snapshot(Some(&r.original)).context.is_none(),
        "nothing bound"
    );
    r.stop.cancel();
}

#[tokio::test]
async fn core_allocation_holds_no_owner_locks_and_loss_beats_late_completion() {
    let r = rig().await;
    let called = std::cell::Cell::new(false);
    let result = r.replacer.allocate_with(
        r.slot,
        &arrival(&r, "t-alloc"),
        &provisioned(),
        &view(),
        |_, _| {
            assert!(r.carriers.live.try_lock().is_ok());
            assert!(r.carriers.targets.try_lock().is_ok());
            assert!(r.carriers.leases.try_lock().is_ok());
            called.set(true);
            r.replacer.target_lost(r.slot, &c("phone"));
            Some(LIVE)
        },
    );
    assert!(called.get());
    assert!(result.is_err());
    assert!(r.carriers.snapshot(Some(&r.original)).allocation.is_none());
    r.stop.cancel();
}
