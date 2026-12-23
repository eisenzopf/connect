//! Runtime-owned replace: in-memory decisions, exactly the durable writes.
use super::*;
use crate::session_runtime::durable_sink::{MemorySink, Writes};
use connect_session_runtime::{Direction, Edge, SessionId, SessionKey, TenantId, TrackId};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Condvar;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

fn c(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}
fn p(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
fn o(s: &str) -> OriginalId {
    crate::session_runtime::durable_sink::replacement_id(KEYS.tenant, KEYS.principal, s).unwrap()
}
fn audio(direction: Direction) -> TrackKey {
    TrackKey {
        track: TrackId::new("audio").unwrap(),
        direction,
    }
}

/// A durable sink whose finish can be held, to observe status meanwhile.
#[derive(Default)]
struct Sink {
    memory: MemorySink,
    finishing: tokio::sync::Notify,
    finish_failed: tokio::sync::Notify,
    reservation_failed: tokio::sync::Notify,
    progress: Arc<connect_durable::WriteProgress>,
    notices: Mutex<
        Option<
            tokio::sync::mpsc::Sender<(AcceptedRef, connect_protocol::transitions::OperationState)>,
        >,
    >,
    reads: std::sync::atomic::AtomicU32,
    hold_finish: Mutex<bool>,
    released: Condvar,
    /// The next this many finishes fail as if the writer were down.
    failing_finishes: std::sync::atomic::AtomicU32,
    finish_calls: std::sync::atomic::AtomicU32,
    /// Begin records wait like finishes while held.
    hold_begins: AtomicBool,
    begin_calls: std::sync::atomic::AtomicU32,
    hold_accept: AtomicBool,
    pending: reservation::PendingAck,
}
impl Sink {
    fn wait_released(&self) {
        let mut held = self.hold_finish.lock().unwrap();
        while *held {
            held = self.released.wait(held).unwrap();
        }
    }
    fn hold(&self) {
        *self.hold_finish.lock().unwrap() = true;
    }
    fn release(&self) {
        *self.hold_finish.lock().unwrap() = false;
        self.released.notify_all();
    }
    async fn refusal(&self, event: &tokio::sync::Notify) {
        tokio::time::timeout(Duration::from_secs(3), event.notified())
            .await
            .expect("writer did not reach the injected refusal");
    }
    fn writes(&self) -> Writes {
        self.memory.writes()
    }
}
impl observation::Lookup for Sink {
    fn lookup(
        &self,
        key: &OperationKey,
    ) -> connect_protocol::Result<Option<observation::RuntimeObservation>> {
        self.stored(key)
            .map_err(|_| connect_protocol::Error::storage())?
            .map(|record| {
                observation::ReplacementObservation::stored(key, record)
                    .map(observation::RuntimeObservation::Replacement)
            })
            .transpose()
    }
}
impl DurableSink for Sink {
    fn progress(&self) -> Option<Arc<connect_durable::WriteProgress>> {
        Some(self.progress.clone())
    }
    fn announce_replacement(
        &self,
        original: &AcceptedRef,
        state: connect_protocol::transitions::OperationState,
    ) {
        if let Some(notices) = self.notices.lock().unwrap().as_ref() {
            notices.try_send((original.clone(), state)).unwrap();
        }
    }
    fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.memory.stored(key)
    }
    fn reserve(
        &self,
        record: &AcceptRecord,
        reservation: &Reservation,
    ) -> Result<Accept, DurableError> {
        if self.hold_accept.load(Ordering::Acquire) {
            self.wait_released();
        }
        let reply = self.pending.write(&self.memory, record, reservation);
        if matches!(reply, Err(DurableError::Unknown)) {
            self.reservation_failed.notify_one();
        }
        reply
    }
    fn begin_external(
        &self,
        a: &AcceptedRef,
        attempt: &ExternalAttempt,
    ) -> Result<(), DurableError> {
        self.begin_calls.fetch_add(1, Ordering::AcqRel);
        if self.hold_begins.load(Ordering::Acquire) {
            self.wait_released();
        }
        self.memory.begin_external(a, attempt)
    }
    fn finish(
        &self,
        a: &AcceptedRef,
        outcome: &Finish,
        journal: &[JournalNote],
    ) -> Result<DurableRecord, DurableError> {
        let mut held = self.hold_finish.lock().unwrap();
        self.finishing.notify_one();
        while *held {
            held = self.released.wait(held).unwrap();
        }
        drop(held);
        self.finish_calls.fetch_add(1, Ordering::AcqRel);
        if self
            .failing_finishes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok()
        {
            self.finish_failed.notify_one();
            return Err(DurableError::Unknown);
        }
        self.memory.finish(a, outcome, journal)
    }
}

#[derive(Default)]
struct Media {
    effects: Mutex<Vec<Effect>>,
    cuts: Mutex<Vec<CutPlan>>,
    /// Preparation does not finish (the target cannot allocate yet).
    hold_preparation: AtomicBool,
    /// The membership each snapshot carried, in order.
    memberships: Mutex<Vec<Option<connect_media::replace::CurrentMembership>>>,
    /// Returned from the next media call, whatever its effect.
    emit: Mutex<Vec<MediaEffect>>,
    /// What the path sent after its begin was recorded (INVITE, cut).
    sent: Mutex<Vec<connect_media::replace::Begun>>,
    /// Every begin record outcome the path was told.
    begins: Mutex<Vec<(connect_media::replace::Begun, bool)>>,
    /// Role changes delivered as owner events, with the snapshot's role.
    roles: Mutex<Vec<(String, Option<String>)>>,
}
impl ReplaceMedia for Media {
    fn media(&self, _slot: SlotRef, effect: Effect, live: &ReplaceLive) -> Vec<MediaEffect> {
        self.memberships
            .lock()
            .unwrap()
            .push(live.membership.clone());
        let prepared = match &effect {
            Effect::Prepare { original, .. } if !self.hold_preparation.load(Ordering::Acquire) => {
                vec![MediaEffect::Prepared {
                    original: original.as_str().into(),
                }]
            }
            _ => Vec::new(),
        };
        self.effects.lock().unwrap().push(effect);
        let mut out = std::mem::take(&mut *self.emit.lock().unwrap());
        out.extend(prepared);
        out
    }
    fn cut(&self, _slot: SlotRef, plan: CutPlan, live: &ReplaceLive) -> Vec<MediaEffect> {
        // The snapshot names the replace being cut.
        assert_eq!(live.original, plan.attempt.original.as_str());
        self.cuts.lock().unwrap().push(plan);
        Vec::new()
    }
    fn notice(&self, _slot: SlotRef, _effect: Effect, _live: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
    fn event(&self, _slot: SlotRef, event: OwnerEvent, live: &ReplaceLive) -> Vec<MediaEffect> {
        if let OwnerEvent::RoleChanged { role, .. } = &event {
            self.roles
                .lock()
                .unwrap()
                .push((role.clone(), live.context.as_ref().map(|c| c.role.clone())));
        }
        if let OwnerEvent::BeginRecorded {
            begun, recorded, ..
        } = event
        {
            self.begins.lock().unwrap().push((begun.clone(), recorded));
            // A step is sent only once its begin record committed.
            if recorded {
                self.sent.lock().unwrap().push(begun);
            }
        }
        Vec::new()
    }
}

struct Fresh(AtomicBool);
impl FreshAuthority for Fresh {
    fn still_authorized(&self, _credential: &str) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

struct Rig {
    carriers: Arc<ReplaceCarriers<Sink, Media>>,
    replacer: Replacer<Sink, Media>,
    sink: Arc<Sink>,
    media: Arc<Media>,
    fresh: Arc<Fresh>,
    slot: SlotRef,
    stop: CancellationToken,
}

fn budget(limit: u64) -> Budget {
    Budget {
        limit,
        consumed: 0,
        other: 0,
    }
}

fn rig() -> Rig {
    rig_with(budget(1_000), budget(1_000))
}

fn rig_with(journal: Budget, receipts: Budget) -> Rig {
    rig_with_retention(journal, receipts, 64)
}

fn rig_with_retention(journal: Budget, receipts: Budget, limit: usize) -> Rig {
    let sink = Arc::new(Sink::default());
    let media = Arc::new(Media::default());
    let fresh = Arc::new(Fresh(AtomicBool::new(true)));
    let budgets = Arc::new(FixedBudgets { journal, receipts });
    let carriers = ReplaceCarriers::new(
        sink.clone(),
        media.clone(),
        fresh.clone(),
        budgets,
        tokio::runtime::Handle::current(),
    );
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, limit, carriers.clone(), stop.clone());
    let replacer = Replacer::new(owner, carriers.clone());
    let key = SessionKey {
        tenant: TenantId::new("tnt").unwrap(),
        session: SessionId::new("ses").unwrap(),
    };
    let slot = replacer
        .owner()
        .project_attach(key.clone(), c("laptop"), p("alice"), 1, "cnv", 1)
        .unwrap();
    assert_eq!(
        replacer
            .owner()
            .project_attach(key, c("bob"), p("bob"), 1, "cnv", 1)
            .unwrap(),
        slot
    );
    replacer
        .owner()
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
    // The registry projects each participant's Session role with the
    // attachment (canonical_media's project_attach).
    replacer.owner().project_role(c("laptop"), "speaker");
    replacer.owner().project_role(c("bob"), "speaker");
    Rig {
        carriers,
        replacer,
        sink,
        media,
        fresh,
        slot,
        stop,
    }
}

fn grant() -> ReplaceGrant {
    ReplaceGrant {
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
    }
}

/// alice's keys, as her credential binding carries them.
const KEYS: DurableKeys = DurableKeys {
    tenant: 3,
    principal: 5,
};

fn submit(operation: &str, within: u64) -> ReplaceSubmit {
    ReplaceSubmit {
        key: OperationKey {
            tenant: "tnt".into(),
            owner: "idn-alice".into(),
            operation: operation.into(),
            keys: KEYS,
        },
        digest: format!("digest-{operation}"),
        conversation: "cnv".into(),
        conversation_k: 7,
        authority: None,
        session: "ses".into(),
        participant: p("alice"),
        old: c("laptop"),
        new: c("phone"),
        required: vec![audio(Direction::Receive), audio(Direction::Send)],
        within,
        recipients: vec!["idn-alice".into(), "idn-bob".into()],
        named: crate::session_runtime::replace_submit::Named {
            expected_revision: Some(1),
            ..Default::default()
        },
        scope: Default::default(),
    }
}

async fn eventually(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !ready() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

fn finished(r: &Rig, operation: &str) -> Option<DurableRecord> {
    match r.replacer.status(r.slot, &o(operation)) {
        ReplaceStatus::Finished(record) => Some(record),
        _ => None,
    }
}

async fn prepared(r: &Rig, operation: &str) {
    eventually("prepare", || {
        r.media
            .effects
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, Effect::Prepare { original, .. } if *original == o(operation)))
            && r.replacer.status(r.slot, &o(operation)) == ReplaceStatus::Preparing
    })
    .await;
    assert_eq!(
        r.replacer.status(r.slot, &o(operation)),
        ReplaceStatus::Preparing
    );
}

async fn ready_and_cut(r: &Rig, operation: &str) -> CutPlan {
    for track in [audio(Direction::Receive), audio(Direction::Send)] {
        r.replacer.ready(r.slot, &o(operation), &c("phone"), &track);
    }
    eventually("takeover sent", || !r.media.cuts.lock().unwrap().is_empty()).await;
    r.media.cuts.lock().unwrap().last().cloned().unwrap()
}

/// The test adapter reports its observed successor separately from the
/// publication signal. No production result is synthesized from a signal.
fn publish_observation(r: &Rig, attempt: &CutAttempt) {
    assert!(r
        .replacer
        .published(r.slot, attempt, r#"{"generation":2}"#.into(), |_| true,));
}

async fn accepted_rig(operation: &str) -> Rig {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit(operation, 60_000))
        .unwrap();
    eventually("accepted", || r.sink.writes().accepts == 1).await;
    // The owner's own Prepare reached the path first.
    eventually("prepare", || !r.media.effects.lock().unwrap().is_empty()).await;
    r
}

/// The target endpoint a signed target proved at allocation (test value).
fn endpoint(device: &str) -> connect_media::replace::TargetEndpoint {
    connect_media::replace::TargetEndpoint {
        endpoint_id: "end-phone".into(),
        endpoint_revision: 4,
        device_id: device.into(),
        device_kind: "phone".into(),
        device_platform: "ios".into(),
        transport: connect_protocol::provisioning::EndpointTransport::Quic,
        address: "quic://phone".into(),
        capabilities: vec!["audio".into()],
        secret_ref: None,
        route_owner_id: "idn-alice".into(),
    }
}

/// A submit with admission's scope: the request and the retained peer.
fn scoped(operation: &str) -> ReplaceSubmit {
    use connect_protocol::transitions::{TransitionIntent, TransitionRequest};
    let mut submit = submit(operation, 60_000);
    submit.scope = ReplaceScope {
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
    };
    submit
}

#[path = "replace_peer_tests.rs"]
mod peer_resources;

#[path = "replace_terminal_tests.rs"]
mod terminal;

#[path = "replace/tests/retention.rs"]
mod retention;

#[path = "replace/tests/publication.rs"]
mod publication;

#[path = "replace/tests/late_success.rs"]
mod late_success;

#[path = "replace/tests/capacity.rs"]
mod capacity;

#[path = "replace/tests/effects.rs"]
mod effects;

#[path = "replace/tests/snapshots.rs"]
mod snapshots;

#[path = "replace/tests/telephone_settlement.rs"]
mod telephone_settlement;

#[path = "replace/tests/telephone.rs"]
mod telephone;

#[path = "replace/tests/admission.rs"]
mod admission;

#[path = "replace/tests/reservation.rs"]
mod reservation;

#[path = "replace/tests/telephone_review.rs"]
mod telephone_review;

#[path = "replace/tests/ordering.rs"]
mod ordering;
