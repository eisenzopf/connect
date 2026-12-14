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
    hold_finish: Mutex<bool>,
    released: Condvar,
    /// The next this many finishes fail as if the writer were down.
    failing_finishes: std::sync::atomic::AtomicU32,
    finish_calls: std::sync::atomic::AtomicU32,
    /// Begin records wait like finishes while held.
    hold_begins: AtomicBool,
    hold_accept: AtomicBool,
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
    fn writes(&self) -> Writes {
        self.memory.writes()
    }
}
impl DurableSink for Sink {
    fn stored(&self, key: &OperationKey) -> Result<Option<DurableRecord>, DurableError> {
        self.memory.stored(key)
    }
    fn accept(&self, record: &AcceptRecord) -> Result<Accept, DurableError> {
        if self.hold_accept.load(Ordering::Acquire) {
            self.wait_released();
        }
        self.memory.accept(record)
    }
    fn begin_external(
        &self,
        a: &AcceptedRef,
        attempt: &ExternalAttempt,
    ) -> Result<(), DurableError> {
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
    let owner = SessionRuntime::start(4, 64, carriers.clone(), stop.clone());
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
    assert!(r.replacer.published(
        r.slot,
        attempt,
        r#"{"generation":2}"#.into(),
        |_| true,
    ));
}

#[tokio::test]
async fn published_without_an_observed_result_is_never_completed() {
    let r = rig();
    r.replacer.submit(r.slot, &grant(), submit("missing", 60_000)).unwrap();
    prepared(&r, "missing").await;
    let plan = ready_and_cut(&r, "missing").await;
    r.replacer.complete_cut(r.slot, &plan.attempt, CutOutcome::Published);
    eventually("unknown finish", || finished(&r, "missing").is_some()).await;
    let record = finished(&r, "missing").unwrap();
    assert_eq!(record.state, DurableState::Unknown);
    assert_eq!(record.outcome, Some(Finish::Unknown));
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn success_writes_accept_one_committing_attempt_and_one_finish() {
    let r = rig();
    let status = r
        .replacer
        .submit(r.slot, &grant(), submit("op-ok", 60_000))
        .unwrap();
    assert!(matches!(
        status,
        ReplaceStatus::Accepted | ReplaceStatus::Preparing
    ));
    prepared(&r, "op-ok").await;
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            ..Default::default()
        },
        "preparation writes nothing"
    );
    let plan = ready_and_cut(&r, "op-ok").await;
    // The attempt is recorded before the takeover reached the adapter.
    let key = submit("op-ok", 0).key;
    assert_eq!(
        r.sink.memory.record(&key).unwrap().state,
        DurableState::Committing
    );
    r.sink.hold();
    publish_observation(&r, &plan.attempt);
    // Published in memory, but not reported done before the finish commits.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        r.replacer.status(r.slot, &o("op-ok")),
        ReplaceStatus::Committing
    );
    r.sink.release();
    eventually("finish", || finished(&r, "op-ok").is_some()).await;
    let done = finished(&r, "op-ok").unwrap();
    assert_eq!(done.state, DurableState::Completed);
    assert_eq!(
        done.outcome,
        Some(Finish::Completed {
            result_json: r#"{"generation":2}"#.into()
        })
    );
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 1,
            finishes: 1,
            journal_entries: 2
        }
    );
    // The old attachment was retired in memory, never journalled.
    let retired = r
        .replacer
        .owner()
        .read(r.slot, |s| {
            s.attachment(&c("laptop")).map(|a| a.state.clone())
        })
        .unwrap();
    assert_eq!(
        retired,
        Some(connect_session_runtime::AttachmentState::Retired)
    );
    r.stop.cancel();
}

#[tokio::test]
async fn refused_without_permission_writes_nothing() {
    let r = rig();
    let mut g = grant();
    g.may_replace = false;
    assert_eq!(
        r.replacer.submit(r.slot, &g, submit("op-no", 60_000)),
        Err(ReplaceRefusal::Forbidden)
    );
    let mut g = grant();
    g.target_identity = "idn-mallory".into();
    assert_eq!(
        r.replacer.submit(r.slot, &g, submit("op-no", 60_000)),
        Err(ReplaceRefusal::Forbidden)
    );
    assert_eq!(r.sink.writes(), Writes::default());
    r.stop.cancel();
}

#[tokio::test]
async fn target_lost_before_the_switch_finishes_failed_without_an_attempt() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-lost", 60_000))
        .unwrap();
    prepared(&r, "op-lost").await;
    r.replacer.target_lost(r.slot, &c("phone"));
    eventually("finish", || finished(&r, "op-lost").is_some()).await;
    let done = finished(&r, "op-lost").unwrap();
    assert!(
        matches!(done.state, DurableState::Failed | DurableState::Cancelled),
        "{done:?}"
    );
    assert_eq!(r.sink.writes().externals, 0);
    assert_eq!(r.sink.writes().finishes, 1);
    assert!(r.media.cuts.lock().unwrap().is_empty());
    let laptop = r
        .replacer
        .owner()
        .read(r.slot, |s| {
            s.attachment(&c("laptop")).map(|a| a.state.clone())
        })
        .unwrap();
    assert_eq!(
        laptop,
        Some(connect_session_runtime::AttachmentState::Active)
    );
    r.stop.cancel();
}

#[tokio::test]
async fn target_lost_after_the_switch_keeps_the_completed_finish() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-late", 60_000))
        .unwrap();
    prepared(&r, "op-late").await;
    let plan = ready_and_cut(&r, "op-late").await;
    publish_observation(&r, &plan.attempt);
    eventually("finish", || finished(&r, "op-late").is_some()).await;
    r.replacer.target_lost(r.slot, &c("phone"));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        finished(&r, "op-late").unwrap().state,
        DurableState::Completed
    );
    assert_eq!(r.sink.writes().finishes, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn retry_with_the_same_operation_is_one_replace_and_another_intent_conflicts() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-retry", 60_000))
        .unwrap();
    prepared(&r, "op-retry").await;
    r.replacer
        .submit(r.slot, &grant(), submit("op-retry", 60_000))
        .unwrap();
    let mut other = submit("op-retry", 60_000);
    other.digest = "another".into();
    assert_eq!(
        r.replacer.submit(r.slot, &grant(), other),
        Err(ReplaceRefusal::Conflict)
    );
    let plan = ready_and_cut(&r, "op-retry").await;
    publish_observation(&r, &plan.attempt);
    eventually("finish", || finished(&r, "op-retry").is_some()).await;
    // A lost result: the same submission returns the same finish, no new cut.
    let again = r
        .replacer
        .submit(r.slot, &grant(), submit("op-retry", 60_000))
        .unwrap();
    assert_eq!(
        again,
        ReplaceStatus::Finished(finished(&r, "op-retry").unwrap())
    );
    assert_eq!(r.media.cuts.lock().unwrap().len(), 1);
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 1,
            finishes: 1,
            journal_entries: 2
        }
    );
    r.stop.cancel();
}

#[tokio::test]
async fn a_deadline_finishes_failed_expired() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-slow", 30))
        .unwrap();
    eventually("finish", || finished(&r, "op-slow").is_some()).await;
    let done = finished(&r, "op-slow").unwrap();
    assert_eq!(done.state, DurableState::Failed);
    assert_eq!(
        done.outcome,
        Some(Finish::Failed {
            problem: connect_media::replace::FinishProblem::Expired
        })
    );
    r.stop.cancel();
}

#[tokio::test]
async fn revocation_seen_by_the_fresh_check_stops_the_switch() {
    let r = rig();
    let mut g = grant();
    g.revocable_elsewhere = true;
    r.replacer
        .submit(r.slot, &g, submit("op-revoked", 60_000))
        .unwrap();
    prepared(&r, "op-revoked").await;
    r.fresh.0.store(false, Ordering::Release);
    for track in [audio(Direction::Receive), audio(Direction::Send)] {
        r.replacer
            .ready(r.slot, &o("op-revoked"), &c("phone"), &track);
    }
    eventually("finish", || finished(&r, "op-revoked").is_some()).await;
    let done = finished(&r, "op-revoked").unwrap();
    assert_ne!(done.state, DurableState::Completed, "{done:?}");
    assert!(r.media.cuts.lock().unwrap().is_empty(), "takeover sent");
    assert_eq!(r.sink.writes().externals, 0);
    r.stop.cancel();
}

#[tokio::test]
async fn a_command_already_finished_durably_answers_from_its_record() {
    let r = rig();
    // As after a restart: the durable store holds the finished command.
    let record = AcceptRecord {
        key: submit("op-old", 0).key,
        command_type: "connection.replace",
        digest: "digest-op-old".into(),
        conversation: "cnv".into(),
        conversation_k: 7,
        authority: None,
        session: "ses".into(),
        connection: Some("conn-1".to_owned()),
        expected_revision: Some(7),
        terminal_reserve: 1,
        expires_at: None,
    };
    let Accept::New(accepted) = r.sink.accept(&record).unwrap() else {
        panic!()
    };
    r.sink.finish(&accepted, &Finish::Unknown, &[]).unwrap();
    r.replacer
        .submit(r.slot, &grant(), submit("op-old", 60_000))
        .unwrap();
    eventually("replayed", || finished(&r, "op-old").is_some()).await;
    assert_eq!(finished(&r, "op-old").unwrap().state, DurableState::Unknown);
    assert!(r.media.cuts.lock().unwrap().is_empty());
    assert!(!r
        .media
        .effects
        .lock()
        .unwrap()
        .iter()
        .any(|e| matches!(e, Effect::Prepare { .. })));
    r.stop.cancel();
}

/// The capacity scope of alice's tenant: its durable key.
fn tenant() -> TenantId {
    capacity_tenant(KEYS.tenant).unwrap()
}

#[tokio::test]
async fn a_cancel_is_acknowledged_as_requested_until_the_finish_commits() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-cancel", 60_000))
        .unwrap();
    prepared(&r, "op-cancel").await;
    r.sink.hold();
    // The acknowledgement is pending, never "cancelled".
    assert_eq!(
        r.replacer.cancel(r.slot, &o("op-cancel")),
        ReplaceStatus::CancelRequested
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        r.replacer.status(r.slot, &o("op-cancel")),
        ReplaceStatus::CancelRequested
    );
    // Repeating the request changes nothing and writes nothing.
    assert_eq!(
        r.replacer.cancel(r.slot, &o("op-cancel")),
        ReplaceStatus::CancelRequested
    );
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            ..Default::default()
        },
        "the cancel decision is not written"
    );
    r.sink.release();
    eventually("finish", || finished(&r, "op-cancel").is_some()).await;
    let done = finished(&r, "op-cancel").unwrap();
    assert_eq!(done.state, DurableState::Cancelled);
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 0,
            finishes: 1,
            journal_entries: 2
        }
    );
    // After the finish a cancel answers from the record.
    assert!(matches!(
        r.replacer.cancel(r.slot, &o("op-cancel")),
        ReplaceStatus::Finished(_)
    ));
    r.stop.cancel();
}

#[tokio::test]
async fn an_admitted_replace_holds_capacity_until_its_finish_commits() {
    use connect_session_runtime::capacity::{units, Phase};
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-cap", 60_000))
        .unwrap();
    // Two recipients: reserve 3, in flight.
    let in_flight = units(
        3,
        Phase::InFlight {
            unknown: false,
            cancel_requested: false,
        },
    );
    assert_eq!(r.carriers.held(&tenant()), in_flight);
    prepared(&r, "op-cap").await;
    r.sink.hold();
    r.replacer.cancel(r.slot, &o("op-cap"));
    // The cancel request spends its reserved unit; the rest stays held for
    // the terminal facts until the finish commits.
    assert_eq!(
        r.carriers.held(&tenant()),
        units(
            3,
            Phase::InFlight {
                unknown: false,
                cancel_requested: true,
            },
        )
    );
    r.sink.release();
    eventually("finish", || finished(&r, "op-cap").is_some()).await;
    assert_eq!(r.carriers.held(&tenant()), Units::default());
    r.stop.cancel();
}

#[tokio::test]
async fn a_replace_whose_terminal_reservation_does_not_fit_is_refused_and_writes_nothing() {
    // Reserve 3 in flight needs 2*3+1+1 = 8 journal units.
    let r = rig_with(budget(7), budget(1_000));
    assert_eq!(
        r.replacer
            .submit(r.slot, &grant(), submit("op-full", 60_000)),
        Err(ReplaceRefusal::Capacity)
    );
    assert_eq!(r.sink.writes(), Writes::default());
    assert_eq!(r.carriers.held(&tenant()), Units::default());
    // Room for exactly one: the second is refused while the first is held.
    let r = rig_with(budget(8), budget(1_000));
    r.replacer
        .submit(r.slot, &grant(), submit("op-one", 60_000))
        .unwrap();
    let mut second = submit("op-two", 60_000);
    second.new = c("tablet");
    assert_eq!(
        r.replacer.submit(r.slot, &grant(), second),
        Err(ReplaceRefusal::Capacity)
    );
    r.stop.cancel();
}

/// Ruling 3: a durable write failure must not lose the handle. The finish
/// fails more times than the ordered worker retries; the carriers keep the
/// accepted handle and the decided outcome, report Committing meanwhile, and
/// finish the same record once the writer recovers.
#[tokio::test]
async fn a_finish_that_fails_is_retried_with_the_same_handle_until_it_commits() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-down", 60_000))
        .unwrap();
    prepared(&r, "op-down").await;
    let plan = ready_and_cut(&r, "op-down").await;
    let key = submit("op-down", 0).key;
    let accepted = r.sink.memory.record(&key).unwrap().accepted;
    r.sink.failing_finishes.store(8, Ordering::Release);
    publish_observation(&r, &plan.attempt);
    eventually("finish attempts fail", || {
        r.sink.finish_calls.load(Ordering::Acquire) >= 4
    })
    .await;
    assert_eq!(
        r.replacer.status(r.slot, &o("op-down")),
        ReplaceStatus::Committing,
        "not reported done while the finish has not committed"
    );
    assert!(
        r.carriers.held(&tenant()) != Units::default(),
        "capacity still held"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while finished(&r, "op-down").is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "finish never retried"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let done = finished(&r, "op-down").unwrap();
    assert_eq!(done.state, DurableState::Completed);
    assert_eq!(done.accepted, accepted, "same operation ID and record");
    assert_eq!(r.sink.writes().finishes, 1);
    assert_eq!(r.sink.writes().journal_entries, 2);
    assert_eq!(r.carriers.held(&tenant()), Units::default());
    r.stop.cancel();
}

/// E2: only the accept, the begun external attempts and the finish reach
/// the durable writer; preparation phase effects stay in owner memory.
#[tokio::test]
async fn only_accept_effect_begins_and_finish_reach_the_durable_writer() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-tel", 60_000))
        .unwrap();
    prepared(&r, "op-tel").await;
    let accepted = Writes {
        accepts: 1,
        ..Default::default()
    };
    assert_eq!(r.sink.writes(), accepted);
    let original = || o("op-tel").as_str().to_owned();
    let owner_only = vec![
        MediaEffect::MediaPhaseBegun {
            original: original(),
            phase: "attach".into(),
        },
        MediaEffect::CandidateActivationBegun {
            original: original(),
        },
        MediaEffect::MediaPhaseRecorded {
            original: original(),
            phase: "attach".into(),
            ok: true,
        },
        MediaEffect::TelephonePhase {
            original: original(),
            phase: "attach".into(),
        },
    ];
    for effect in &owner_only {
        assert_eq!(
            r.carriers.record_durable(effect),
            Err(DurableError::Refused),
            "{effect:?} is owner memory only"
        );
    }
    r.carriers.report(r.slot, owner_only);
    assert_eq!(r.sink.writes(), accepted, "phase effects write nothing");
    // The dial begin commits (Committing plus the attempt) before the path
    // sends its INVITE; the cut begin is a second attempt.
    r.carriers
        .record_durable(&MediaEffect::DialBegun {
            original: original(),
            revision: 3,
            call_id: "call-1@pbx".into(),
        })
        .unwrap();
    let key = submit("op-tel", 0).key;
    let record = r.sink.memory.record(&key).unwrap();
    assert_eq!(record.state, DurableState::Committing);
    assert!(record
        .attempts
        .iter()
        .any(|a| a.provider == "sip-invite" && a.idempotency_key == "call-1@pbx"));
    r.carriers.report(
        r.slot,
        vec![MediaEffect::CutBegun {
            original: original(),
            revision: 4,
        }],
    );
    eventually("cut begin recorded", || r.sink.writes().externals == 2).await;
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 2,
            ..Default::default()
        }
    );
    r.carriers.report(
        r.slot,
        vec![MediaEffect::Finished {
            original: original(),
            outcome: FinishOutcome::Unknown,
        }],
    );
    eventually("finish", || finished(&r, "op-tel").is_some()).await;
    let done = finished(&r, "op-tel").expect("one finish");
    assert_eq!(done.outcome, Some(Finish::Unknown));
    let writes = r.sink.writes();
    assert_eq!(
        (writes.accepts, writes.externals, writes.finishes),
        (1, 2, 1)
    );
    r.stop.cancel();
}

/// E1: while the cut is in flight the replace reports Committing, and a
/// cancel arriving then is refused: the finish follows the cut's result.
#[tokio::test]
async fn a_cancel_after_the_cut_starts_is_refused_and_stays_committing() {
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-late-cancel", 60_000))
        .unwrap();
    prepared(&r, "op-late-cancel").await;
    // The takeover reached the adapter and is held there (no result yet).
    let plan = ready_and_cut(&r, "op-late-cancel").await;
    assert_eq!(
        r.replacer.status(r.slot, &o("op-late-cancel")),
        ReplaceStatus::Committing
    );
    assert_eq!(
        r.replacer.cancel(r.slot, &o("op-late-cancel")),
        ReplaceStatus::Committing,
        "a cancel after the cut starts is refused"
    );
    assert_eq!(
        r.replacer.status(r.slot, &o("op-late-cancel")),
        ReplaceStatus::Committing
    );
    publish_observation(&r, &plan.attempt);
    eventually("finish", || finished(&r, "op-late-cancel").is_some()).await;
    let done = finished(&r, "op-late-cancel").unwrap();
    assert_eq!(done.state, DurableState::Completed, "not cancelled");
    r.stop.cancel();
}

#[tokio::test]
async fn status_says_preparing_only_once_the_media_path_finished_preparation() {
    // Strict gate 1: Preparing means the target's allocation is accepted.
    let r = rig();
    r.media.hold_preparation.store(true, Ordering::Release);
    r.replacer
        .submit(r.slot, &grant(), submit("op-gate", 60_000))
        .unwrap();
    eventually("prepare effect", || {
        r.media
            .effects
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, Effect::Prepare { .. }))
    })
    .await;
    assert_eq!(
        r.replacer.receipt_state_for_test(r.slot, &o("op-gate")),
        Some(ReceiptState::Preparing),
        "the owner is preparing"
    );
    assert_eq!(
        r.replacer.status(r.slot, &o("op-gate")),
        ReplaceStatus::Accepted,
        "not Preparing before the media path can accept the allocation"
    );
    r.carriers.report(
        r.slot,
        vec![MediaEffect::Prepared {
            original: o("op-gate").as_str().into(),
        }],
    );
    assert_eq!(
        r.replacer.status(r.slot, &o("op-gate")),
        ReplaceStatus::Preparing
    );
    r.stop.cancel();
}

#[tokio::test]
async fn the_snapshot_membership_is_the_owners_and_a_claimed_one_is_refused() {
    use crate::session_runtime::replace_media_adapter::{owner_member, target_member};
    use connect_media::replace::LiveRefusal;
    let r = rig();
    r.replacer
        .submit(r.slot, &grant(), submit("op-member", 60_000))
        .unwrap();
    eventually("prepare effect", || {
        !r.media.memberships.lock().unwrap().is_empty()
    })
    .await;
    let held = r.carriers.snapshot(Some(&o("op-member")));
    let member = held.membership.clone().expect("the owner's membership");
    assert_eq!(
        (member.participant_id.as_str(), member.membership_epoch),
        ("alice", 1)
    );
    assert!(member.current);
    assert_eq!(
        r.media.memberships.lock().unwrap()[0],
        Some(member.clone()),
        "the media path saw the owner's membership"
    );
    // A request claiming another epoch or participant is refused: the check
    // compares against what the owner holds, never the claim.
    assert!(held.current_member("alice", 1).is_ok());
    assert_eq!(
        held.current_member("alice", 2).err(),
        Some(LiveRefusal::Forbidden)
    );
    assert_eq!(
        held.current_member("bob", 1).err(),
        Some(LiveRefusal::Forbidden)
    );
    let c2 = owner_member(&held, "idn-alice").unwrap();
    assert_eq!(
        (c2.membership_epoch, c2.active, c2.present),
        (1, true, true)
    );
    let c3 = target_member(
        &held,
        "idn-alice",
        "cnv",
        connect_protocol::provisioning::IdentityKind::Human,
    )
    .unwrap();
    assert_eq!((c3.membership_epoch, c3.active), (1, true));

    // The owner re-grants alice at epoch 2 (a rejoin): a request still
    // claiming epoch 1 is refused, and so is the C2 owner input for it.
    r.replacer
        .owner()
        .turn(r.slot, |s| {
            let grant = connect_session_runtime::Permit {
                epoch: 2,
                may_send: true,
                may_receive: true,
            };
            ((), s.permit_for_test(&p("alice"), Some(grant)))
        })
        .unwrap();
    let moved = r.carriers.snapshot(Some(&o("op-member")));
    assert_eq!(
        moved.current_member("alice", 1).err(),
        Some(LiveRefusal::Forbidden)
    );
    assert_eq!(
        owner_member(&moved, "idn-alice").unwrap().membership_epoch,
        2
    );

    // The owner holds no membership for a replace it does not know: the
    // request's claim alone never makes one.
    let unknown = r.carriers.snapshot(Some(&o("op-other")));
    assert_eq!(unknown.membership, None);
    assert_eq!(
        unknown.current_member("alice", 1).err(),
        Some(LiveRefusal::Missing("membership"))
    );
    assert!(owner_member(&unknown, "idn-alice").is_none());
    r.stop.cancel();
}

fn prepare_effect(operation: &str) -> Effect {
    Effect::Prepare {
        original: o(operation),
        candidate: c("phone"),
        generation: 1,
        required: vec![audio(Direction::Send)],
    }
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

/// M1: durable effects a media call returns are written on the durable
/// lane. The media call returns while the writer is held, from inside a
/// tokio runtime, without blocking or panicking; the writes land in order
/// once the writer is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_media_effects_never_block_the_media_call() {
    use connect_media::replace::Begun;
    let r = accepted_rig("op-lane").await;
    r.sink.hold_begins.store(true, Ordering::Release);
    r.sink.hold();
    let original = || o("op-lane").as_str().to_owned();
    *r.media.emit.lock().unwrap() = vec![
        MediaEffect::DialBegun {
            original: original(),
            revision: 1,
            call_id: "call-lane".into(),
        },
        MediaEffect::CutBegun {
            original: original(),
            revision: 2,
        },
        MediaEffect::Finished {
            original: original(),
            outcome: FinishOutcome::Cancelled,
        },
    ];
    let started = std::time::Instant::now();
    Carriers::media(&*r.carriers, r.slot, prepare_effect("op-lane"));
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "the media call returned without waiting for the writer"
    );
    assert_eq!(r.sink.writes().externals, 0, "held: nothing written yet");
    assert!(
        r.media.sent.lock().unwrap().is_empty(),
        "nothing sent before its record"
    );
    r.sink.release();
    eventually("finish", || finished(&r, "op-lane").is_some()).await;
    let writes = r.sink.writes();
    assert_eq!((writes.externals, writes.finishes), (2, 1));
    assert_eq!(
        *r.media.sent.lock().unwrap(),
        vec![
            Begun::Dial {
                revision: 1,
                call_id: "call-lane".into()
            },
            Begun::Cut { revision: 2 }
        ],
        "each step sent after its own record, in order"
    );
    assert_eq!(
        finished(&r, "op-lane").unwrap().outcome,
        Some(Finish::Cancelled)
    );
    r.stop.cancel();
}

/// Validator 03 finding 4: a media or rvoip thread outside the tokio
/// runtime that returns durable effects still hands them to the durable
/// lane. The call returns at once with nothing written on that thread; the
/// lane writes them, in order, on the service runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_effects_from_a_thread_outside_the_runtime_go_to_the_lane() {
    let r = accepted_rig("op-thread").await;
    r.sink.hold_begins.store(true, Ordering::Release);
    r.sink.hold();
    *r.media.emit.lock().unwrap() = vec![
        MediaEffect::CutBegun {
            original: o("op-thread").as_str().into(),
            revision: 1,
        },
        MediaEffect::Finished {
            original: o("op-thread").as_str().into(),
            outcome: FinishOutcome::Cancelled,
        },
    ];
    let (carriers, slot) = (r.carriers.clone(), r.slot);
    let (tx, rx) = std::sync::mpsc::channel();
    let caller = std::thread::spawn(move || {
        let outside = tokio::runtime::Handle::try_current().is_err();
        Carriers::media(&*carriers, slot, prepare_effect("op-thread"));
        let _ = tx.send(outside);
    });
    // An inline write would block this thread on the held writer.
    let outside = rx
        .recv_timeout(Duration::from_millis(500))
        .expect("the call returned without waiting for the writer");
    assert!(outside, "the caller was outside the runtime");
    caller.join().unwrap();
    let writes = r.sink.writes();
    assert_eq!(
        (writes.externals, writes.finishes),
        (0, 0),
        "nothing was written on the calling thread"
    );
    r.sink.release();
    eventually("finish", || finished(&r, "op-thread").is_some()).await;
    let writes = r.sink.writes();
    assert_eq!((writes.externals, writes.finishes), (1, 1));
    r.stop.cancel();
}

/// M2: a dial whose begin record fails is never sent (no INVITE).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_dial_begin_sends_no_invite() {
    use connect_media::replace::Begun;
    let r = accepted_rig("op-dial").await;
    r.sink.memory.fail_next(DurableError::Refused);
    *r.media.emit.lock().unwrap() = vec![MediaEffect::DialBegun {
        original: o("op-dial").as_str().into(),
        revision: 1,
        call_id: "call-dial".into(),
    }];
    Carriers::media(&*r.carriers, r.slot, prepare_effect("op-dial"));
    eventually("begin outcome", || {
        !r.media.begins.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(
        *r.media.begins.lock().unwrap(),
        vec![(
            Begun::Dial {
                revision: 1,
                call_id: "call-dial".into()
            },
            false
        )]
    );
    assert!(r.media.sent.lock().unwrap().is_empty(), "no INVITE");
    assert_eq!(r.sink.writes().externals, 0);
    r.stop.cancel();
}

/// M2: a cut whose begin record fails is never applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_cut_begin_applies_no_cut() {
    use connect_media::replace::Begun;
    let r = accepted_rig("op-cutfail").await;
    r.sink.memory.fail_next(DurableError::Unknown);
    *r.media.emit.lock().unwrap() = vec![MediaEffect::CutBegun {
        original: o("op-cutfail").as_str().into(),
        revision: 7,
    }];
    Carriers::media(&*r.carriers, r.slot, prepare_effect("op-cutfail"));
    eventually("begin outcome", || {
        !r.media.begins.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(
        *r.media.begins.lock().unwrap(),
        vec![(Begun::Cut { revision: 7 }, false)]
    );
    assert!(r.media.sent.lock().unwrap().is_empty(), "no cut");
    r.stop.cancel();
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

fn generation(r: &Rig, connection: &str) -> u64 {
    r.replacer
        .owner()
        .read(r.slot, |s| {
            s.attachment(&c(connection)).map(|a| a.generation)
        })
        .unwrap()
        .unwrap()
}

/// E-c (A1, A2, A6): origin, credential and context come from admission's
/// memory and the Session owner. The context exists only once the target
/// bound its endpoint, follows the owner's current membership and source
/// attachment, and the first bound endpoint cannot be swapped.
#[tokio::test]
async fn the_snapshot_context_is_the_owners_and_the_bound_targets() {
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    r.replacer
        .submit(r.slot, &grant(), scoped("op-context"))
        .unwrap();
    let original = o("op-context");
    let accepted = r.replacer.accepted(r.slot, &original).await.unwrap();

    let before = r.carriers.snapshot(Some(&original));
    let origin = before.origin.as_ref().expect("admission's origin");
    assert_eq!(
        (
            origin.record_id.as_str(),
            origin.credential.as_str(),
            origin.digest.as_str()
        ),
        (accepted.record_id.as_str(), "cred", "digest-op-context")
    );
    assert_eq!(origin.request.intent.retained(), "conn-bob");
    let credential = before
        .credential
        .as_ref()
        .expect("the binding's credential");
    assert_eq!(credential.scopes, vec!["connection.replace".to_owned()]);
    assert_eq!(credential.expires_at, i64::MAX);
    // No target bound yet: the context is missing, never guessed.
    assert!(before.context.is_none());

    assert!(r.carriers.bind_target(&original, endpoint("dev-phone")));
    let bound = r.carriers.snapshot(Some(&original));
    let context = bound
        .context
        .clone()
        .expect("owner scope plus bound target");
    assert_eq!(
        (
            context.participant_id.as_str(),
            context.identity_id.as_str(),
            context.membership_epoch
        ),
        ("alice", "idn-alice", 1)
    );
    assert_eq!(
        (
            context.source_connection_id.as_str(),
            context.source_runtime_connection_id.as_str(),
            context.source_generation
        ),
        ("conn-laptop", "laptop", generation(&r, "laptop"))
    );
    assert_eq!(
        (
            context.retained_connection_id.as_str(),
            context.retained_runtime_connection_id.as_str(),
            context.retained_generation
        ),
        ("conn-bob", "bob", generation(&r, "bob"))
    );
    assert_eq!(
        (
            context.target_endpoint_id.as_str(),
            context.target_device_id.as_str(),
            context.target_address.as_str()
        ),
        ("end-phone", "dev-phone", "quic://phone")
    );

    // Counter: another device cannot rebind the target; the first stays.
    assert!(!r.carriers.bind_target(&original, endpoint("dev-other")));
    assert!(r.carriers.bind_target(&original, endpoint("dev-phone")));
    let kept = r.carriers.snapshot(Some(&original));
    assert_eq!(kept.context.unwrap().target_device_id, "dev-phone");

    // Counter (A1): the owner re-grants alice at epoch 2; the context
    // follows the owner, not admission's epoch.
    owner
        .turn(r.slot, |s| {
            let grant = connect_session_runtime::Permit {
                epoch: 2,
                may_send: true,
                may_receive: true,
            };
            ((), s.permit_for_test(&p("alice"), Some(grant)))
        })
        .unwrap();
    let rejoined = r.carriers.snapshot(Some(&original));
    assert_eq!(rejoined.context.unwrap().membership_epoch, 2);

    // Counter (A2): the source attachment is gone, so no context at all.
    owner.project_detach(r.slot, &c("laptop")).unwrap();
    let gone = r.carriers.snapshot(Some(&original));
    assert!(gone.context.is_none());
    // An unknown replace binds nothing.
    assert!(!r
        .carriers
        .bind_target(&o("op-unknown"), endpoint("dev-phone")));
    r.stop.cancel();
}

/// E-c (A4): a held media invocation's authority is the fresh check and the
/// cancel state, never a default of true.
#[tokio::test]
async fn held_media_authority_is_fresh_and_never_assumed() {
    let r = rig();
    let unknown = r.carriers.authority(&o("op-nobody")).await;
    assert!(!unknown.credential_current && unknown.cancelled);

    r.replacer
        .submit(r.slot, &grant(), submit("op-authority", 60_000))
        .unwrap();
    let original = o("op-authority");
    let live = r.carriers.authority(&original).await;
    assert!(live.credential_current && !live.cancelled);

    // Counter: the credential is revoked elsewhere.
    r.fresh.0.store(false, Ordering::Release);
    assert!(!r.carriers.authority(&original).await.credential_current);
    r.fresh.0.store(true, Ordering::Release);

    // Counter: a cancel was requested.
    r.replacer.cancel(r.slot, &original);
    assert!(r.carriers.authority(&original).await.cancelled);
    r.stop.cancel();
}

/// A telephone target's audio rights under the snapshot's context, as the
/// telephone adapter derives them (`ControlFacts::role` = context role).
fn phone_may_send_audio(context: &ReplaceContext) -> bool {
    use connect_media::replace::live::LiveRoute;
    use connect_media::replace::telephone::{
        control_authority, ControlFacts, ControlScope, Member, Target,
    };
    let route = LiveRoute {
        route_ref: "route-1".into(),
        credential_scopes: vec!["sip_dial".into()],
        target_secret_ref: Some("route-1".into()),
        credential_id: "route-cred".into(),
        identity_id: context.target_route_owner_id.clone(),
        recipients: Default::default(),
        expires_at: i64::MAX,
        sip_authority: "pbx.example".into(),
    };
    let member = Member {
        identity_id: context.identity_id.clone(),
        participant_id: context.participant_id.clone(),
        epoch: context.membership_epoch,
    };
    let grant = control_authority(
        &route,
        &ControlScope {
            stopping: false,
            cancelled: false,
            committed: false,
            expired: false,
            has_plan: false,
            intent_matches: true,
            conversation_id: context.conversation_id.clone(),
            session_id: context.session_id.clone(),
            same_operator_credential: true,
        },
        &ControlFacts {
            conversation_id: context.conversation_id.clone(),
            session_id: context.session_id.clone(),
            target_principal_id: context.target_route_owner_id.clone(),
            target_principal_expired: false,
            source: member.clone(),
            role: context.role.clone(),
            source_receives_audio: true,
            source_sends_audio: true,
        },
        context,
        &Target {
            route_owner_id: context.target_route_owner_id.clone(),
            member,
            endpoint_id: context.target_endpoint_id.clone(),
            device_id: context.target_device_id.clone(),
            destination: route.destination(&context.target_address),
        },
    )
    .expect("authorized telephone target");
    grant.may_send_audio
}

fn telephone(device: &str) -> connect_media::replace::TargetEndpoint {
    connect_media::replace::TargetEndpoint {
        transport: connect_protocol::provisioning::EndpointTransport::Telephone,
        address: "1001".into(),
        secret_ref: Some("route-1".into()),
        ..endpoint(device)
    }
}

/// E-c fix (validator, security): the snapshot's role is the Session role
/// the owner's projection holds, never the attachment's presence. An
/// observer moved to a phone cannot send audio; a speaker can; and with no
/// projected role there is no membership and no context at all.
#[tokio::test]
async fn an_observer_moved_to_a_phone_cannot_send_audio() {
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    owner.project_role(c("laptop"), "observer");
    r.replacer
        .submit(r.slot, &grant(), scoped("op-observer"))
        .unwrap();
    let original = o("op-observer");
    r.replacer.accepted(r.slot, &original).await.unwrap();
    assert!(r.carriers.bind_target(&original, telephone("dev-phone")));

    let live = r.carriers.snapshot(Some(&original));
    let membership = live.membership.clone().unwrap();
    assert_eq!(membership.role, "observer", "the Session role");
    assert!(membership.present, "attachment presence is separate");
    let context = live.context.clone().unwrap();
    assert_eq!(context.role, "observer");
    assert!(
        !phone_may_send_audio(&context),
        "an observer sends no audio"
    );
    // Every other reader of the role sees the same Session role.
    let target = crate::session_runtime::replace_media_adapter::target_member(
        &live,
        "idn-alice",
        "cnv",
        connect_protocol::provisioning::IdentityKind::Human,
    )
    .unwrap();
    assert_eq!(target.role, "observer");
    let c2 =
        crate::session_runtime::replace_media_adapter::owner_member(&live, "idn-alice").unwrap();
    assert!(c2.present);

    // The registry projects speaker: the same move may send audio.
    owner.project_role(c("laptop"), "speaker");
    let speaker = r.carriers.snapshot(Some(&original)).context.unwrap();
    assert_eq!(speaker.role, "speaker");
    assert!(phone_may_send_audio(&speaker));

    // Counter: presence never stands in for the role. Without a projected
    // role the owner holds no membership, so there is no context to act on.
    owner.project_detach(r.slot, &c("laptop")).unwrap();
    owner
        .turn(r.slot, |s| {
            let _ = s.attach(c("laptop"), p("alice"));
            ((), Vec::new())
        })
        .unwrap();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    let unroled = r.carriers.snapshot(Some(&original));
    assert!(unroled.membership.is_none());
    assert!(unroled.context.is_none());
    r.stop.cancel();
}

/// E-c fix: the snapshot's one constructor takes owner memory only.
#[tokio::test]
async fn the_snapshot_is_assembled_from_owner_memory_only() {
    let r = rig();
    let original = o("op-assemble");
    let held = Held {
        record_id: None,
        revision: 3,
        slot: r.slot,
        participant: p("alice"),
        old: c("laptop"),
        conversation: "cnv".into(),
        session: "ses".into(),
        credential: "cred".into(),
        digest: "dig".into(),
        identity: "idn-alice".into(),
        tenant: "tnt".into(),
        may_replace: false,
        credential_expires_at: None,
        scope: ReplaceScope::default(),
        target: None,
        route: None,
    };
    let live = assemble(&original, &held, Default::default(), None, None, None);
    assert_eq!(
        (live.original.as_str(), live.revision),
        (original.as_str(), 3)
    );
    // No scope or target: no context; an unknown expiry is no authority.
    assert!(live.context.is_none() && live.origin.is_none());
    let credential = live.credential.unwrap();
    assert!(credential.scopes.is_empty());
    assert_eq!(credential.expires_at, i64::MIN);
    r.stop.cancel();
}

/// E-c fix (validator, security): a demotion to observer during a replace
/// takes effect. The role change reaches the owner's projection and the
/// replace as OwnerEvent::RoleChanged carrying the Session role, and the
/// phone may no longer send audio.
#[tokio::test]
async fn a_participant_demoted_to_observer_mid_replace_cannot_send_audio_from_the_phone() {
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    r.replacer
        .submit(r.slot, &grant(), scoped("op-demote"))
        .unwrap();
    let original = o("op-demote");
    r.replacer.accepted(r.slot, &original).await.unwrap();
    assert!(r.carriers.bind_target(&original, telephone("dev-phone")));
    let before = r.carriers.snapshot(Some(&original)).context.unwrap();
    assert_eq!(before.role, "speaker");
    assert!(phone_may_send_audio(&before));

    r.replacer.role_changed(&c("laptop"), "cnv", 2, "observer");
    assert_eq!(
        r.media.roles.lock().unwrap().as_slice(),
        &[("observer".to_owned(), Some("observer".to_owned()))],
        "the event carries the Session role and the snapshot already has it"
    );
    let after = r.carriers.snapshot(Some(&original)).context.unwrap();
    assert_eq!(after.role, "observer");
    assert!(!phone_may_send_audio(&after), "demoted: no audio");

    // Counter: a change for a connection the owner has not projected
    // reaches no replace and projects nothing.
    r.replacer.role_changed(&c("stranger"), "cnv", 2, "speaker");
    assert_eq!(r.media.roles.lock().unwrap().len(), 1);
    assert_eq!(owner.role_of(&c("stranger")), None);
    r.stop.cancel();
}

/// For E-d (C4): a telephone replace's snapshot carries the telephone
/// context (bound telephone endpoint), the owner-filled route and the
/// owner's lease generations; an unknown replace takes no route.
#[tokio::test]
async fn the_snapshot_carries_the_telephone_context_route_and_leases() {
    use connect_media::replace::live::LiveRoute;
    use connect_media::replace::LeaseKind;
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    r.replacer
        .submit(r.slot, &grant(), scoped("op-phone"))
        .unwrap();
    let original = o("op-phone");
    r.replacer.accepted(r.slot, &original).await.unwrap();
    assert!(r.carriers.bind_target(&original, telephone("dev-phone")));
    let route = LiveRoute {
        route_ref: "route-1".into(),
        credential_scopes: vec!["sip_dial".into()],
        target_secret_ref: Some("route-1".into()),
        credential_id: "route-cred".into(),
        identity_id: "idn-alice".into(),
        recipients: ["idn-alice".to_owned()].into(),
        expires_at: i64::MAX,
        sip_authority: "pbx.example".into(),
    };
    assert!(r.carriers.set_route(&original, route.clone()));
    assert!(!r.carriers.set_route(&o("op-unknown"), route.clone()));
    let lease = r
        .carriers
        .leases
        .lock()
        .unwrap()
        .issue(LeaseKind::Target, original.as_str());
    let live = r.carriers.snapshot(Some(&original));
    let context = live.context.clone().unwrap();
    assert_eq!(
        context.target_transport,
        connect_protocol::provisioning::EndpointTransport::Telephone
    );
    assert_eq!(context.target_secret_ref.as_deref(), Some("route-1"));
    assert_eq!(live.route, Some(route));
    assert!(live.current(&lease), "the owner's lease generation");
    assert!(connect_media::replace::telephone::authorizes(
        live.route.as_ref().unwrap(),
        &context,
        0
    ));
    r.stop.cancel();
}

/// Project a phone attachment the way phone attach paths do (one value,
/// role included), or without a role when `role` is None.
fn attach_phone(r: &Rig, phone: &str, participant: &str, role: Option<&str>) {
    let owner = r.replacer.owner();
    let key = SessionKey {
        tenant: TenantId::new("tnt").unwrap(),
        session: SessionId::new("ses").unwrap(),
    };
    let public = format!("conn-{phone}");
    let identity = format!("idn-{participant}");
    match role {
        Some(role) => {
            owner
                .project_attachment(crate::session_runtime::Attachment {
                    key,
                    connection: c(phone),
                    participant: p(participant),
                    membership_epoch: 1,
                    public: &public,
                    conversation: "cnv",
                    topology_revision: 1,
                    identity: &identity,
                    role,
                })
                .unwrap();
        }
        None => {
            let slot = owner
                .project_attach(key, c(phone), p(participant), 1, "cnv", 1)
                .unwrap();
            owner.project_owner(c(phone), &public, &identity, slot, "cnv");
        }
    }
}

fn phone_submit(phone: &str, participant: &str, operation: &str) -> (ReplaceGrant, ReplaceSubmit) {
    let identity = format!("idn-{participant}");
    let grant = ReplaceGrant {
        identity: identity.clone(),
        participant_identity: identity.clone(),
        target_identity: identity.clone(),
        ..grant()
    };
    let mut submit = scoped(operation);
    submit.key.owner = identity.clone();
    submit.participant = p(participant);
    submit.old = c(phone);
    submit.new = c(&format!("{phone}-next"));
    submit.recipients = vec![identity];
    if let Some(request) = submit.scope.request.as_mut() {
        request.connection_id = Some(format!("conn-{phone}"));
    }
    (grant, submit)
}

/// Validator point 1: a replace whose source is a phone carries the role
/// the phone attach projected. A speaker's phone-source replace proceeds
/// (context filled, audio allowed); an observer's cannot send audio; a
/// phone attached without a role has no membership and no context.
#[tokio::test]
async fn a_phone_source_replace_carries_the_phone_attach_role() {
    let r = rig();
    let owner = r.replacer.owner().clone();
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    for (phone, participant, role, audio) in [
        ("pstn-carol", "carol", Some("speaker"), Some(true)),
        ("pstn-dave", "dave", Some("observer"), Some(false)),
        ("pstn-erin", "erin", None, None),
    ] {
        attach_phone(&r, phone, participant, role);
        let operation = format!("op-{participant}");
        let (grant, submit) = phone_submit(phone, participant, &operation);
        r.replacer.submit(r.slot, &grant, submit).unwrap();
        let original = o(&operation);
        r.replacer.accepted(r.slot, &original).await.unwrap();
        assert!(r.carriers.bind_target(&original, telephone("dev-phone")));
        let live = r.carriers.snapshot(Some(&original));
        match audio {
            Some(may_send) => {
                let context = live.context.expect("phone source with its role");
                assert_eq!(Some(context.role.as_str()), role);
                assert_eq!(context.source_connection_id, format!("conn-{phone}"));
                assert_eq!(phone_may_send_audio(&context), may_send, "{participant}");
            }
            None => {
                assert!(live.membership.is_none(), "no role, no membership");
                assert!(live.context.is_none(), "refused: nothing to act on");
            }
        }
    }
    r.stop.cancel();
}

#[tokio::test]
async fn a_stale_adapter_callback_cannot_end_a_second_takeover() {
    let r = rig();
    let submit = submit("op-retry", 60_000);
    let key = submit.key.clone();
    r.replacer.submit(r.slot, &grant(), submit).unwrap();
    prepared(&r, "op-retry").await;
    let first = ready_and_cut(&r, "op-retry").await;
    r.replacer
        .complete_cut(r.slot, &first.attempt, CutOutcome::Unpublished);

    // A dependency has changed. Request a fresh attempt for the same original.
    let owner = r.replacer.owner();
    let next = owner
        .turn(r.slot, |s| {
            (
                s.begin_cut(&first.attempt.original, owner.now()).unwrap(),
                Vec::new(),
            )
        })
        .unwrap();
    assert_ne!(first.attempt, next.attempt);
    r.carriers.cut(r.slot, next.clone());
    eventually("second takeover sent", || {
        r.media.cuts.lock().unwrap().len() == 2
    })
    .await;
    let attempts = r.sink.memory.record(&key).unwrap().attempts;
    assert_eq!(attempts.len(), 2);
    assert_ne!(attempts[0].id, attempts[1].id);
    assert_ne!(attempts[0].idempotency_key, attempts[1].idempotency_key);
    for outcome in [
        CutOutcome::Unpublished,
        CutOutcome::Uncertain,
        CutOutcome::Published,
    ] {
        r.replacer.complete_cut(r.slot, &first.attempt, outcome);
        assert_eq!(
            owner
                .read(r.slot, |s| s.issued_cut(&first.attempt.original).cloned())
                .unwrap(),
            Some(next.attempt.clone())
        );
    }
    assert!(!r.replacer.published(
        r.slot,
        &first.attempt,
        r#"{"generation":99}"#.into(),
        |_| panic!("stale cut attempted to seal the current route"),
    ));
    publish_observation(&r, &next.attempt);
    eventually("finish retry", || finished(&r, "op-retry").is_some()).await;
    assert_eq!(
        r.sink.memory.record(&key).unwrap().state,
        DurableState::Completed
    );
    r.stop.cancel();
}

#[tokio::test]
async fn submission_reuses_the_resolved_installation_without_rekeying_the_business_tenant() {
    let r = rig();
    let mut request = submit("separate", 60_000);
    request.key.tenant = "business".into();
    let mut valid = grant();
    valid.tenant = request.key.tenant.clone();
    let mut wrong_installation = valid.clone();
    wrong_installation.session.tenant = TenantId::new("business").unwrap();
    assert_eq!(
        r.replacer.submit(r.slot, &wrong_installation, request.clone()),
        Err(ReplaceRefusal::Forbidden)
    );
    assert_eq!(r.sink.writes(), Writes::default());
    let durable = request.key.clone();
    r.replacer.submit(r.slot, &valid, request).unwrap();
    prepared(&r, "separate").await;
    assert_eq!(r.sink.writes().accepts, 1);
    assert!(r.sink.memory.record(&durable).is_some());
    r.stop.cancel();
}

#[tokio::test]
async fn stale_topology_and_foreign_scope_reserve_nothing_and_never_attach_a_candidate() {
    let r = rig();
    for (wrong, refusal) in [
        ("tenant", ReplaceRefusal::Forbidden),
        ("session", ReplaceRefusal::Forbidden),
        ("conversation", ReplaceRefusal::Forbidden),
        ("missing revision", ReplaceRefusal::Invalid),
        ("revision", ReplaceRefusal::Conflict),
    ] {
        let mut request = submit("scope", 60_000);
        match wrong {
            "tenant" => request.key.tenant = "other".into(),
            "session" => request.session = "other".into(),
            "conversation" => request.conversation = "other".into(),
            "missing revision" => request.named.expected_revision = None,
            _ => request.named.expected_revision = Some(2),
        }
        assert_eq!(
            r.replacer.submit(r.slot, &grant(), request),
            Err(refusal),
            "{wrong}"
        );
        assert_eq!(r.sink.writes(), Writes::default());
        assert!(r
            .replacer
            .owner()
            .read(r.slot, |s| s.attachment(&c("phone")).is_none()
                && s.receipt_count() == 0)
            .unwrap());
    }
    r.replacer
        .submit(r.slot, &grant(), submit("scope", 60_000))
        .unwrap();
    prepared(&r, "scope").await;
    let mut expired = grant();
    expired.credential_expires_at = Some(0);
    assert_eq!(
        r.replacer.submit(r.slot, &expired, submit("scope", 60_000)),
        Err(ReplaceRefusal::Forbidden)
    );
    assert_eq!(r.sink.writes().accepts, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn a_role_projection_cannot_roll_back_the_topology_or_change_conversation() {
    let r = rig();
    let owner = r.replacer.owner();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    r.replacer.role_changed(&c("laptop"), "cnv", 9, "observer");
    r.replacer.role_changed(&c("laptop"), "cnv", 8, "speaker");
    r.replacer
        .role_changed(&c("laptop"), "another", 10, "speaker");
    assert_eq!(owner.read(r.slot, |s| s.topology_revision()).unwrap(), 9);
    assert_eq!(owner.role_of(&c("laptop")).as_deref(), Some("observer"));
    assert_eq!(
        r.replacer
            .submit(r.slot, &grant(), submit("old-revision", 60_000)),
        Err(ReplaceRefusal::Conflict)
    );
    assert_eq!(r.sink.writes(), Writes::default());
    r.stop.cancel();
}

#[tokio::test]
async fn target_resolves_the_accepted_record_only_during_its_live_window() {
    let r = accepted_rig("record-check").await;
    let original = o("record-check");
    let accepted = r.replacer.accepted(r.slot, &original).await.unwrap();
    assert!(r.replacer.find_record("record-check").is_none());
    assert!(r.replacer.find_record(original.as_str()).is_none());
    assert!(r.replacer.find_record("foreign-record").is_none());
    let (key, id, slot, _) = r.replacer.find_record(&accepted.record_id).unwrap();
    assert_eq!(id, original);
    assert_eq!(key, submit("record-check", 60_000).key);
    assert_eq!(slot, r.slot);
    r.replacer.cancel(slot, &id);
    assert!(r.replacer.find_record(&accepted.record_id).is_none());
    eventually("cancel settled", || finished(&r, "record-check").is_some()).await;
    r.replacer.forget(&id);
    assert!(r.replacer.find(&key).is_none());
    assert!(r.replacer.find_record(&accepted.record_id).is_none());
    assert_eq!(
        r.replacer.stored(&key).unwrap().unwrap().accepted.record_id,
        accepted.record_id
    );
    r.stop.cancel();
}

#[tokio::test]
async fn telephone_context_needs_the_committed_handle_for_this_principal_and_operation() {
    let r = rig();
    let owner = r.replacer.owner();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", r.slot, "cnv");
    owner.project_owner(c("bob"), "conn-bob", "idn-bob", r.slot, "cnv");
    let operation = "op-await-accept";
    let submit = scoped(operation);
    let key = submit.key.clone();
    let original = o(operation);
    r.sink.hold_accept.store(true, Ordering::Release);
    r.sink.hold();
    let result = r.replacer.submit(r.slot, &grant(), submit);
    let bound = r.carriers.bind_target(&original, telephone("dev-phone"));
    let before = r.carriers.snapshot(Some(&original));
    r.sink.release();
    result.unwrap();
    assert!(bound);
    assert!(before.origin.is_none() && before.context.is_none());

    let accepted = r.replacer.accepted(r.slot, &original).await.unwrap();
    let after = r.carriers.snapshot(Some(&original));
    let origin = after.origin.unwrap();
    assert_eq!(origin.request.operation_id, operation);
    assert_ne!(origin.request.operation_id, original.as_str());
    assert_eq!(origin.record_id, accepted.record_id);
    assert_eq!(
        after.context.unwrap().operation_record_id,
        accepted.record_id
    );
    for foreign in [
        crate::session_runtime::durable_sink::replacement_id(
            KEYS.tenant,
            KEYS.principal + 1,
            operation,
        )
        .unwrap(),
        OriginalId::new(operation).unwrap(),
    ] {
        let other = r.carriers.snapshot(Some(&foreign));
        assert!(other.origin.is_none() && other.context.is_none());
    }
    let current = r.sink.memory.record(&key).unwrap().accepted;
    let mut stale = current.clone();
    stale.accepted_revision += 1;
    let mut unrelated = current.clone();
    unrelated.record_id.push_str("-other");
    for wrong in [stale, unrelated] {
        assert_eq!(
            r.sink.memory.finish(&wrong, &Finish::Unknown, &[]),
            Err(DurableError::NotOpen)
        );
    }
    assert_eq!(r.sink.memory.record(&key).unwrap().accepted, current);
    assert_eq!(r.sink.writes().finishes, 0);
    r.stop.cancel();
}
#[path = "replace_peer_tests.rs"]
mod peer_resources;

#[path="replace_terminal_tests.rs"]
mod terminal;
