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
    OriginalId::new(s).unwrap()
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
}
impl Sink {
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
    fn accept(&self, record: &AcceptRecord) -> Result<Accept, DurableError> {
        self.memory.accept(record)
    }
    fn begin_external(
        &self,
        a: &AcceptedRef,
        attempt: &ExternalAttempt,
    ) -> Result<(), DurableError> {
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
}
impl ReplaceMedia for Media {
    fn media(&self, _slot: SlotRef, effect: Effect, _live: &ReplaceLive) -> Vec<MediaEffect> {
        self.effects.lock().unwrap().push(effect);
        Vec::new()
    }
    fn cut(&self, _slot: SlotRef, plan: CutPlan, live: &ReplaceLive) -> Vec<MediaEffect> {
        // The snapshot names the replace being cut.
        assert_eq!(live.original, plan.original.as_str());
        self.cuts.lock().unwrap().push(plan);
        Vec::new()
    }
    fn notice(&self, _slot: SlotRef, _effect: Effect, _live: &ReplaceLive) -> Vec<MediaEffect> {
        Vec::new()
    }
    fn event(&self, _slot: SlotRef, _event: OwnerEvent, _live: &ReplaceLive) -> Vec<MediaEffect> {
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
    let carriers = ReplaceCarriers::new(sink.clone(), media.clone(), fresh.clone(), budgets);
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, carriers.clone(), stop.clone());
    let replacer = Replacer::new(owner, carriers.clone());
    let slot = replacer
        .owner()
        .open(SessionKey {
            tenant: TenantId::new("tnt").unwrap(),
            session: SessionId::new("ses").unwrap(),
        })
        .unwrap();
    replacer
        .owner()
        .turn(slot, |s| {
            // The Session gate admits only permitted participants.
            s.project_permit(&p("alice"), 1).unwrap();
            s.project_permit(&p("bob"), 1).unwrap();
            s.attach(c("laptop"), p("alice")).unwrap();
            s.attach(c("bob"), p("bob")).unwrap();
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
        credential: "cred".into(),
        identity: "idn-alice".into(),
        may_replace: true,
        participant_identity: "idn-alice".into(),
        target_identity: "idn-alice".into(),
        revocable_elsewhere: false,
        keys: KEYS,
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
        session: "ses".into(),
        participant: p("alice"),
        old: c("laptop"),
        new: c("phone"),
        required: vec![audio(Direction::Receive), audio(Direction::Send)],
        within,
        recipients: vec!["idn-alice".into(), "idn-bob".into()],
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
        r.media.effects.lock().unwrap().iter().any(
            |e| matches!(e, Effect::Prepare { original, .. } if original.as_str() == operation),
        )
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
    r.replacer
        .set_result(&o("op-ok"), r#"{"generation":2}"#.into());
    r.sink.hold();
    r.replacer
        .complete_cut(r.slot, &plan.original, CutOutcome::Published);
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
    r.replacer
        .complete_cut(r.slot, &plan.original, CutOutcome::Published);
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
    r.replacer
        .complete_cut(r.slot, &plan.original, CutOutcome::Published);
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
            code: "expired".into()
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
        session: "ses".into(),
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
    r.replacer
        .complete_cut(r.slot, &plan.original, CutOutcome::Published);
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
    let original = || "op-tel".to_owned();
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
    r.carriers.report(owner_only);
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
    r.carriers.report(vec![MediaEffect::CutBegun {
        original: original(),
        revision: 4,
    }]);
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 2,
            ..Default::default()
        }
    );
    r.carriers.report(vec![MediaEffect::Finished {
        original: original(),
        outcome: FinishOutcome::Unknown,
    }]);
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
    r.replacer
        .complete_cut(r.slot, &plan.original, CutOutcome::Published);
    eventually("finish", || finished(&r, "op-late-cancel").is_some()).await;
    let done = finished(&r, "op-late-cancel").unwrap();
    assert_eq!(done.state, DurableState::Completed, "not cancelled");
    r.stop.cancel();
}
