#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! The Session runtime must keep the reducer's semantics for the move traces
//! in `docs/developer/orchestration-readiness/model-traces.json` (the guide
//! requires identical semantics at the selected Rust placement).
//!
//! Each test drives one reference trace through the runtime. Every model event
//! is listed in order and is either mapped to a runtime call with the
//! equivalent outcome, or named as owned by another component (adapter-local
//! transport preparation, the notification worker, or directory admission
//! capacity). `trace_events` checks the list against the JSON, so a changed
//! trace fails here until the mapping is reviewed.
use connect_session_runtime::*;
use std::path::PathBuf;

/// Test fixture: publish a full permit for the participant (as the
/// membership owner would once it is present), then attach through the
/// gate.
trait AdmitForTest {
    fn admit_attachment(
        &mut self,
        connection: ConnectionId,
        participant: ParticipantId,
    ) -> Result<u64, MoveError>;
}

impl AdmitForTest for Session {
    fn admit_attachment(
        &mut self,
        connection: ConnectionId,
        participant: ParticipantId,
    ) -> Result<u64, MoveError> {
        if self.permit_of(&participant).is_none() {
            self.permit_for_test(
                &participant,
                Some(Permit {
                    epoch: 1,
                    may_send: true,
                    may_receive: true,
                }),
            );
        }
        self.attach(connection, participant)
    }
}

fn trace_events(id: &str) -> Vec<String> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/developer/orchestration-readiness/model-traces.json");
    let doc: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let case = doc["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == id)
        .expect("trace exists");
    case["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["event"].as_str().unwrap().to_owned())
        .collect()
}

/// Model event → how the runtime covers it.
#[derive(Debug)]
enum Step {
    Runtime(&'static str),
    Adapter(&'static str),
    Notifier(&'static str),
    Admission(&'static str),
}

fn check(id: &str, steps: &[Step]) {
    let events: Vec<&str> = steps
        .iter()
        .map(|s| match s {
            Step::Runtime(e) | Step::Adapter(e) | Step::Notifier(e) | Step::Admission(e) => *e,
        })
        .collect();
    assert_eq!(
        events,
        trace_events(id),
        "{id}: reference trace changed; review the runtime mapping"
    );
}

fn c(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}
fn p(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
fn o(s: &str) -> OriginalId {
    OriginalId::new(s).unwrap()
}
fn rx(track: &str) -> TrackKey {
    TrackKey {
        track: TrackId::new(track).unwrap(),
        direction: Direction::Receive,
    }
}

fn session() -> Session {
    let mut s = Session::new(16);
    s.admit_attachment(c("old"), p("alice")).unwrap();
    s.admit_attachment(c("peer"), p("bob")).unwrap();
    s.admit_attachment(c("target"), p("alice")).unwrap();
    for k in ["mic", "camera"] {
        let t = TrackId::new(k).unwrap();
        s.subscribe(Edge {
            source: c("old"),
            receiver: c("peer"),
            track: t.clone(),
        })
        .unwrap();
        s.subscribe(Edge {
            source: c("peer"),
            receiver: c("old"),
            track: t,
        })
        .unwrap();
    }
    s
}

fn replace(drain: u64) -> MoveRequest {
    MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        original: o("op7"),
        digest: "d".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("alice"),
            old: c("old"),
            new: c("target"),
        },
        required: vec![rx("mic"), rx("camera")],
        deadline: 1_000,
        drain: Some(DrainPolicy { duration: drain }),
        durable: true,
        successor_may_receive: [c("peer")].into(),
    }
}

fn has(effects: &[Effect], f: impl Fn(&Effect) -> bool) -> bool {
    effects.iter().any(f)
}

fn prepare(s: &mut Session, request: MoveRequest) -> u64 {
    // connection.replace / session.handoff → ORCH-*/begin: journal.reserveMoveAndOutbox
    let AdmitOutcome::Accepted(begin) = s.admit(request.clone()).unwrap() else {
        panic!()
    };
    assert!(has(&begin, |e| matches!(e, Effect::RecordIntent { .. })));
    assert!(
        !has(&begin, |e| matches!(e, Effect::Prepare { .. })),
        "durable profile prepares only after the reservation commits"
    );
    assert_eq!(s.phase(&request.original), Some(&MovePhase::Reserving));
    // move.reserved → ORCH-REPLACE/prepare: adapter.preparePrivateCandidate
    let prepared = s.reserved(&request.original);
    match prepared.as_slice() {
        [Effect::Prepare { generation, .. }] => *generation,
        other => panic!("{other:?}"),
    }
}

#[test]
fn m01_one_switch_receipt_precedes_presentation() {
    check(
        "M01",
        &[
            Step::Runtime("connection.replace"),
            Step::Runtime("move.reserved"),
            Step::Adapter("target-owned-preparation"),
            Step::Adapter("prepared-resources"),
            Step::Runtime("decoder-ready"),
            Step::Runtime("decoder-ready"),
            Step::Runtime("decoder-ready"),
            Step::Runtime("decoder-ready"),
            Step::Runtime("move.publish-request"),
            Step::Runtime("physical-publication"),
            Step::Runtime("physical-publication"),
            Step::Notifier("notice.retry"),
            Step::Notifier("publication-receipt"),
            Step::Notifier("publication-receipt"),
            Step::Runtime("move.presented"),
            Step::Runtime("move.presented"),
        ],
    );
    let mut s = session();
    let g = prepare(&mut s, replace(500));
    // decoder-ready with only the microphone: usableTracks rejects (not runnable).
    assert_eq!(
        s.observe_ready(&o("op7"), &rx("mic"), g).0,
        ReadyOutcome::Satisfied { remaining: 1 }
    );
    assert_eq!(s.begin_cut(&o("op7"), 1), Err(CutRefusal::NotReady));
    // decoder-ready naming a foreign track: rejected, nothing cleared.
    assert_eq!(
        s.observe_ready(&o("op7"), &rx("foreign"), g).0,
        ReadyOutcome::Stale
    );
    // decoder-ready from the old decoder binding: currentBinding rejects.
    assert_eq!(
        s.observe_ready(&o("op7"), &rx("camera"), g + 1).0,
        ReadyOutcome::Stale
    );
    // decoder-ready, current binding, every track: private-ready.
    assert_eq!(
        s.observe_ready(&o("op7"), &rx("camera"), g).0,
        ReadyOutcome::AllReady
    );
    // move.publish-request → core.compareAndPublishOriginal
    let plan = s.begin_cut(&o("op7"), 2).unwrap();
    // physical-publication → notify.originalPublication + journal.settleOriginalCut; selection draining
    let after = s
        .complete_cut(&plan.attempt, CutOutcome::Published, 3)
        .unwrap();
    assert!(has(&after, |e| matches!(
        e,
        Effect::Settle {
            state: ReceiptState::Published { .. },
            ..
        }
    )));
    assert!(has(&after, |e| matches!(e, Effect::Hint { .. })));
    assert!(matches!(
        s.phase(&o("op7")),
        Some(MovePhase::Draining { .. })
    ));
    // second physical-publication: out-of-state
    assert_eq!(
        s.complete_cut(&plan.attempt, CutOutcome::Published, 4),
        Err(MoveError::NotPreparing)
    );
    assert_eq!(s.route_generation(), plan.attempt.route_generation);
    // notice.retry / publication-receipt belong to the notification worker and
    // never retire the old receiver: the move is still draining.
    assert!(matches!(
        s.phase(&o("op7")),
        Some(MovePhase::Draining { .. })
    ));
    // move.presented with only the camera: usableTracks rejects.
    assert!(s.presented(&o("op7"), &[rx("camera")]).is_empty());
    // move.presented with every required track: adapter.retireOldReceiver; selection successor.
    let retired = s.presented(&o("op7"), &[rx("mic"), rx("camera")]);
    assert!(has(&retired, |e| matches!(
        e,
        Effect::RetireReceiver {
            reason: RetireReason::Takeover,
            ..
        }
    )));
    assert!(matches!(s.phase(&o("op7")), Some(MovePhase::Alone { .. })));
}

#[test]
fn m02_revocation_before_publish_aborts_the_private_candidate() {
    check(
        "M02",
        &[
            Step::Runtime("connection.replace"),
            Step::Runtime("move.reserved"),
            Step::Adapter("target-owned-preparation"),
            Step::Adapter("prepared-resources"),
            Step::Runtime("move.target-withdrawn"),
            Step::Runtime("decoder-ready"),
            Step::Runtime("move.publish-request"),
        ],
    );
    let mut s = session();
    let g = prepare(&mut s, replace(500));
    // move.target-withdrawn → fenceCandidate, discardCandidate, releaseOriginalReservation
    let withdrawn = s.withdraw(&p("alice"), Withdrawal::All, 1);
    assert!(has(&withdrawn, |e| matches!(e, Effect::Discard { .. })));
    assert!(has(&withdrawn, |e| matches!(
        e,
        Effect::ReleaseReservation { .. }
    )));
    assert!(has(&withdrawn, |e| matches!(e, Effect::FenceRoutes { .. })));
    // decoder-ready: targetAuthorized rejects.
    assert_eq!(
        s.observe_ready(&o("op7"), &rx("mic"), g).0,
        ReadyOutcome::Stale
    );
    // move.publish-request: out-of-state.
    assert_eq!(s.begin_cut(&o("op7"), 1), Err(CutRefusal::NotPreparing));
}

#[test]
fn m03_uncertain_cut_resolves_with_the_original_witness() {
    check(
        "M03",
        &[
            Step::Runtime("connection.replace"),
            Step::Runtime("move.reserved"),
            Step::Adapter("target-owned-preparation"),
            Step::Adapter("prepared-resources"),
            Step::Runtime("decoder-ready"),
            Step::Runtime("move.publish-request"),
            Step::Runtime("move.publish-unknown"),
            Step::Runtime("move.publish-request"),
            Step::Runtime("move.target-withdrawn"),
            Step::Runtime("physical-publication"),
            Step::Notifier("notice.retry"),
            Step::Notifier("publication-receipt"),
            Step::Runtime("move.drain-expiry"),
            Step::Notifier("notification-expiry"),
        ],
    );
    let mut s = session();
    let g = prepare(&mut s, replace(997));
    s.observe_ready(&o("op7"), &rx("mic"), g);
    s.observe_ready(&o("op7"), &rx("camera"), g);
    let plan = s.begin_cut(&o("op7"), 1).unwrap();
    // move.publish-unknown → executor.reconcileOriginalCut
    let unknown = s
        .complete_cut(&plan.attempt, CutOutcome::Uncertain, 2)
        .unwrap();
    assert!(has(&unknown, |e| matches!(e, Effect::Reconcile { .. })));
    // move.publish-request: out-of-state while the original cut is unresolved.
    assert_eq!(s.begin_cut(&o("op7"), 2), Err(CutRefusal::InFlight));
    // move.target-withdrawn during the cut → authority.fenceCandidate now.
    let withdrawn = s.withdraw(&p("alice"), Withdrawal::Send, 1);
    assert!(has(
        &withdrawn,
        |e| matches!(e, Effect::FenceSenders { senders } if senders.contains(&c("target")))
    ));
    // physical-publication (the original witness) → draining; the withdrawal
    // then removes the published sender's routes in the same turn.
    let published = s
        .complete_cut(&plan.attempt, CutOutcome::Published, 3)
        .unwrap();
    assert!(matches!(
        s.phase(&o("op7")),
        Some(MovePhase::Draining { until: 1_000, .. })
    ));
    assert!(has(
        &published,
        |e| matches!(e, Effect::FenceRoutes { senders, .. } if senders == &vec![c("target")])
    ));
    assert!(s.edges().all(|e| e.source != c("target")));
    // move.drain-expiry at now=1000 → adapter.retireOldReceiver
    let expired = s.expire(&o("op7"), TimerKind::Drain, 1_000);
    assert!(has(&expired, |e| matches!(
        e,
        Effect::RetireReceiver {
            reason: RetireReason::Deadline,
            ..
        }
    )));
}

#[test]
fn m04_definite_preparation_refusal_keeps_the_original_route() {
    check(
        "M04",
        &[
            Step::Admission("session.handoff"),
            Step::Runtime("session.handoff"),
            Step::Runtime("move.reserved"),
            Step::Runtime("move.prepare-refused"),
        ],
    );
    // The first session.handoff is refused by finite outbox capacity at the
    // admission front (scoped control registry), before any Session turn.
    let mut s = Session::new(16);
    s.admit_attachment(c("alice"), p("alice")).unwrap();
    s.admit_attachment(c("bob"), p("bob")).unwrap();
    s.admit_attachment(c("customer"), p("customer")).unwrap();
    let t = TrackId::new("audio").unwrap();
    s.subscribe(Edge {
        source: c("alice"),
        receiver: c("customer"),
        track: t.clone(),
    })
    .unwrap();
    s.subscribe(Edge {
        source: c("customer"),
        receiver: c("alice"),
        track: t,
    })
    .unwrap();
    let before: Vec<Edge> = s.edges().cloned().collect();
    let request = MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        original: o("h1"),
        digest: "h".into(),
        variant: MoveVariant::TransferResponsibility {
            from: p("alice"),
            from_connection: c("alice"),
            to: p("bob"),
            to_connection: c("bob"),
            disposition: Disposition::Observe,
            scope: RoleScope::Session,
        },
        required: vec![rx("audio")],
        deadline: 1_000,
        drain: None,
        durable: true,
        successor_may_receive: [c("customer")].into(),
    };
    prepare(&mut s, request);
    // move.prepare-refused → adapter.discardCandidate + executor.releaseOriginalReservation
    let refused = s.prepare_refused(&o("h1"));
    assert!(has(&refused, |e| matches!(e, Effect::Discard { .. })));
    assert!(has(&refused, |e| matches!(
        e,
        Effect::ReleaseReservation { .. }
    )));
    assert_eq!(s.phase(&o("h1")), Some(&MovePhase::Refused));
    assert_eq!(
        s.edges().cloned().collect::<Vec<_>>(),
        before,
        "incumbent route unchanged"
    );
}

#[test]
fn m13_late_reservation_after_withdrawal_never_activates() {
    check(
        "M13",
        &[
            Step::Runtime("connection.replace"),
            Step::Runtime("move.target-withdrawn"),
            Step::Runtime("move.reserved"),
            Step::Runtime("move.publish-request"),
        ],
    );
    let mut s = session();
    let AdmitOutcome::Accepted(_) = s.admit(replace(500)).unwrap() else {
        panic!()
    };
    // move.target-withdrawn while reserving → fenceCandidate and settle. The
    // model's inspectOriginalReservation is not a run-time durable read here:
    // the ordered durable writer reports how the reservation ended, and a late
    // success is released below (boundary ruling, 2026-12-13).
    let withdrawn = s.withdraw(&p("alice"), Withdrawal::All, 1);
    assert!(has(&withdrawn, |e| matches!(e, Effect::Settle { .. })));
    assert!(
        !has(&withdrawn, |e| matches!(e, Effect::Discard { .. })),
        "nothing was prepared"
    );
    // move.reserved arrives late → executor.releaseOriginalReservation only.
    assert_eq!(
        s.reserved(&o("op7")),
        vec![Effect::ReleaseReservation { original: o("op7") }]
    );
    assert_eq!(s.begin_cut(&o("op7"), 1), Err(CutRefusal::NotPreparing));
}

#[test]
fn m14_a_notification_timer_cannot_end_the_predecessor_drain() {
    check(
        "M14",
        &[
            Step::Runtime("connection.replace"),
            Step::Runtime("move.reserved"),
            Step::Adapter("target-owned-preparation"),
            Step::Adapter("prepared-resources"),
            Step::Runtime("decoder-ready"),
            Step::Runtime("move.publish-request"),
            Step::Runtime("physical-publication"),
            Step::Runtime("move.drain-expiry"),
            Step::Runtime("move.drain-expiry"),
        ],
    );
    let mut s = session();
    let g = prepare(&mut s, replace(1_000));
    s.observe_ready(&o("op7"), &rx("mic"), g);
    s.observe_ready(&o("op7"), &rx("camera"), g);
    let plan = s.begin_cut(&o("op7"), 1).unwrap();
    s.complete_cut(&plan.attempt, CutOutcome::Published, 1)
        .unwrap();
    // A timer of another kind at now=5000: drainTimerMatches rejects.
    assert!(s
        .expire(&o("op7"), TimerKind::Preparation, 5_000)
        .is_empty());
    assert!(matches!(
        s.phase(&o("op7")),
        Some(MovePhase::Draining { .. })
    ));
    // The drain timer at now=1001 → adapter.retireOldReceiver.
    let expired = s.expire(&o("op7"), TimerKind::Drain, 1_001);
    assert!(has(&expired, |e| matches!(
        e,
        Effect::RetireReceiver {
            reason: RetireReason::Deadline,
            ..
        }
    )));
}
