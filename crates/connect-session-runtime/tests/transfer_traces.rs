#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! The Session runtime must keep the transfer traces in
//! `docs/developer/orchestration-readiness/transfer-traces.json`. This is an
//! integration test because the runtime's own source may not include or read files.
use connect_session_runtime::handoff::*;
use connect_session_runtime::*;
use std::collections::BTreeSet;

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

fn c(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}
fn p(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
fn o(s: &str) -> OriginalId {
    OriginalId::new(s).unwrap()
}
fn t(s: &str) -> TrackId {
    TrackId::new(s).unwrap()
}
fn e(source: &str, receiver: &str) -> Edge {
    Edge {
        source: c(source),
        receiver: c(receiver),
        track: t("audio"),
    }
}
fn tx() -> TrackKey {
    TrackKey {
        track: t("audio"),
        direction: Direction::Send,
    }
}
fn has(s: &Session, source: &str, receiver: &str) -> bool {
    s.edges().any(|x| x == &e(source, receiver))
}
fn edges(s: &Session) -> BTreeSet<(String, String)> {
    s.edges()
        .map(|x| (x.source.to_string(), x.receiver.to_string()))
        .collect()
}
fn set(xs: &[&str]) -> BTreeSet<ConnectionId> {
    xs.iter().map(|x| c(x)).collect()
}

/// Customer `r`, agent `a` (primary), supervisor `x` listening to both, and
/// the consultant's fresh device `b`.
fn fixture() -> Session {
    let mut s = Session::new(64);
    s.admit_attachment(c("r"), p("customer")).unwrap();
    s.admit_attachment(c("a"), p("agent")).unwrap();
    s.admit_attachment(c("x"), p("supervisor")).unwrap();
    s.admit_attachment(c("b"), p("consultant")).unwrap();
    for (src, rcv) in [("r", "a"), ("a", "r"), ("a", "x"), ("r", "x")] {
        s.subscribe(e(src, rcv)).unwrap();
    }
    s
}

fn consult_request(original: &str, durable: bool) -> ConsultRequest {
    ConsultRequest {
        original: o(original),
        digest: format!("d-{original}"),
        remote: c("r"),
        primary: c("a"),
        candidate: c("b"),
        primary_tracks: vec![t("audio")],
        candidate_tracks: vec![t("audio")],
        required: vec![tx()],
        deadline: 100,
        hold: HoldTreatment::Silence,
        durable,
    }
}

fn accepted(a: Result<Admitted, HandoffError>) -> Vec<HandoffEffect> {
    match a.expect("admitted") {
        Admitted::Accepted(e) => e,
        other => panic!("expected acceptance, got {other:?}"),
    }
}

fn candidate_generation(s: &Session) -> u64 {
    s.attachment(&c("b")).unwrap().generation
}

/// Admit, prepare and apply a consultation.
fn applied(s: &mut Session, h: &mut Handoffs) -> OriginalId {
    accepted(h.consult(s, consult_request("k1", false)));
    let g = candidate_generation(s);
    let (outcome, fx) = h.observe_ready(&o("k1"), &tx(), g);
    assert_eq!(outcome, ReadyOutcome::AllReady);
    assert_eq!(fx, vec![HandoffEffect::Runnable { original: o("k1") }]);
    h.apply(s, &o("k1"), 1).expect("applies");
    o("k1")
}

fn handoff_request(original: &str, disposition: Disposition) -> HandoffRequest {
    HandoffRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        original: o(original),
        digest: format!("d-{original}"),
        consultation: Some(o("k1")),
        private_audio_heard: true,
        from: p("agent"),
        from_connection: c("a"),
        to: p("consultant"),
        to_connection: c("b"),
        disposition,
        scope: RoleScope::Session,
        required: vec![tx()],
        deadline: 200,
        durable: false,
        successor_may_receive: set(&["r"]),
        successor_audience: set(&["r", "x"]),
        observer_may_receive: set(&["r"]),
    }
}

// V3 extends the frozen M01–M16 reference scenarios. This corpus also drives
// the normal server and signed SDK fixtures in consultation/groups/handoff.
#[test]
fn linked_transfer_traces_preserve_the_floor_until_duplex_and_publish_once() {
    let corpus: serde_json::Value = serde_json::from_str(include_str!(
        "../../../docs/developer/orchestration-readiness/transfer-traces.json"
    ))
    .unwrap();
    assert_eq!(corpus["transaction"], "TX-011");
    assert_eq!(corpus["command"], "session.handoff");
    let cases = corpus["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 4);
    let mut seen = BTreeSet::new();
    for case in cases {
        let id = case["id"].as_str().unwrap();
        let observe = case["observer_receives"].as_bool().unwrap();
        let conversation = case["conversation_revision_delta"].as_u64().unwrap();
        assert!(conversation <= 1 && seen.insert((observe, conversation)));
        let disposition = match case["outgoing"].as_str().unwrap() {
            "observe" if observe => Disposition::Observe,
            "leave" if !observe => Disposition::Leave,
            _ => panic!("invalid disposition for {id}"),
        };
        let mut s = fixture();
        let mut h = Handoffs::new(16);
        applied(&mut s, &mut h);
        let private = edges(&s);
        let mut request = handoff_request(id, disposition);
        request.scope = match case["role_scope"].as_str().unwrap() {
            "session" if conversation == 0 => RoleScope::Session,
            "conversation" if conversation == 1 => RoleScope::Conversation {
                default_revision: 7,
            },
            _ => panic!("invalid role scope for {id}"),
        };
        request.durable = true;
        let receive = TrackKey {
            track: t("audio"),
            direction: Direction::Receive,
        };
        request.required.push(receive.clone());
        if case["id"] == corpus["refusal"]["before"] {
            let mut missing = request.clone();
            missing.original = o(corpus["refusal"]["operation"].as_str().unwrap());
            missing.consultation = None;
            assert_eq!(h.handoff(&mut s, missing), Err(HandoffError::Busy));
            assert_eq!(edges(&s), private);
            assert_eq!(s.work().publications, 0);
        }
        let original = o(id);
        let effects = accepted(h.handoff(&mut s, request));
        assert_eq!(
            effects,
            vec![
                HandoffEffect::RecordIntent {
                    original: original.clone(),
                    digest: format!("d-{id}"),
                    verb: Verb::Handoff,
                    linked: Some(o("k1")),
                },
                HandoffEffect::Session(Effect::Schedule {
                    original: original.clone(),
                    at: 200,
                    timer: TimerKind::Preparation,
                }),
            ],
            "{id} reserves exactly one linked intent and arms its preparation deadline"
        );
        let mut rows = vec![s.move_transition(&original).unwrap()];
        let generation = candidate_generation(&s);
        assert_eq!(
            s.reserved(&original),
            vec![Effect::Prepare {
                original: original.clone(),
                candidate: c("b"),
                generation,
                required: vec![tx(), receive.clone()],
            }]
        );
        rows.push(s.move_transition(&original).unwrap());
        assert_eq!(
            s.observe_ready(&original, &receive, generation + 1),
            (ReadyOutcome::Stale, vec![])
        );
        assert_eq!(
            s.observe_ready(&original, &tx(), generation),
            (ReadyOutcome::Satisfied { remaining: 1 }, vec![])
        );
        assert_eq!(
            s.observe_ready(&original, &tx(), generation),
            (ReadyOutcome::Duplicate, vec![])
        );
        assert_eq!(
            s.begin_cut(&original, 2),
            Err(connect_session_runtime::CutRefusal::NotReady)
        );
        assert_eq!(edges(&s), private, "{id} one-way evidence");
        assert_eq!(
            s.observe_ready(&original, &receive, generation),
            (
                ReadyOutcome::AllReady,
                vec![Effect::Runnable {
                    original: original.clone()
                }]
            )
        );
        let plan = s.begin_cut(&original, 3).unwrap();
        rows.push(s.move_transition(&original).unwrap());
        assert_eq!(edges(&s), private, "{id} awaiting physical publication");
        h.cut_completed(&mut s, &plan.attempt, CutOutcome::Published, 4)
            .unwrap();
        rows.push(s.move_transition(&original).unwrap());
        assert_eq!(serde_json::json!(rows), corpus["linked_publication"]);
        assert!(has(&s, "r", "b") && has(&s, "b", "r"));
        assert_eq!(has(&s, "r", "a"), observe);
        assert_eq!(has(&s, "b", "a"), observe);
        assert!(!s.attachment(&c("a")).unwrap().sends);
        assert_eq!(
            s.attachment(&c("a")).unwrap().state == AttachmentState::Retired,
            !observe
        );
        assert!(h
            .cut_completed(&mut s, &plan.attempt, CutOutcome::Published, 5)
            .is_err());
        assert_eq!(s.work().publications, 1);
    }
}
