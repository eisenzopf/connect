//! Unit and property tests for the handoff family. Pure memory: no I/O.
use super::*;
use crate::session::Direction;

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
            self.permit(
                &participant,
                Some(crate::session::Permit {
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
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o(original),
        digest: format!("d-{original}"),
        consultation: Some(o("k1")),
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

fn return_request(original: &str) -> ReturnRequest {
    ReturnRequest {
        original: o(original),
        digest: format!("d-{original}"),
        consultation: o("k1"),
        retained: c("r"),
        authorized: [("r", "a"), ("a", "r"), ("a", "x")]
            .into_iter()
            .map(|(x, y)| (c(x), c(y)))
            .collect(),
    }
}

/// The privacy rule the module promises. Returns the first violation.
fn violation(s: &Session, h: &Handoffs) -> Option<String> {
    for (cid, k) in &h.consultations {
        let (primary, candidate) = (&k.request.primary, &k.request.candidate);
        for edge in s.edges() {
            let touches = |x: &ConnectionId| x == primary || x == candidate;
            if !k.phase.private_floor() {
                if &edge.source == candidate || &edge.receiver == candidate {
                    return Some(format!("{cid}: unapplied candidate has route {edge:?}"));
                }
            } else if (touches(&edge.source) || touches(&edge.receiver))
                && !(touches(&edge.source) && touches(&edge.receiver))
            {
                return Some(format!("{cid}: private route leaks {edge:?}"));
            }
        }
    }
    None
}

// ---- prepare ------------------------------------------------------------

#[test]
fn consult_prepares_muted_and_changes_no_route_until_applied() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let before = edges(&s);
    let fx = accepted(h.consult(&s, consult_request("k1", false)));
    let g = candidate_generation(&s);
    assert_eq!(
        fx,
        vec![
            HandoffEffect::RecordIntent {
                original: o("k1"),
                digest: "d-k1".into(),
                verb: Verb::Consult,
                linked: None
            },
            HandoffEffect::PrepareMuted {
                original: o("k1"),
                candidate: c("b"),
                generation: g,
                required: vec![tx()]
            },
            HandoffEffect::Schedule {
                original: o("k1"),
                at: 100,
                timer: TimerKind::Preparation
            },
        ]
    );
    assert_eq!(edges(&s), before);
    assert_eq!(h.apply(&mut s, &o("k1"), 1), Err(ApplyRefusal::NotReady));
    // A muted candidate cannot be given a route by another path.
    assert!(!h.admits(&e("r", "b")));
    assert!(!h.admits(&e("b", "x")));
    assert!(h.admits(&e("x", "r")));
}

#[test]
fn apply_fences_outside_receivers_bridges_privately_and_holds_the_remote() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    h.observe_ready(&o("k1"), &tx(), candidate_generation(&s));
    let fx = h.apply(&mut s, &o("k1"), 1).unwrap();
    let want: BTreeSet<(String, String)> = [("r", "x"), ("a", "b"), ("b", "a")]
        .into_iter()
        .map(|(x, y)| (x.into(), y.into()))
        .collect();
    assert_eq!(edges(&s), want);
    let rg = s.route_generation();
    assert!(fx.contains(&HandoffEffect::StartHold {
        original: o("k1"),
        remote: c("r"),
        treatment: HoldTreatment::Silence
    }));
    assert_eq!(
        fx.last(),
        Some(&HandoffEffect::Settle {
            original: o("k1"),
            outcome: Outcome::Applied {
                route_generation: rg
            }
        })
    );
    // The withdrawn routes were fenced through the executor.
    let fenced: BTreeSet<Edge> = fx
        .iter()
        .filter_map(|x| match x {
            HandoffEffect::Session(Effect::FenceRoutes { removed, .. }) => Some(removed.clone()),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(
        fenced,
        [e("a", "r"), e("a", "x"), e("r", "a")]
            .into_iter()
            .collect()
    );
    assert_eq!(
        h.receipt(&o("k1")).unwrap().state,
        ReceiptState::Published {
            route_generation: rg
        }
    );
    // Media readers see the same single publication.
    s.publish_routes();
    let view = s.route_view().current();
    assert!(!view.admits(&c("a"), &c("r"), &t("audio")));
    assert!(view.admits(&c("a"), &c("b"), &t("audio")));
    // The private floor holds against every other path.
    assert!(!h.admits(&e("a", "r")));
    assert!(!h.admits(&e("r", "b")));
    assert!(!h.admits(&e("b", "x")));
    assert!(h.admits(&e("r", "x")));
    assert_eq!(violation(&s, &h), None);
}

#[test]
fn the_privacy_checker_can_fail() {
    // Counter-test: an unguarded subscription is caught by the checker the
    // property test relies on.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    s.subscribe(e("b", "r")).unwrap();
    assert!(violation(&s, &h).is_some());
}

#[test]
fn durable_consult_waits_for_the_reservation_and_releases_a_late_one() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let fx = accepted(h.consult(&s, consult_request("k1", true)));
    assert!(!fx
        .iter()
        .any(|x| matches!(x, HandoffEffect::PrepareMuted { .. })));
    assert_eq!(h.phase(&o("k1")), Some(&ConsultPhase::Reserving));
    let (outcome, _) = h.observe_ready(&o("k1"), &tx(), candidate_generation(&s));
    assert_eq!(outcome, ReadyOutcome::Stale);
    let fx = h.reserved(&o("k1"));
    assert!(matches!(fx[..], [HandoffEffect::PrepareMuted { .. }]));
    assert_eq!(h.phase(&o("k1")), Some(&ConsultPhase::Preparing));

    // Cancelled while reserving: the late reservation is released.
    let mut s2 = fixture();
    let mut h2 = Handoffs::new(16);
    accepted(h2.consult(&s2, consult_request("k2", true)));
    let fx = h2.cancel(&o("k2")).unwrap();
    assert_eq!(
        fx,
        // No run-time read of durable state: only the outcome is emitted.
        vec![HandoffEffect::Settle {
            original: o("k2"),
            outcome: Outcome::Cancelled
        }]
    );
    assert_eq!(
        h2.reserved(&o("k2")),
        vec![HandoffEffect::ReleaseReservation { original: o("k2") }]
    );
    assert_eq!(h2.reserved(&o("k2")), vec![]);
    // A reservation the writer reports as never committed is forgotten.
    accepted(h2.consult(&s2, consult_request("k3", true)));
    h2.cancel(&o("k3")).unwrap();
    h2.reservation_absent(&o("k3"));
    assert_eq!(h2.reserved(&o("k3")), vec![]);
    assert_eq!(h2.cancel(&o("k2")), Ok(vec![]));
    assert_eq!(h2.live_records(), 0);
    let _ = &mut s2;
    let _ = &mut s;
}

#[test]
fn admission_rules() {
    let s = fixture();
    let mut h = Handoffs::new(16);
    let mut bad = consult_request("k1", false);
    bad.candidate = c("r");
    assert_eq!(h.consult(&s, bad), Err(HandoffError::InvalidRequest));
    let mut bad = consult_request("k1", false);
    bad.candidate = c("nobody");
    assert_eq!(h.consult(&s, bad), Err(HandoffError::UnknownAttachment));
    // The remote's participant cannot be in the private set.
    let mut s2 = fixture();
    s2.admit_attachment(c("r2"), p("customer")).unwrap();
    let mut bad = consult_request("k1", false);
    bad.candidate = c("r2");
    assert_eq!(h.consult(&s2, bad), Err(HandoffError::WrongParticipant));
    // A candidate with a route is not private.
    let mut bad = consult_request("k1", false);
    bad.candidate = c("x");
    assert_eq!(h.consult(&s, bad), Err(HandoffError::InvalidRequest));

    accepted(h.consult(&s, consult_request("k1", false)));
    // Exact replay reads the receipt; another digest conflicts.
    assert!(matches!(
        h.consult(&s, consult_request("k1", false)),
        Ok(Admitted::Replay(_))
    ));
    let mut other = consult_request("k1", false);
    other.digest = "other".into();
    assert_eq!(h.consult(&s, other), Err(HandoffError::Conflict));
    // A second consultation on the same connections is busy.
    assert_eq!(
        h.consult(&s, consult_request("k2", false)),
        Err(HandoffError::Busy)
    );
}

#[test]
fn apply_refuses_changes_late_and_expired_work() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    let g = candidate_generation(&s);
    assert_eq!(
        h.observe_ready(&o("k1"), &tx(), g + 1).0,
        ReadyOutcome::Stale
    );
    h.observe_ready(&o("k1"), &tx(), g);
    assert_eq!(
        h.observe_ready(&o("k1"), &tx(), g).0,
        ReadyOutcome::Duplicate
    );
    assert_eq!(h.apply(&mut s, &o("k1"), 100), Err(ApplyRefusal::Expired));
    // Someone gave the candidate a route behind the guard's back.
    s.subscribe(e("x", "b")).unwrap();
    assert_eq!(h.apply(&mut s, &o("k1"), 1), Err(ApplyRefusal::Changed));
    assert_eq!(h.expire(&o("k1"), TimerKind::Drain, 500), vec![]);
    assert_eq!(h.expire(&o("k1"), TimerKind::Preparation, 99), vec![]);
    let fx = h.expire(&o("k1"), TimerKind::Preparation, 100);
    assert!(fx.contains(&HandoffEffect::Discard {
        original: o("k1"),
        candidate: c("b")
    }));
    assert_eq!(h.receipt(&o("k1")).unwrap().state, ReceiptState::Expired);
    assert_eq!(h.expire(&o("k1"), TimerKind::Preparation, 100), vec![]);
    assert_eq!(h.consultation_of(&c("a")), None);
}

#[test]
fn revocation_before_apply_ends_the_consultation() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    s.withdraw(&p("consultant"), Withdrawal::All, 1);
    let fx = h.withdrawn(&s, &p("consultant"), Withdrawal::All);
    assert!(fx.contains(&HandoffEffect::Settle {
        original: o("k1"),
        outcome: Outcome::Revoked
    }));
    // The candidate departing before apply also revokes.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    s.detach(&c("b"));
    assert!(!h.connection_ended(&c("b")).is_empty());
    assert_eq!(h.receipt(&o("k1")).unwrap().state, ReceiptState::Revoked);
    assert_eq!(h.live_records(), 0);
}
use crate::session::Withdrawal;

// ---- commit -------------------------------------------------------------

// V3 extends the frozen M01–M16 reference scenarios. This corpus also drives
// the normal server and signed SDK fixtures in consultation/groups/handoff.
#[test]
fn linked_transfer_traces_preserve_the_floor_until_duplex_and_publish_once() {
    let corpus: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/developer/orchestration-readiness/transfer-traces.json"
    )))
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
        assert_eq!(s.begin_cut(&original, 2), Err(crate::CutRefusal::NotReady));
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

fn commit(s: &mut Session, h: &mut Handoffs, disposition: Disposition) -> Vec<HandoffEffect> {
    applied(s, h);
    let mut request = handoff_request("h1", disposition);
    request.durable = true;
    let fx = accepted(h.handoff(s, request));
    assert_eq!(
        s.move_transition(&o("h1")),
        Some("ORCH-HANDOFF/begin-linked")
    );
    assert!(matches!(
        s.reserved(&o("h1")).as_slice(),
        [Effect::Prepare { .. }]
    ));
    assert_eq!(
        fx[0],
        HandoffEffect::RecordIntent {
            original: o("h1"),
            digest: "d-h1".into(),
            verb: Verb::Handoff,
            linked: Some(o("k1"))
        }
    );
    // Exactly one intent for one admission.
    assert_eq!(
        fx.iter()
            .filter(|x| matches!(
                x,
                HandoffEffect::RecordIntent { .. }
                    | HandoffEffect::Session(Effect::RecordIntent { .. })
            ))
            .count(),
        1
    );
    assert_eq!(
        h.phase(&o("k1")),
        Some(&ConsultPhase::Committing { handoff: o("h1") })
    );
    let g = candidate_generation(s);
    s.observe_ready(&o("h1"), &tx(), g);
    let h1 = s.begin_cut(&o("h1"), 2).unwrap().attempt;
    // Under the cut in flight the floor still holds.
    assert_eq!(violation(s, h), None);
    h.cut_completed(s, &h1, CutOutcome::Published, 3).unwrap()
}

#[test]
fn handoff_observe_maps_the_held_programme_onto_the_successor() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let fx = commit(&mut s, &mut h, Disposition::Observe);
    let want: BTreeSet<(String, String)> = [
        ("r", "x"),
        ("b", "r"),
        ("b", "x"),
        ("r", "b"),
        ("r", "a"),
        ("b", "a"),
    ]
    .into_iter()
    .map(|(x, y)| (x.into(), y.into()))
    .collect();
    assert_eq!(edges(&s), want);
    assert!(!s.attachment(&c("a")).unwrap().sends);
    assert!(s.attachment(&c("b")).unwrap().sends);
    assert!(fx.contains(&HandoffEffect::StopHold {
        original: o("h1"),
        remote: c("r")
    }));
    assert_eq!(h.phase(&o("k1")), None);
    assert_eq!(h.consultation_of(&c("r")), None);
    assert_eq!(h.live_records(), 0);
    assert!(s.receipt(&o("h1")).unwrap().state.is_terminal());
}

#[test]
fn handoff_leave_retires_the_primary_and_honours_the_audience() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    let mut req = handoff_request("h1", Disposition::Leave);
    req.successor_audience = set(&["r"]); // the supervisor may not hear the consultant
    accepted(h.handoff(&mut s, req));
    let g = candidate_generation(&s);
    s.observe_ready(&o("h1"), &tx(), g);
    let h1 = s.begin_cut(&o("h1"), 2).unwrap().attempt;
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(!s
        .edges()
        .any(|x| x.source == c("a") || x.receiver == c("a")));
    assert!(has(&s, "b", "r") && has(&s, "r", "b"));
    assert!(!has(&s, "b", "x"));
    assert_eq!(
        s.attachment(&c("a")).unwrap().state,
        AttachmentState::Retired
    );
}

#[test]
fn handoff_that_does_not_publish_keeps_the_private_context() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    accepted(h.handoff(&mut s, handoff_request("h1", Disposition::Observe)));
    let g = candidate_generation(&s);
    s.observe_ready(&o("h1"), &tx(), g);
    let h1 = s.begin_cut(&o("h1"), 2).unwrap().attempt;
    // Uncertain: still committing, still private.
    h.cut_completed(&mut s, &h1, CutOutcome::Uncertain, 3)
        .unwrap();
    assert_eq!(
        h.phase(&o("k1")),
        Some(&ConsultPhase::Committing { handoff: o("h1") })
    );
    assert_eq!(violation(&s, &h), None);
    // Reconciled as not published: preparing again, then cancelled.
    h.cut_completed(&mut s, &h1, CutOutcome::Unpublished, 4)
        .unwrap();
    assert_eq!(
        h.phase(&o("k1")),
        Some(&ConsultPhase::Committing { handoff: o("h1") })
    );
    s.cancel(&o("h1")).unwrap();
    assert!(h.observe_move(&mut s, &o("h1")).is_empty());
    assert!(matches!(
        h.phase(&o("k1")),
        Some(ConsultPhase::Active { .. })
    ));
    assert_eq!(violation(&s, &h), None);
    // A later handoff can still commit it.
    accepted(h.handoff(&mut s, handoff_request("h2", Disposition::Leave)));
}

#[test]
fn an_end_waits_for_a_cut_in_flight_but_not_for_one_nobody_can_settle() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    accepted(h.handoff(&mut s, handoff_request("h1", Disposition::Observe)));
    let g = candidate_generation(&s);
    s.observe_ready(&o("h1"), &tx(), g);
    let h1 = s.begin_cut(&o("h1"), 2).unwrap().attempt;
    s.end();
    s.release_uncertain_handoffs();
    assert!(!s.can_release());
    h.cut_completed(&mut s, &h1, CutOutcome::Uncertain, 3)
        .unwrap();
    assert!(!s.can_release());
    s.release_uncertain_handoffs();
    assert!(s.can_release());
}

#[test]
fn linked_and_standalone_handoffs_require_current_engagement() {
    use crate::SessionEngagement;
    for linked in [false, true] {
        for durable in [false, true] {
            let mut s = fixture();
            let mut h = Handoffs::new(16);
            let mut request = handoff_request("h1", Disposition::Observe);
            if linked {
                applied(&mut s, &mut h);
            } else {
                request.consultation = None;
                request.to_connection = c("x");
                request.to = p("supervisor");
            }
            request.durable = durable;
            let before = s.route_generation();
            for &state in SessionEngagement::ALL {
                if state == SessionEngagement::Active {
                    continue;
                }
                request.engagement = state;
                assert_eq!(
                    h.handoff(&mut s, request.clone()),
                    Err(HandoffError::Move(MoveError::NotPermitted)),
                    "{state:?} linked={linked} durable={durable}"
                );
                assert_eq!(s.route_generation(), before);
                assert!(!s.in_move(&request.from_connection));
                assert!(!s.in_move(&request.to_connection));
                assert!(s.receipt(&request.original).is_none());
            }
            request.engagement = SessionEngagement::Active;
            accepted(h.handoff(&mut s, request));
        }
    }
}

#[test]
fn handoff_rules() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    // A plain transfer may not use connections a consultation holds.
    let mut plain = handoff_request("h0", Disposition::Leave);
    plain.consultation = None;
    assert_eq!(h.handoff(&mut s, plain), Err(HandoffError::Busy));
    let mut wrong = handoff_request("h1", Disposition::Leave);
    wrong.to_connection = c("x");
    assert_eq!(h.handoff(&mut s, wrong), Err(HandoffError::InvalidRequest));
    let mut wrong = handoff_request("h1", Disposition::Leave);
    wrong.to = p("supervisor");
    assert_eq!(
        h.handoff(&mut s, wrong),
        Err(HandoffError::WrongParticipant)
    );
    // The consultation's own original is not a handoff original.
    let mut clash = handoff_request("k1", Disposition::Leave);
    clash.digest = "d-k1".into();
    assert_eq!(h.handoff(&mut s, clash), Err(HandoffError::Conflict));
    accepted(h.handoff(&mut s, handoff_request("h1", Disposition::Leave)));
    assert!(matches!(
        h.handoff(&mut s, handoff_request("h1", Disposition::Leave)),
        Ok(Admitted::Replay(_))
    ));
    assert_eq!(
        h.handoff(&mut s, handoff_request("h2", Disposition::Leave)),
        Err(HandoffError::NotActive)
    );
    assert_eq!(
        h.return_to_retained(&mut s, return_request("ret1")),
        Err(HandoffError::NotActive)
    );
}

#[test]
fn plain_warm_handoff_goes_straight_to_the_executor() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let mut req = handoff_request("h1", Disposition::Observe);
    req.consultation = None;
    req.to_connection = c("x");
    req.to = p("supervisor");
    req.durable = true;
    let fx = accepted(h.handoff(&mut s, req));
    assert_eq!(s.move_transition(&o("h1")), Some("ORCH-HANDOFF/begin"));
    assert!(matches!(
        s.reserved(&o("h1")).as_slice(),
        [Effect::Prepare { .. }]
    ));
    assert!(matches!(
        fx[0],
        HandoffEffect::RecordIntent { linked: None, .. }
    ));
    assert_eq!(h.live_records(), 0);
}

/// Admit the linked handoff and start its cut; the cut is left in flight.
fn cut_in_flight(s: &mut Session, h: &mut Handoffs, disposition: Disposition) -> CutAttempt {
    applied(s, h);
    accepted(h.handoff(s, handoff_request("h1", disposition)));
    let g = candidate_generation(s);
    s.observe_ready(&o("h1"), &tx(), g);
    s.begin_cut(&o("h1"), 2).unwrap().attempt
}

fn withdraw(s: &mut Session, h: &mut Handoffs, who: &str, what: Withdrawal) {
    let epoch = s.epoch(&p(who)) + 1;
    s.withdraw(&p(who), what, epoch);
    h.withdrawn(s, &p(who), what);
    h.observe_move(s, &o("h1"));
}

#[test]
fn revocation_during_the_cut_is_not_undone_by_the_restoration() {
    // The validator's case: the supervisor loses receive permission while
    // the handoff cut is in flight.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    withdraw(&mut s, &mut h, "supervisor", Withdrawal::Receive);
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(
        !has(&s, "b", "x"),
        "revoked receiver got the successor back"
    );
    assert!(has(&s, "b", "r") && has(&s, "r", "b"));
    assert_eq!(h.live_records(), 0);

    // The customer revoked during the cut: nothing is mapped to or from it.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    withdraw(&mut s, &mut h, "customer", Withdrawal::All);
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(!s
        .edges()
        .any(|x| x.source == c("r") || x.receiver == c("r")));
    assert!(has(&s, "b", "x"));

    // The successor itself revoked during the cut: the executor fences it
    // when the cut publishes, and no held route is mapped onto it.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    withdraw(&mut s, &mut h, "consultant", Withdrawal::All);
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(!s
        .edges()
        .any(|x| x.source == c("b") || x.receiver == c("b")));
    assert_eq!(h.live_records(), 0);
}

#[test]
fn a_send_withdrawal_during_the_cut_keeps_the_receive_route() {
    // The validator's over-fencing case: the customer is muted (send
    // withdrawn) while the cut is in flight. It must still hear the
    // consultant it was handed to; only its own sending stops.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    withdraw(&mut s, &mut h, "customer", Withdrawal::Send);
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(has(&s, "b", "r"), "the muted customer lost the consultant");
    assert!(!has(&s, "r", "b") && !has(&s, "r", "a") && !has(&s, "r", "x"));
    assert!(has(&s, "b", "x"));

    // And a receive withdrawal keeps the customer's voice reaching the
    // consultant.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    withdraw(&mut s, &mut h, "customer", Withdrawal::Receive);
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(has(&s, "r", "b"));
    assert!(!has(&s, "b", "r"));
}

#[test]
fn an_unreported_epoch_change_fails_closed() {
    // A withdrawal the module was not told about cannot be classified by
    // direction, so every route touching that participant is dropped.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    let epoch = s.epoch(&p("customer")) + 1;
    s.withdraw(&p("customer"), Withdrawal::Send, epoch);
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(!s
        .edges()
        .any(|x| x.source == c("r") || x.receiver == c("r")));
}

#[test]
fn revocation_before_the_cut_drops_the_mapped_route() {
    // After the handoff is admitted and before its cut starts.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    accepted(h.handoff(&mut s, handoff_request("h1", Disposition::Observe)));
    withdraw(&mut s, &mut h, "supervisor", Withdrawal::Receive);
    let g = candidate_generation(&s);
    s.observe_ready(&o("h1"), &tx(), g);
    let h1 = s.begin_cut(&o("h1"), 2).unwrap().attempt;
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(!has(&s, "b", "x"));
    assert!(has(&s, "b", "r"));
    // The observing agent loses receive permission before the cut: it keeps
    // no restored receive route.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    accepted(h.handoff(&mut s, handoff_request("h1", Disposition::Observe)));
    let epoch = s.epoch(&p("agent")) + 1;
    s.withdraw(&p("agent"), Withdrawal::Receive, epoch);
    // The executor revokes a move whose party lost authority before the cut.
    h.observe_move(&mut s, &o("h1"));
    assert!(!has(&s, "r", "a"));
    assert!(violation(&s, &h).is_none());
}

#[test]
fn revocation_after_the_cut_is_the_executors_ordinary_withdrawal() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    commit(&mut s, &mut h, Disposition::Observe);
    assert!(has(&s, "b", "x"));
    let epoch = s.epoch(&p("supervisor")) + 1;
    s.withdraw(&p("supervisor"), Withdrawal::Receive, epoch);
    assert!(!s.edges().any(|x| x.receiver == c("x")));
    assert!(has(&s, "b", "r"));
}

#[test]
fn revocation_while_a_return_waits_drops_the_restored_route() {
    let mut s = fixture();
    s.admit_attachment(c("x2"), p("supervisor")).unwrap();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    s.admit(MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o("m1"),
        digest: "d-m1".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("supervisor"),
            old: c("x"),
            new: c("x2"),
        },
        required: vec![tx()],
        deadline: 100,
        drain: None,
        durable: false,
        successor_may_receive: set(&["r"]),
    })
    .unwrap();
    let g = s.attachment(&c("x2")).unwrap().generation;
    s.observe_ready(&o("m1"), &tx(), g);
    let m1 = s.begin_cut(&o("m1"), 2).unwrap().attempt;
    accepted(h.return_to_retained(&mut s, return_request("ret1")));
    assert_eq!(h.return_phase(&o("ret1")), Some(&ReturnPhase::Restoring));
    // The customer is revoked while the return waits for the blocking cut.
    let epoch = s.epoch(&p("customer")) + 1;
    s.withdraw(&p("customer"), Withdrawal::All, epoch);
    h.withdrawn(&s, &p("customer"), Withdrawal::All);
    h.cut_completed(&mut s, &m1, CutOutcome::Unpublished, 3)
        .unwrap();
    assert!(!has(&s, "a", "r") && !has(&s, "r", "a"));
    assert!(has(&s, "a", "x"));
}

#[test]
fn a_lost_binding_before_apply_revokes_the_consultation() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    let fx = h.binding_lost(&mut s, &o("k1"), &c("b"));
    assert!(fx.contains(&HandoffEffect::Settle {
        original: o("k1"),
        outcome: Outcome::Revoked
    }));
    assert_eq!(h.live_records(), 0);
    // A connection that is not a party changes nothing.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    assert!(h.binding_lost(&mut s, &o("k1"), &c("x")).is_empty());
}

fn ended(fx: &[HandoffEffect], revoked: &str) -> bool {
    fx.contains(&HandoffEffect::ContextEnded {
        consultation: o("k1"),
        revoked: c(revoked),
    })
}

#[test]
fn revoking_the_agent_during_an_applied_consultation_fences_and_ends_it() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    let fx = h.binding_lost(&mut s, &o("k1"), &c("a"));
    // The agent's routes and sending stop in this turn.
    assert!(!s
        .edges()
        .any(|x| x.source == c("a") || x.receiver == c("a")));
    assert_eq!(
        s.attachment(&c("a")).unwrap().state,
        AttachmentState::Retired
    );
    // The consultant, private for life, is closed with the context.
    assert_eq!(
        s.attachment(&c("b")).unwrap().state,
        AttachmentState::Retired
    );
    assert!(fx.contains(&HandoffEffect::CloseCandidate {
        original: o("k1"),
        candidate: c("b")
    }));
    assert!(fx.contains(&HandoffEffect::StopHold {
        original: o("k1"),
        remote: c("r")
    }));
    assert!(ended(&fx, "a"));
    // The customer is left with nobody: the application gets a notice.
    assert!(fx.contains(&HandoffEffect::RemoteAlone {
        original: o("k1"),
        remote: c("r")
    }));
    assert_eq!(h.phase(&o("k1")), None);
    assert_eq!(h.consultation_of(&c("r")), None);
    // The routes outside the private set are untouched; nothing from the
    // old grant comes back.
    assert_eq!(
        edges(&s),
        [("r".to_string(), "x".to_string())].into_iter().collect()
    );
    assert_eq!(
        h.return_to_retained(&mut s, return_request("ret1")),
        Err(HandoffError::UnknownOriginal)
    );
}

#[test]
fn revoking_the_consultant_during_an_applied_consultation_returns_the_agent() {
    // The validator's case: the agent is still fully authorized, so the end
    // works like an automatic return instead of leaving only r->x.
    let mut s = fixture();
    let before = edges(&s);
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    let fx = h.binding_lost(&mut s, &o("k1"), &c("b"));
    assert_eq!(
        s.attachment(&c("b")).unwrap().state,
        AttachmentState::Retired
    );
    assert!(ended(&fx, "b"));
    assert!(!fx
        .iter()
        .any(|x| matches!(x, HandoffEffect::RemoteAlone { .. })));
    assert_eq!(edges(&s), before, "agent and customer reconnected");
    assert_eq!(h.live_records(), 0);
}

#[test]
fn the_automatic_return_rechecks_each_route_by_direction() {
    // During the consultation the supervisor lost receive permission and the
    // customer was muted: a->x and r->a stay withdrawn, a->r comes back.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    for (who, what) in [
        ("supervisor", Withdrawal::Receive),
        ("customer", Withdrawal::Send),
    ] {
        let epoch = s.epoch(&p(who)) + 1;
        s.withdraw(&p(who), what, epoch);
        h.withdrawn(&s, &p(who), what);
    }
    h.binding_lost(&mut s, &o("k1"), &c("b"));
    assert!(
        has(&s, "a", "r"),
        "the muted customer still hears the agent"
    );
    assert!(!has(&s, "r", "a"));
    assert!(!has(&s, "a", "x"));
}

#[test]
fn an_automatic_return_blocked_by_a_cut_waits_for_that_cut() {
    let mut s = fixture();
    s.attach(c("x2"), p("supervisor")).unwrap();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    s.admit(MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o("m1"),
        digest: "d-m1".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("supervisor"),
            old: c("x"),
            new: c("x2"),
        },
        required: vec![tx()],
        deadline: 100,
        drain: None,
        durable: false,
        successor_may_receive: set(&["r"]),
    })
    .unwrap();
    let g = s.attachment(&c("x2")).unwrap().generation;
    s.observe_ready(&o("m1"), &tx(), g);
    let m1 = s.begin_cut(&o("m1"), 2).unwrap().attempt;
    let fx = h.binding_lost(&mut s, &o("k1"), &c("b"));
    assert!(!ended(&fx, "b"));
    assert_eq!(
        h.phase(&o("k1")),
        Some(&ConsultPhase::Ending { revoked: c("b") })
    );
    assert_eq!(violation(&s, &h), None);
    let fx = h
        .cut_completed(&mut s, &m1, CutOutcome::Unpublished, 3)
        .unwrap();
    assert!(ended(&fx, "b"));
    assert!(has(&s, "a", "r") && has(&s, "r", "a") && has(&s, "a", "x"));
}

#[test]
fn revoking_the_remote_fences_it_and_keeps_the_private_floor() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    let fx = h.binding_lost(&mut s, &o("k1"), &c("r"));
    assert!(!s
        .edges()
        .any(|x| x.source == c("r") || x.receiver == c("r")));
    assert!(!fx
        .iter()
        .any(|x| matches!(x, HandoffEffect::ContextEnded { .. })));
    assert!(matches!(
        h.phase(&o("k1")),
        Some(ConsultPhase::Active { .. })
    ));
    assert!(has(&s, "a", "b") && has(&s, "b", "a"));
    assert_eq!(violation(&s, &h), None);
}

#[test]
fn revoking_a_private_party_while_a_handoff_waits_ends_the_context() {
    // Before the cut: the handoff is revoked with the context.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    accepted(h.handoff(&mut s, handoff_request("h1", Disposition::Observe)));
    let fx = h.binding_lost(&mut s, &o("k1"), &c("b"));
    assert!(ended(&fx, "b"));
    assert!(s.phase(&o("h1")).unwrap().is_terminal());
    assert_eq!(h.live_records(), 0);

    // During the cut, and it does not publish: the context ends with the
    // outcome instead of going back to Active.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    let fx = h.binding_lost(&mut s, &o("k1"), &c("a"));
    assert!(!ended(&fx, "a"));
    assert!(!s.attachment(&c("a")).unwrap().sends);
    let fx = h
        .cut_completed(&mut s, &h1, CutOutcome::Unpublished, 3)
        .unwrap();
    assert!(ended(&fx, "a"), "{fx:?}");
    assert!(!s
        .edges()
        .any(|x| x.source == c("a") || x.receiver == c("a")));
    assert_eq!(h.live_records(), 0);

    // During the cut, and it publishes with the consultant revoked: the
    // consultation is handed off but nothing is mapped onto the fenced
    // successor.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    h.binding_lost(&mut s, &o("k1"), &c("b"));
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(!s
        .edges()
        .any(|x| x.source == c("b") || x.receiver == c("b")));
    assert_eq!(h.live_records(), 0);
}

#[test]
fn a_successor_revoked_during_a_leave_cut_settles_revoked_not_success() {
    // The validator's case: the consultant is revoked while a Leave handoff
    // cut is in flight, and the cut publishes.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Leave);
    h.binding_lost(&mut s, &o("k1"), &c("b"));
    let fx = h
        .cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    let rg = match s.phase(&o("h1")) {
        Some(MovePhase::Alone {
            route_generation, ..
        }) => *route_generation,
        other => panic!("{other:?}"),
    };
    assert!(fx.contains(&HandoffEffect::Settle {
        original: o("h1"),
        outcome: Outcome::RevokedAtCut {
            route_generation: rg
        }
    }));
    // One finish record for the admission: the executor's success is gone.
    assert!(!fx.iter().any(|x| matches!(
        x,
        HandoffEffect::Session(Effect::Settle { original, .. }) if original == &o("h1")
    )));
    assert_eq!(h.receipt(&o("h1")).unwrap().state, ReceiptState::Revoked);
    assert!(fx.contains(&HandoffEffect::RemoteAlone {
        original: o("h1"),
        remote: c("r")
    }));
    // The cut stands; no route was installed for the revoked party.
    assert!(!s
        .edges()
        .any(|x| x.source == c("b") || x.receiver == c("b")));
    assert!(!s
        .edges()
        .any(|x| x.source == c("a") || x.receiver == c("a")));
    assert_eq!(h.live_records(), 0);
}

#[test]
fn revoking_the_submitter_does_not_stop_the_operation() {
    // The submitting credential is not a media party. Its revocation after
    // acceptance (fenced by the binding module or refused at ingress for a
    // replay) leaves the admitted operation to finish: here the consultation
    // applies and a return settles, so nothing stays Accepted.
    let mut s = fixture();
    s.admit_attachment(c("ctl"), p("controller")).unwrap();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    assert!(h.binding_lost(&mut s, &o("k1"), &c("ctl")).is_empty());
    s.detach(&c("ctl"));
    assert!(h.connection_ended(&c("ctl")).is_empty());
    h.observe_ready(&o("k1"), &tx(), candidate_generation(&s));
    h.apply(&mut s, &o("k1"), 1).expect("applies");
    accepted(h.return_to_retained(&mut s, return_request("ret1")));
    assert!(matches!(
        h.candidate_retired(&o("ret1"))[..],
        [HandoffEffect::Settle {
            outcome: Outcome::Returned { .. },
            ..
        }]
    ));
    assert!(h.receipt(&o("ret1")).unwrap().state.is_terminal());
}

#[test]
fn every_consult_input_check_refuses() {
    let s = fixture();
    let mut h = Handoffs::new(16);
    type Change = Box<dyn Fn(&mut ConsultRequest)>;
    let cases: Vec<(&str, Change, HandoffError)> = vec![
        (
            "empty digest",
            Box::new(|r| r.digest.clear()),
            HandoffError::InvalidRequest,
        ),
        (
            "no required track",
            Box::new(|r| r.required.clear()),
            HandoffError::InvalidRequest,
        ),
        (
            "no primary track",
            Box::new(|r| r.primary_tracks.clear()),
            HandoffError::InvalidRequest,
        ),
        (
            "no candidate track",
            Box::new(|r| r.candidate_tracks.clear()),
            HandoffError::InvalidRequest,
        ),
        (
            "remote named as primary",
            Box::new(|r| r.primary = c("r")),
            HandoffError::InvalidRequest,
        ),
        (
            "primary named as candidate",
            Box::new(|r| r.candidate = c("a")),
            HandoffError::InvalidRequest,
        ),
        (
            "remote named as candidate",
            Box::new(|r| r.candidate = c("r")),
            HandoffError::InvalidRequest,
        ),
    ];
    for (label, change, want) in cases {
        let mut req = consult_request("k1", false);
        change(&mut req);
        assert_eq!(h.consult(&s, req), Err(want), "{label}");
    }
    // Nothing was admitted by any refused request.
    assert_eq!(h.live_records(), 0);
    assert!(h.receipt(&o("k1")).is_none());
}

#[test]
fn the_same_participant_cannot_fill_two_roles() {
    let mut s = fixture();
    // A second device of the agent as candidate: same participant twice in
    // the private set.
    s.attach(c("a2"), p("agent")).unwrap();
    let mut h = Handoffs::new(16);
    let mut req = consult_request("k1", false);
    req.candidate = c("a2");
    assert_eq!(h.consult(&s, req), Err(HandoffError::WrongParticipant));
    // The customer's second device as primary: the remote's participant
    // inside the private set.
    s.attach(c("r2"), p("customer")).unwrap();
    let mut req = consult_request("k1", false);
    req.primary = c("r2");
    assert_eq!(h.consult(&s, req), Err(HandoffError::WrongParticipant));
    assert_eq!(h.live_records(), 0);
}

#[test]
fn a_party_that_is_not_active_is_refused() {
    // A retired candidate.
    let mut s = fixture();
    s.detach(&c("b"));
    let mut h = Handoffs::new(16);
    assert_eq!(
        h.consult(&s, consult_request("k1", false)),
        Err(HandoffError::Busy)
    );
    // A primary that is the candidate of another move.
    let mut s = fixture();
    s.attach(c("a2"), p("agent")).unwrap();
    s.admit(MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o("m1"),
        digest: "d-m1".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("agent"),
            old: c("a2"),
            new: c("a"),
        },
        required: vec![tx()],
        deadline: 100,
        drain: None,
        durable: false,
        successor_may_receive: set(&["r"]),
    })
    .unwrap();
    assert!(matches!(
        s.attachment(&c("a")).unwrap().state,
        AttachmentState::Candidate(_)
    ));
    let mut h = Handoffs::new(16);
    assert_eq!(
        h.consult(&s, consult_request("k1", false)),
        Err(HandoffError::Busy)
    );
    assert_eq!(h.live_records(), 0);
}

#[test]
fn an_unreported_change_after_a_reported_withdrawal_still_fails_closed() {
    // The customer's receive withdrawal is reported; a later send withdrawal
    // is not. The reported one must not explain the newer epoch: every route
    // touching the customer is dropped.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    withdraw(&mut s, &mut h, "customer", Withdrawal::Receive);
    let epoch = s.epoch(&p("customer")) + 1;
    s.withdraw(&p("customer"), Withdrawal::Send, epoch);
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert!(
        !has(&s, "r", "b"),
        "a stale withdrawal explained a newer change"
    );
    assert!(!s
        .edges()
        .any(|x| x.source == c("r") || x.receiver == c("r")));
}

#[test]
fn a_remote_already_held_by_another_consultation_is_refused() {
    // The customer is the remote of one consultation; a second agent tries
    // to consult with its own consultant while holding the same customer.
    let mut s = fixture();
    s.admit_attachment(c("a2"), p("agent2")).unwrap();
    s.admit_attachment(c("b2"), p("consultant2")).unwrap();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    let mut second = consult_request("k2", false);
    second.primary = c("a2");
    second.candidate = c("b2");
    assert_eq!(h.consult(&s, second), Err(HandoffError::Busy));
    assert_eq!(h.consultation_of(&c("a2")), None);
    assert_eq!(h.consultation_of(&c("b2")), None);
    assert!(h.receipt(&o("k2")).is_none());
}

// ---- mutation sweep: surviving handoff mutants ----------------------------

/// A replace of the supervisor's device with its cut left in flight, which
/// blocks any programme change for `x`.
fn supervisor_cut_in_flight(s: &mut Session, original: &str, deadline: u64) -> CutAttempt {
    if s.attachment(&c("x2")).is_none() {
        s.attach(c("x2"), p("supervisor")).unwrap();
    }
    s.admit(MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o(original),
        digest: format!("d-{original}"),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("supervisor"),
            old: c("x"),
            new: c("x2"),
        },
        required: vec![tx()],
        deadline,
        drain: None,
        durable: false,
        successor_may_receive: set(&["r"]),
    })
    .unwrap();
    let g = s.attachment(&c("x2")).unwrap().generation;
    s.observe_ready(&o(original), &tx(), g);
    s.begin_cut(&o(original), 2).unwrap().attempt
}

#[test]
fn apply_refuses_a_party_whose_epoch_or_attachment_changed() {
    // Epoch only: the customer's receive permission was withdrawn after
    // admission (no generation change).
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    h.observe_ready(&o("k1"), &tx(), candidate_generation(&s));
    let g = s.attachment(&c("r")).unwrap().generation;
    let epoch = s.epoch(&p("customer")) + 1;
    s.withdraw(&p("customer"), Withdrawal::Receive, epoch);
    assert_eq!(s.attachment(&c("r")).unwrap().generation, g);
    assert_eq!(h.apply(&mut s, &o("k1"), 1), Err(ApplyRefusal::Changed));
    assert_eq!(h.phase(&o("k1")), Some(&ConsultPhase::Preparing));
    // Attachment only: the remote reattached (its old attachment ended)
    // with no epoch change.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    h.observe_ready(&o("k1"), &tx(), candidate_generation(&s));
    let epoch = s.epoch(&p("customer"));
    s.detach(&c("r"));
    assert_eq!(s.epoch(&p("customer")), epoch);
    assert_eq!(h.apply(&mut s, &o("k1"), 1), Err(ApplyRefusal::Changed));
}

#[test]
fn an_original_the_executor_already_holds_cannot_be_reused() {
    let mut s = fixture();
    supervisor_cut_in_flight(&mut s, "m1", 100);
    let mut h = Handoffs::new(16);
    // As a consultation.
    assert_eq!(
        h.consult(&s, consult_request("m1", false)),
        Err(HandoffError::Conflict)
    );
    // As a return.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    // A Session move under original "p1" must not be reusable as a return.
    s.admit_attachment(c("y"), p("other")).unwrap();
    s.admit_attachment(c("y2"), p("other")).unwrap();
    s.admit(MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o("p1"),
        digest: "d-p1".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("other"),
            old: c("y"),
            new: c("y2"),
        },
        required: vec![tx()],
        deadline: 100,
        drain: None,
        durable: false,
        successor_may_receive: BTreeSet::new(),
    })
    .unwrap();
    let mut ret = return_request("p1");
    ret.digest = "d-p1".into();
    assert_eq!(
        h.return_to_retained(&mut s, ret),
        Err(HandoffError::Conflict)
    );
    assert!(matches!(
        h.phase(&o("k1")),
        Some(ConsultPhase::Active { .. })
    ));
}

#[test]
fn the_receipt_reports_preparing_or_accepted_by_profile() {
    let s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    assert_eq!(h.receipt(&o("k1")).unwrap().state, ReceiptState::Preparing);
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", true)));
    assert_eq!(h.receipt(&o("k1")).unwrap().state, ReceiptState::Accepted);
}

#[test]
fn a_definite_preparation_refusal_ends_the_consultation() {
    let mut s = fixture();
    let before = edges(&s);
    let mut h = Handoffs::new(16);
    // While reserving there is nothing to refuse.
    accepted(h.consult(&s, consult_request("k1", true)));
    assert_eq!(h.prepare_refused(&o("k1")), vec![]);
    h.reserved(&o("k1"));
    let fx = h.prepare_refused(&o("k1"));
    assert_eq!(
        fx,
        vec![
            HandoffEffect::Discard {
                original: o("k1"),
                candidate: c("b")
            },
            HandoffEffect::ReleaseReservation { original: o("k1") },
            HandoffEffect::Settle {
                original: o("k1"),
                outcome: Outcome::Refused("preparation")
            },
        ]
    );
    assert_eq!(
        h.receipt(&o("k1")).unwrap().state,
        ReceiptState::Refused("preparation")
    );
    assert_eq!(h.live_records(), 0);
    assert_eq!(h.prepare_refused(&o("k1")), vec![]);
    assert_eq!(
        h.apply(&mut s, &o("k1"), 1),
        Err(ApplyRefusal::NotPreparing)
    );
    assert_eq!(edges(&s), before);
}

#[test]
fn a_plain_handoff_naming_one_consulting_connection_is_busy() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    // From the consulting agent to the supervisor.
    let mut req = handoff_request("h0", Disposition::Leave);
    req.consultation = None;
    req.to_connection = c("x");
    req.to = p("supervisor");
    assert_eq!(h.handoff(&mut s, req), Err(HandoffError::Busy));
    // From the supervisor to the consultant.
    let mut req = handoff_request("h0", Disposition::Leave);
    req.consultation = None;
    req.from_connection = c("x");
    req.from = p("supervisor");
    assert_eq!(h.handoff(&mut s, req), Err(HandoffError::Busy));
    assert!(s.receipt(&o("h0")).is_none());
}

#[test]
fn a_blocked_apply_runs_when_the_blocking_cut_ends() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    h.observe_ready(&o("k1"), &tx(), candidate_generation(&s));
    let m1 = supervisor_cut_in_flight(&mut s, "m1", 100);
    let before = edges(&s);
    assert_eq!(h.apply(&mut s, &o("k1"), 3), Err(ApplyRefusal::Busy));
    assert_eq!(edges(&s), before, "nothing changed part-way");
    assert!(h.has_pending());
    let fx = h
        .cut_completed(&mut s, &m1, CutOutcome::Unpublished, 4)
        .unwrap();
    assert!(fx.iter().any(|x| matches!(
        x,
        HandoffEffect::Settle {
            outcome: Outcome::Applied { .. },
            ..
        }
    )));
    assert!(matches!(
        h.phase(&o("k1")),
        Some(ConsultPhase::Active { .. })
    ));
    assert!(has(&s, "a", "b") && !has(&s, "a", "x"));
    assert!(!h.has_pending());
}

#[test]
fn a_blocked_handoff_restoration_runs_when_the_blocking_cut_ends() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let h1 = cut_in_flight(&mut s, &mut h, Disposition::Observe);
    let m1 = supervisor_cut_in_flight(&mut s, "m1", 100);
    h.cut_completed(&mut s, &h1, CutOutcome::Published, 3)
        .unwrap();
    assert_eq!(
        h.phase(&o("k1")),
        Some(&ConsultPhase::Restoring { handoff: o("h1") })
    );
    assert!(!has(&s, "b", "r"), "nothing installed part-way");
    assert!(h.has_pending());
    assert_eq!(h.live_records(), 2, "the consultation and its link");
    let fx = h
        .cut_completed(&mut s, &m1, CutOutcome::Unpublished, 4)
        .unwrap();
    assert!(fx.contains(&HandoffEffect::StopHold {
        original: o("h1"),
        remote: c("r")
    }));
    assert!(has(&s, "b", "r") && has(&s, "r", "b") && has(&s, "b", "x"));
    assert_eq!(h.live_records(), 0);
}

#[test]
fn the_consultant_revoked_after_the_agent_departed_leaves_the_remote_alone() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    s.detach(&c("a"));
    assert!(h.connection_ended(&c("a")).is_empty());
    let fx = h.binding_lost(&mut s, &o("k1"), &c("b"));
    assert!(ended(&fx, "b"));
    assert!(fx.contains(&HandoffEffect::RemoteAlone {
        original: o("k1"),
        remote: c("r")
    }));
    assert_eq!(h.live_records(), 0);
}

#[test]
fn a_repeated_withdrawal_report_does_not_revoke() {
    // The consultation's parties' epochs did not move (a stale or repeated
    // report): nothing is revoked.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    let current = s.epoch(&p("customer"));
    s.withdraw(&p("customer"), Withdrawal::All, current);
    assert!(h.withdrawn(&s, &p("customer"), Withdrawal::All).is_empty());
    assert_eq!(h.phase(&o("k1")), Some(&ConsultPhase::Preparing));
    // A participant outside the consultation whose epoch moved: nothing.
    let epoch = s.epoch(&p("supervisor")) + 1;
    s.withdraw(&p("supervisor"), Withdrawal::All, epoch);
    assert!(h
        .withdrawn(&s, &p("supervisor"), Withdrawal::All)
        .is_empty());
    assert_eq!(h.phase(&o("k1")), Some(&ConsultPhase::Preparing));
}

#[test]
fn consultation_of_and_live_records_count_what_is_held() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    accepted(h.consult(&s, consult_request("k1", false)));
    for conn in ["r", "a", "b"] {
        assert_eq!(h.consultation_of(&c(conn)), Some(&o("k1")));
    }
    assert_eq!(h.consultation_of(&c("x")), None);
    assert_eq!(h.live_records(), 1);
    h.observe_ready(&o("k1"), &tx(), candidate_generation(&s));
    h.apply(&mut s, &o("k1"), 1).unwrap();
    accepted(h.handoff(&mut s, handoff_request("h1", Disposition::Observe)));
    assert_eq!(h.live_records(), 2, "consultation + link");
    // A consultation and a waiting return, no link.
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    supervisor_cut_in_flight(&mut s, "m1", 100);
    accepted(h.return_to_retained(&mut s, return_request("ret1")));
    assert_eq!(h.return_phase(&o("ret1")), Some(&ReturnPhase::Restoring));
    assert_eq!(h.live_records(), 2, "consultation + return");
}

// ---- return -------------------------------------------------------------

#[test]
fn return_restores_exactly_the_authorized_held_routes_and_retires_the_candidate() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    let before = edges(&s);
    applied(&mut s, &mut h);
    let fx = accepted(h.return_to_retained(&mut s, return_request("ret1")));
    assert_eq!(
        fx[0],
        HandoffEffect::RecordIntent {
            original: o("ret1"),
            digest: "d-ret1".into(),
            verb: Verb::Return,
            linked: Some(o("k1"))
        }
    );
    assert_eq!(edges(&s), before);
    assert_eq!(
        s.attachment(&c("b")).unwrap().state,
        AttachmentState::Retired
    );
    assert!(fx.contains(&HandoffEffect::StopHold {
        original: o("ret1"),
        remote: c("r")
    }));
    assert!(fx.contains(&HandoffEffect::CloseCandidate {
        original: o("ret1"),
        candidate: c("b")
    }));
    assert_eq!(
        h.receipt(&o("ret1")).unwrap().state,
        ReceiptState::Publishing
    );
    let rg = s.route_generation();
    assert_eq!(
        h.candidate_retired(&o("ret1")),
        vec![HandoffEffect::Settle {
            original: o("ret1"),
            outcome: Outcome::Returned {
                route_generation: rg,
                remote_continuing: true
            }
        }]
    );
    assert_eq!(h.candidate_retired(&o("ret1")), vec![]);
    assert_eq!(h.live_records(), 0);
    assert!(matches!(
        h.return_to_retained(&mut s, return_request("ret1")),
        Ok(Admitted::Replay(_))
    ));
}

#[test]
fn return_leaves_unauthorized_routes_withdrawn() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    let mut req = return_request("ret1");
    req.authorized.remove(&(c("a"), c("x")));
    accepted(h.return_to_retained(&mut s, req));
    assert!(has(&s, "a", "r") && has(&s, "r", "a"));
    assert!(!has(&s, "a", "x"));
}

#[test]
fn return_after_the_remote_departed_reports_no_continuing_call() {
    let mut s = fixture();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    s.detach(&c("r"));
    assert!(h.connection_ended(&c("r")).is_empty());
    assert!(matches!(
        h.phase(&o("k1")),
        Some(ConsultPhase::Active { .. })
    ));
    let fx = accepted(h.return_to_retained(&mut s, return_request("ret1")));
    assert!(!fx
        .iter()
        .any(|x| matches!(x, HandoffEffect::StopHold { .. })));
    assert!(has(&s, "a", "x"));
    let out = h.candidate_retired(&o("ret1"));
    assert!(matches!(
        out[..],
        [HandoffEffect::Settle {
            outcome: Outcome::Returned {
                remote_continuing: false,
                ..
            },
            ..
        }]
    ));
}

#[test]
fn return_blocked_by_a_cut_in_flight_waits_for_that_cut_not_a_poll() {
    let mut s = fixture();
    s.admit_attachment(c("x2"), p("supervisor")).unwrap();
    let mut h = Handoffs::new(16);
    applied(&mut s, &mut h);
    // The supervisor is moving to another device; its cut is in flight.
    let replace = MoveRequest {
        engagement: crate::SessionEngagement::Active,
        expected_revision: 1,
        original: o("m1"),
        digest: "d-m1".into(),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("supervisor"),
            old: c("x"),
            new: c("x2"),
        },
        required: vec![tx()],
        deadline: 100,
        drain: None,
        durable: false,
        successor_may_receive: set(&["r"]),
    };
    s.admit(replace).unwrap();
    let g = s.attachment(&c("x2")).unwrap().generation;
    s.observe_ready(&o("m1"), &tx(), g);
    let m1 = s.begin_cut(&o("m1"), 2).unwrap().attempt;
    let before = edges(&s);
    let fx = accepted(h.return_to_retained(&mut s, return_request("ret1")));
    assert_eq!(fx.len(), 1, "only the intent: {fx:?}");
    assert_eq!(edges(&s), before, "nothing changed part-way");
    assert_eq!(h.return_phase(&o("ret1")), Some(&ReturnPhase::Restoring));
    assert_eq!(violation(&s, &h), None);
    assert!(h.has_pending());
    // The cut does not publish: the restoration runs in that same turn.
    let fx = h
        .cut_completed(&mut s, &m1, CutOutcome::Unpublished, 3)
        .unwrap();
    assert!(fx.contains(&HandoffEffect::CloseCandidate {
        original: o("ret1"),
        candidate: c("b")
    }));
    assert!(has(&s, "a", "x") && has(&s, "a", "r"));
    assert!(!h.has_pending());
}

#[test]
fn work_does_not_depend_on_other_sessions() {
    // One Handoffs per Session: a move's work counts the same whether one or
    // a thousand other Sessions hold consultations.
    let run = |others: usize| {
        let mut world: Vec<(Session, Handoffs)> = (0..others)
            .map(|_| {
                let mut s = fixture();
                let mut h = Handoffs::new(16);
                applied(&mut s, &mut h);
                (s, h)
            })
            .collect();
        let mut s = fixture();
        let mut h = Handoffs::new(16);
        let before = s.work();
        applied(&mut s, &mut h);
        accepted(h.return_to_retained(&mut s, return_request("ret1")));
        world.clear();
        let after = s.work();
        after.edges_changed - before.edges_changed
    };
    assert_eq!(run(0), run(1000));
}

// ---- property test ------------------------------------------------------

/// Small deterministic generator: no extra crate, reproducible by seed.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len() as u64) as usize]
    }
}

#[test]
fn random_histories_keep_the_private_floor_and_the_indexes() {
    let names = ["r", "a", "x", "b", "x2"];
    // Coverage: the histories must actually reach every interesting state,
    // or the invariants below would hold vacuously.
    let (mut active, mut handed_off, mut returned, mut blocked) = (0u32, 0u32, 0u32, 0u32);
    for seed in 1..=4000u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut s = fixture();
        s.admit_attachment(c("x2"), p("supervisor")).unwrap();
        let mut h = Handoffs::new(8);
        let mut terminal: HashMap<OriginalId, ReceiptState> = HashMap::new();
        let mut now = 0u64;
        let mut n = 0u32;
        let mut log: Vec<String> = Vec::new();
        for _ in 0..80 {
            now += rng.below(4);
            // Weighted so that histories get far enough to commit and
            // return, while still ending connections and authority at random.
            let op = match rng.below(100) {
                0..=7 => 0,
                8..=12 => 1,
                13..=22 => 2,
                23..=32 => 3,
                33..=35 => 4,
                36..=38 => 5,
                39..=48 => 6,
                49..=58 => 7,
                59..=68 => 8,
                69..=76 => 9,
                77..=84 => 10,
                85..=86 => 11,
                87..=88 => 12,
                89..=90 => 14,
                _ => 13,
            };
            log.push(format!("t={now} op={op}"));
            match op {
                0 => {
                    n += 1;
                    let mut req = consult_request(&format!("k{n}"), rng.below(2) == 0);
                    req.original = o("k1"); // one context name keeps handoff/return requests aimed
                    req.digest = format!("d{}", rng.below(2));
                    req.deadline = now + 60;
                    let _ = h.consult(&s, req);
                }
                1 => {
                    h.reserved(&o("k1"));
                }
                2 => {
                    let g = candidate_generation(&s) + rng.below(2);
                    h.observe_ready(&o("k1"), &tx(), g);
                }
                3 => {
                    let _ = h.apply(&mut s, &o("k1"), now);
                }
                4 => {
                    h.expire(&o("k1"), TimerKind::Preparation, now);
                    for m in ["h1", "m1"] {
                        s.expire(&o(m), TimerKind::Preparation, now);
                        h.observe_move(&mut s, &o(m));
                    }
                }
                5 => {
                    let _ = h.cancel(&o("k1"));
                    if rng.below(2) == 0 {
                        let _ = s.cancel(&o("h1"));
                        h.observe_move(&mut s, &o("h1"));
                    }
                }
                6 => {
                    let d = if rng.below(2) == 0 {
                        Disposition::Observe
                    } else {
                        Disposition::Leave
                    };
                    let mut req = handoff_request("h1", d);
                    req.deadline = now + 50;
                    let _ = h.handoff(&mut s, req);
                }
                7 => {
                    let m = *rng.pick(&["h1", "h1", "h1", "m1"]);
                    let g = s
                        .attachment(&c(if m == "h1" { "b" } else { "x2" }))
                        .map(|a| a.generation)
                        .unwrap_or(0);
                    s.observe_ready(&o(m), &tx(), g);
                    let _ = s.begin_cut(&o(m), now);
                }
                8 => {
                    let m = *rng.pick(&["h1", "h1", "h1", "m1"]);
                    let outcome = *rng.pick(&[
                        CutOutcome::Published,
                        CutOutcome::Unpublished,
                        CutOutcome::Uncertain,
                    ]);
                    let committing = h.links.contains_key(&o("h1"));
                    if let Some(attempt) = s.issued_cut(&o(m)).cloned() {
                        let _ = h.cut_completed(&mut s, &attempt, outcome, now);
                    }
                    if committing && !h.consultations.contains_key(&o("k1")) {
                        handed_off += 1;
                    }
                }
                9 => {
                    let mut req = return_request("ret1");
                    if rng.below(3) == 0 {
                        req.authorized.clear();
                    }
                    let _ = h.return_to_retained(&mut s, req);
                }
                10 => {
                    if !h.candidate_retired(&o("ret1")).is_empty() {
                        returned += 1;
                    }
                }
                11 => {
                    let victim = c(rng.pick(&names));
                    s.detach(&victim);
                    h.connection_ended(&victim);
                    h.observe_move(&mut s, &o("h1"));
                }
                12 => {
                    let who = p(rng.pick(&["customer", "agent", "consultant", "supervisor"]));
                    let epoch = s.epoch(&who) + 1;
                    let what = *rng.pick(&[Withdrawal::Send, Withdrawal::Receive, Withdrawal::All]);
                    s.withdraw(&who, what, epoch);
                    h.withdrawn(&s, &who, what);
                    h.observe_move(&mut s, &o("h1"));
                }
                14 => {
                    let victim = c(rng.pick(&["r", "a", "b"]));
                    h.binding_lost(&mut s, &o("k1"), &victim);
                }
                _ => {
                    // Another path subscribes, asking the guard first; or
                    // the supervisor starts a device move.
                    if rng.below(3) == 0 {
                        let _ = s.admit(MoveRequest {
                            engagement: crate::SessionEngagement::Active,
                            expected_revision: 1,
                            original: o("m1"),
                            digest: "d-m1".into(),
                            variant: MoveVariant::ReplaceAttachment {
                                participant: p("supervisor"),
                                old: c("x"),
                                new: c("x2"),
                            },
                            required: vec![tx()],
                            deadline: now + 30,
                            drain: None,
                            durable: false,
                            successor_may_receive: set(&["r"]),
                        });
                    } else {
                        let src = rng.pick(&names);
                        let rcv = rng.pick(&names);
                        let edge = e(src, rcv);
                        if h.admits(&edge) {
                            let _ = s.subscribe(edge);
                        }
                    }
                }
            }
            if h.consultations.values().any(|k| k.phase.private_floor()) {
                active += 1;
            }
            if h.has_pending() {
                blocked += 1;
            }
            if let Some(v) = violation(&s, &h) {
                panic!("seed {seed}: {v}\n{}", log.join("\n"));
            }
            // Index consistency: every indexed connection names a live
            // consultation that names it back, and the reverse.
            for (conn, cid) in &h.by_connection {
                let k = h
                    .consultations
                    .get(cid)
                    .unwrap_or_else(|| panic!("seed {seed}: dangling index {conn}"));
                assert!(
                    [&k.request.remote, &k.request.primary, &k.request.candidate].contains(&conn),
                    "seed {seed}"
                );
            }
            for (cid, k) in &h.consultations {
                for conn in [&k.request.remote, &k.request.primary, &k.request.candidate] {
                    assert_eq!(h.by_connection.get(conn), Some(cid), "seed {seed}");
                }
            }
            for original in &h.pending {
                assert!(
                    h.consultations.contains_key(original) || h.returns.contains_key(original),
                    "seed {seed}: pending names nothing"
                );
            }
            for (l, link) in &h.links {
                assert!(
                    h.consultations.contains_key(&link.consultation),
                    "seed {seed}: link {l} outlived its consultation"
                );
            }
            // A terminal receipt never changes.
            for original in [o("k1"), o("ret1")] {
                if let Some(r) = h.receipt(&original) {
                    if let Some(old) = terminal.get(&original) {
                        assert_eq!(
                            &r.state,
                            old,
                            "seed {seed}: terminal receipt moved\n{}",
                            log.join("\n")
                        );
                    } else if r.state.is_terminal() {
                        terminal.insert(original.clone(), r.state.clone());
                    }
                }
            }
            // The published view is exactly the owner's graph.
            s.publish_routes();
            let published: BTreeSet<Edge> = s.route_view().current().edges().cloned().collect();
            let owned: BTreeSet<Edge> = s.edges().cloned().collect();
            assert_eq!(published, owned, "seed {seed}");
        }
    }
    eprintln!("coverage: active steps {active}, handed off {handed_off}, returned {returned}, blocked steps {blocked}");
    assert!(active > 1000 && handed_off > 40 && returned > 100 && blocked > 0);
}
