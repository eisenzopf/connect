#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! Finite control-plane schedules for two already resolved Session footprints
//! in one Conversation. The fixture supplies trusted facts, exact completions
//! and local timer firings. The executor's scheduling and native observations
//! are outside these reducer tests.
use std::sync::OnceLock;

use connect_orchestration::{production_model, Decision, Outcome, State, Value, Values};
use serde::Deserialize;

#[derive(Deserialize)]
struct Defaults {
    facts: Values,
    event_defaults: Values,
}

fn defaults() -> &'static Defaults {
    static DEFAULTS: OnceLock<Defaults> = OnceLock::new();
    DEFAULTS.get_or_init(|| {
        serde_json::from_str(include_str!(
            "../../../docs/developer/orchestration-readiness/model-traces.json"
        ))
        .unwrap()
    })
}

fn token(value: &str) -> Value {
    Value::Token(value.to_owned())
}

struct Session {
    state: State,
    facts: Values,
    inputs: Values,
}

const PREPARE: [&str; 4] = [
    "connection.replace",
    "move.reserved",
    "target-owned-preparation",
    "prepared-resources",
];
const HANDOFF: [&str; 5] = [
    "decoder-ready",
    "move.publish-request",
    "physical-publication",
    "publication-receipt",
    "move.presented",
];

impl Session {
    fn new(id: &str) -> Self {
        let state = production_model()
            .state_with(
                [
                    ("Conversation.lifecycle".to_owned(), "open".to_owned()),
                    ("Participant.membership".to_owned(), "active".to_owned()),
                    ("Session.engagement".to_owned(), "active".to_owned()),
                ]
                .into(),
            )
            .unwrap();
        let mut facts = defaults().facts.clone();
        let mut inputs = defaults().event_defaults.clone();
        for (key, value) in [
            (
                "custody",
                format!("conversation/{id}/original-move/effect/attempt-1"),
            ),
            ("binding", format!("{id}/physical-generation-2")),
            ("publication", format!("{id}/publication-2")),
        ] {
            facts.insert(key.to_owned(), token(&value));
            inputs.insert(key.to_owned(), token(&value));
        }
        for name in ["prepareTimer", "drainTimer", "noticeTimer"] {
            facts.insert(name.into(), token(&format!("{id}/{name}/epoch-2")));
        }
        Self {
            state,
            facts,
            inputs,
        }
    }

    fn apply(&mut self, event: &str, changes: &[(&str, Value)]) -> Decision {
        let model = production_model();
        let mut args: Values = model
            .event_fields(event)
            .unwrap()
            .map(|field| (field.to_owned(), self.inputs[field].clone()))
            .collect();
        for (key, value) in changes {
            assert!(
                args.insert((*key).into(), value.clone()).is_some(),
                "unknown input for {event}: {key}"
            );
        }
        let decision = model
            .decide(&self.state, event, &args, &self.facts)
            .unwrap();
        if !matches!(decision.outcome, Outcome::Transition(_)) {
            assert_eq!(
                decision.state, self.state,
                "{event}: refused transition changed state"
            );
            assert!(
                decision.effects.is_empty(),
                "{event}: refused transition emitted effects"
            );
        }
        self.state = decision.state.clone();
        decision
    }

    fn advance(&mut self, event: &str) -> Decision {
        let d = self.apply(event, &[]);
        assert!(
            matches!(d.outcome, Outcome::Transition(_)),
            "{event}: {:?}",
            d.outcome
        );
        d
    }

    fn timer(&mut self, event: &str, key: &str, now: u64) -> Decision {
        let timer = self.facts[key].clone();
        self.apply(event, &[("timer", timer), ("now", Value::U64(now))])
    }

    fn selection(&self) -> &str {
        self.state.get("Connection.selection").unwrap()
    }
}

fn effects(decision: &Decision, expected: &[&str]) {
    let actual: Vec<_> = decision.effects.iter().map(|e| e.id()).collect();
    assert_eq!(actual, expected, "{:?}", decision.outcome);
}

fn prepare(count: usize) -> Session {
    let mut session = Session::new("a");
    for event in PREPARE.into_iter().chain(HANDOFF).take(count) {
        session.advance(event);
    }
    session
}

#[test]
fn all_252_interleavings_preserve_independent_handoff_and_finite_progress() {
    let mut schedules = 0;
    let mut observed_full_disjoint_progress = false;
    for positions in 0u16..(1 << 10) {
        if positions.count_ones() != 5 {
            continue;
        }
        schedules += 1;
        let mut sessions = [Session::new("a"), Session::new("b")];
        for s in &mut sessions {
            for event in PREPARE {
                s.advance(event);
            }
        }
        let mut next = [0, 0];
        let mut b_steps_while_a_awaits_cut = 0;
        for i in 0..10 {
            let owner = usize::from(positions & (1 << i) != 0);
            let event = HANDOFF[next[owner]];
            if owner == 1 && sessions[0].selection() == "publishPending" {
                b_steps_while_a_awaits_cut += 1;
            }
            let s = &mut sessions[owner];
            let accepted = s.advance(event);
            // The only physical cut request must follow readiness; only the
            // original applied witness starts drain, and a receipt cannot retire.
            let expected_effects: &[&str] = match event {
                "move.publish-request" => &["core.compareAndPublishOriginal"],
                "physical-publication" => {
                    &["notify.originalPublication", "journal.settleOriginalCut"]
                }
                "move.presented" => &["adapter.retireOldReceiver"],
                _ => &[],
            };
            effects(&accepted, expected_effects);
            let expected_state = [
                "preparing",
                "publishPending",
                "draining",
                "draining",
                "successor",
            ][next[owner]];
            assert_eq!(
                s.selection(),
                expected_state,
                "schedule {positions} event {event}"
            );
            assert_eq!(
                s.apply(event, &[]).outcome,
                Outcome::OutOfState,
                "duplicate {event}"
            );
            next[owner] += 1;
        }
        assert!(sessions.iter().all(|s| s.selection() == "successor"));
        observed_full_disjoint_progress |= b_steps_while_a_awaits_cut == 5;
    }
    assert_eq!(schedules, 252);
    assert!(
        observed_full_disjoint_progress,
        "B must complete while A's witness is held"
    );
}

#[test]
fn publication_and_retirement_reject_premature_and_foreign_inputs() {
    let competitor = Session::new("b");
    for phase in 0..=6 {
        let mut s = prepare(phase);
        assert_eq!(s.apply("move.presented", &[]).outcome, Outcome::OutOfState);
        assert_eq!(
            s.apply("move.old-revoked", &[]).outcome,
            Outcome::OutOfState
        );
        assert_eq!(
            s.timer("move.drain-expiry", "drainTimer", 1000).outcome,
            Outcome::OutOfState
        );
        if phase < 5 {
            assert_eq!(
                s.apply("move.publish-request", &[]).outcome,
                Outcome::OutOfState
            );
        }
        if phase < 6 {
            assert_eq!(
                s.apply("physical-publication", &[]).outcome,
                Outcome::OutOfState
            );
        }
        if phase > 0 {
            // A competing request cannot start another reservation on the same slice.
            assert_eq!(
                s.apply("connection.replace", &[]).outcome,
                Outcome::OutOfState
            );
        }
    }
    for (phase, event) in [
        (4, "decoder-ready"),
        (5, "move.publish-request"),
        (6, "physical-publication"),
        (7, "move.presented"),
    ] {
        let mut s = prepare(phase);
        for generation in [1, 3] {
            let result = s.apply(
                event,
                &[(
                    "binding",
                    token(&format!("a/physical-generation-{generation}")),
                )],
            );
            assert_eq!(result.outcome, Outcome::GuardRejected("currentBinding"));
        }
        for wrong_custody in [
            competitor.inputs["custody"].clone(),
            token("conversation/a/competing-move/effect/attempt-1"),
            token("conversation/a/original-move/effect/attempt-2"),
        ] {
            let wrong_owner = s.apply(event, &[("custody", wrong_custody)]);
            assert_eq!(wrong_owner.outcome, Outcome::GuardRejected("correlated"));
        }
        let accepted = s.advance(event);
        assert!(matches!(accepted.outcome, Outcome::Transition(_)));
    }
}

#[test]
fn withdrawal_before_cut_cannot_publish_even_when_original_completion_arrives() {
    // 1 reserving; 2 reserved; 3 transport preparing; 4 negotiated; 5 ready.
    for phase in 1..=5 {
        let mut s = prepare(phase);
        s.facts
            .insert("targetAuthorized".into(), Value::Bool(false));
        let fenced = s.advance("move.target-withdrawn");
        if phase == 1 {
            effects(
                &fenced,
                &[
                    "authority.fenceCandidate",
                    "executor.inspectOriginalReservation",
                ],
            );
            assert_eq!(s.selection(), "cancellingReservation");
            effects(
                &s.advance("move.reserved"),
                &["executor.releaseOriginalReservation"],
            );
        } else {
            effects(
                &fenced,
                &[
                    "authority.fenceCandidate",
                    "adapter.discardCandidate",
                    "executor.releaseOriginalReservation",
                ],
            );
        }
        assert_eq!(s.selection(), "incumbent");
        assert_eq!(
            s.apply("move.publish-request", &[]).outcome,
            Outcome::OutOfState
        );
        assert_eq!(
            s.apply("physical-publication", &[]).outcome,
            Outcome::OutOfState
        );
        assert_eq!(s.apply("move.presented", &[]).outcome, Outcome::OutOfState);
    }
}

#[test]
fn withdrawal_during_or_after_submission_preserves_original_effect_custody() {
    for start_uncertain in [false, true] {
        for applied in [false, true] {
            let mut s = prepare(6);
            if start_uncertain {
                effects(
                    &s.advance("move.publish-unknown"),
                    &["executor.reconcileOriginalCut"],
                );
            }
            s.facts
                .insert("targetAuthorized".into(), Value::Bool(false));
            effects(
                &s.advance("move.target-withdrawn"),
                &["authority.fenceCandidate", "executor.reconcileOriginalCut"],
            );
            assert_eq!(s.selection(), "uncertain");
            assert_eq!(
                s.apply("move.publish-request", &[]).outcome,
                Outcome::OutOfState
            );
            if applied {
                s.advance("physical-publication");
                assert_eq!(s.selection(), "draining");
                assert_eq!(
                    s.apply("notice.retry", &[]).outcome,
                    Outcome::GuardRejected("targetAuthorized")
                );
                assert_eq!(
                    s.apply("move.presented", &[]).outcome,
                    Outcome::GuardRejected("targetAuthorized")
                );
                let cutoff = s.timer("move.drain-expiry", "drainTimer", 1000);
                effects(&cutoff, &["adapter.retireOldReceiver"]);
                assert_eq!(s.selection(), "successor");
            } else {
                effects(
                    &s.advance("move.not-applied"),
                    &[
                        "adapter.discardCandidate",
                        "executor.releaseOriginalReservation",
                    ],
                );
                assert_eq!(s.selection(), "incumbent");
            }
            assert_eq!(
                s.apply("physical-publication", &[]).outcome,
                Outcome::OutOfState
            );
        }
    }
    for phase in 7..=9 {
        let mut s = prepare(phase);
        let previous = s.selection().to_owned();
        effects(
            &s.advance("move.target-withdrawn"),
            &["authority.fenceCandidate"],
        );
        assert_eq!(s.selection(), previous);
    }
}

#[test]
fn cutoff_requires_its_own_timer_and_fires_at_the_exact_boundary() {
    for phase in 1..=5 {
        let mut s = prepare(phase);
        assert_eq!(
            s.timer("move.prepare-deadline", "noticeTimer", 1000)
                .outcome,
            Outcome::GuardRejected("prepareTimerMatches")
        );
        assert_eq!(
            s.timer("move.prepare-deadline", "prepareTimer", 999)
                .outcome,
            Outcome::GuardRejected("prepareExpired")
        );
        let cutoff = s.timer("move.prepare-deadline", "prepareTimer", 1000);
        assert!(matches!(cutoff.outcome, Outcome::Transition(_)));
        if phase == 1 {
            s.advance("move.reserved");
        }
        assert_eq!(s.selection(), "incumbent");
        assert_eq!(
            s.apply("move.publish-request", &[]).outcome,
            Outcome::OutOfState
        );
    }
    // While receipt is lost, two valid local deadlines may arrive in either order.
    for drain_first in [false, true] {
        let mut s = prepare(7);
        assert_eq!(
            s.timer("move.drain-expiry", "noticeTimer", 1000).outcome,
            Outcome::GuardRejected("drainTimerMatches")
        );
        assert_eq!(
            s.timer("move.drain-expiry", "drainTimer", 999).outcome,
            Outcome::GuardRejected("drainExpired")
        );
        let mut cutoffs = [
            ("notification-expiry", "noticeTimer"),
            ("move.drain-expiry", "drainTimer"),
        ];
        if drain_first {
            cutoffs.reverse();
        }
        for (event, key) in cutoffs {
            let before = s.selection().to_owned();
            let result = s.timer(event, key, 1000);
            assert!(matches!(result.outcome, Outcome::Transition(_)));
            if event == "notification-expiry" {
                effects(&result, &[]);
                assert_eq!(s.selection(), before);
            } else {
                effects(&result, &["adapter.retireOldReceiver"]);
                assert_eq!(s.selection(), "successor");
            }
            assert_eq!(s.timer(event, key, 1000).outcome, Outcome::OutOfState);
        }
        assert_eq!(s.state.get("Operation.notice"), Some("expired"));
    }
}

#[test]
fn operation_cancellation_distinguishes_unsubmitted_uncertain_and_settled() {
    let mut unsubmitted = Session::new("a");
    effects(
        &unsubmitted.advance("operation.cancel"),
        &["executor.disposeOriginal"],
    );
    assert_eq!(unsubmitted.state.get("Operation.effect"), Some("cancelled"));
    assert_eq!(
        unsubmitted.apply("effect-completion:applied", &[]).outcome,
        Outcome::OutOfState
    );

    for (completion, terminal) in [
        ("effect-completion:applied", "applied"),
        ("effect-completion:not-applied", "failed"),
    ] {
        let mut submitted = Session::new("a");
        submitted
            .facts
            .insert("noSubmission".into(), Value::Bool(false));
        assert_eq!(
            submitted.apply("operation.cancel", &[]).outcome,
            Outcome::GuardRejected("noSubmission")
        );
        effects(
            &submitted.advance("operation.cancel:possible-submission"),
            &["executor.reconcileOriginalEffect"],
        );
        assert_eq!(submitted.state.get("Operation.effect"), Some("uncertain"));
        effects(
            &submitted.advance("operation.cancel"),
            &["executor.reconcileOriginalEffect"],
        );
        assert_eq!(submitted.state.get("Operation.effect"), Some("uncertain"));
        let stale = submitted.apply(
            completion,
            &[(
                "custody",
                token("conversation/a/competing-move/effect/attempt-1"),
            )],
        );
        assert_eq!(stale.outcome, Outcome::GuardRejected("correlated"));
        effects(&submitted.advance(completion), &[]);
        assert_eq!(submitted.state.get("Operation.effect"), Some(terminal));
        assert_eq!(
            submitted.apply("operation.cancel", &[]).outcome,
            Outcome::OutOfState
        );
        assert_eq!(
            submitted.apply(completion, &[]).outcome,
            Outcome::OutOfState
        );
    }
}
