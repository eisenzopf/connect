#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::sync::OnceLock;

use connect_orchestration::{
    production_model, Effect, Model, Outcome, ReduceError, State, Value, Values,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Case {
    id: String,
    overrides: BTreeMap<String, String>,
    initial: BTreeMap<String, String>,
    steps: Vec<Step>,
}

#[derive(Deserialize)]
struct Step {
    event: String,
    arguments: Values,
    facts: Values,
    state: BTreeMap<String, String>,
    result: String,
    effects: Vec<ExpectedEffect>,
}

#[derive(Deserialize)]
struct ExpectedEffect {
    id: String,
    owner: String,
    args_type: String,
    symbol: String,
    completion: String,
}

fn cases() -> &'static [Case] {
    static CASES: OnceLock<Vec<Case>> = OnceLock::new();
    CASES.get_or_init(|| {
        let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
        let root = manifest.parent().unwrap().parent().unwrap();
        let output = Command::new("python3")
            .arg("-B")
            .arg(manifest.join("tests/support/reference_scenarios.py"))
            .arg(root)
            .output()
            .expect("start local Python 3 reference interpreter");
        assert!(
            output.status.success(),
            "reference interpreter failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        let cases: Vec<Case> =
            serde_json::from_slice(&output.stdout).expect("decode reference scenarios");
        let inventory: Vec<_> = cases
            .iter()
            .map(|c| (c.id.as_str(), c.steps.len()))
            .collect();
        assert_eq!(
            inventory.as_slice(),
            REVIEWED_INVENTORY,
            "reviewed scenario inventory"
        );
        cases
    })
}

fn case(id: &str) -> &'static Case {
    cases()
        .iter()
        .find(|case| case.id == id)
        .expect("reviewed case")
}

fn check_state(state: &State, expected: &BTreeMap<String, String>, location: &str) {
    // The reviewed oracle is the V1 reference chart. Later releases only add
    // regions; a reviewed scenario must leave every added region at its
    // initial state.
    let initial = production_model().initial_state();
    let mut added = 0;
    for (region, value) in state.iter() {
        if !expected.contains_key(region) {
            added += 1;
            assert_eq!(
                Some(value),
                initial.get(region),
                "{location}: added region {region} changed"
            );
        }
    }
    assert_eq!(
        state.iter().count() - added,
        expected.len(),
        "{location}: region count"
    );
    for (region, value) in expected {
        assert_eq!(
            state.get(region),
            Some(value.as_str()),
            "{location}: {region}"
        );
    }
}

fn check_effects(actual: &[Effect], expected: &[ExpectedEffect], location: &str) {
    assert_eq!(actual.len(), expected.len(), "{location}: effect count");
    for (i, (effect, expected)) in actual.iter().zip(expected).enumerate() {
        let descriptor = (
            effect.id(),
            effect.owner(),
            effect.args_type(),
            effect.symbol(),
            effect.completion(),
        );
        let reference = (
            expected.id.as_str(),
            expected.owner.as_str(),
            expected.args_type.as_str(),
            expected.symbol.as_str(),
            expected.completion.as_str(),
        );
        assert_eq!(descriptor, reference, "{location}: effect {i}");
    }
}

fn checked_step(model: &Model, state: &State, step: &Step, location: &str) -> State {
    let decision = model
        .decide(state, &step.event, &step.arguments, &step.facts)
        .unwrap_or_else(|err| panic!("{location}: unexpected error: {err:?}"));
    // Replay from the same snapshot to catch hidden reducer state or nondeterministic effects.
    let replay = model
        .decide(state, &step.event, &step.arguments, &step.facts)
        .unwrap();
    assert_eq!(decision, replay, "{location}: deterministic replay");
    let expected_outcome = match decision.outcome {
        Outcome::Transition(_) => step.result.starts_with("ORCH-"),
        Outcome::GuardRejected(_) => {
            !step.result.starts_with("ORCH-") && step.result != "out-of-state"
        }
        Outcome::OutOfState => step.result == "out-of-state",
    };
    assert!(
        expected_outcome,
        "{location}: wrong outcome kind for {}",
        step.result
    );
    assert_eq!(
        decision.outcome.label(),
        step.result,
        "{location}: transition/refusal"
    );
    check_state(&decision.state, &step.state, location);
    check_effects(&decision.effects, &step.effects, location);
    if !matches!(decision.outcome, Outcome::Transition(_)) {
        assert_eq!(&decision.state, state, "{location}: refusal changed state");
        assert!(
            decision.effects.is_empty(),
            "{location}: refusal emitted an effect"
        );
    }
    decision.state
}

fn run_reviewed(id: &str) {
    let case = case(id);
    let model = production_model();
    let mut state = model.state_with(case.overrides.clone()).unwrap();
    check_state(&state, &case.initial, &case.id);
    for (i, step) in case.steps.iter().enumerate() {
        let location = format!("{id} step {} ({})", i + 1, step.event);
        state = checked_step(model, &state, step, &location);
    }
}

macro_rules! reviewed_scenarios {
    ($(($id:literal, $steps:literal, $name:ident)),+ $(,)?) => {
        const REVIEWED_INVENTORY: &[(&str, usize)] = &[$(($id, $steps)),+];
        $(#[test] fn $name() { run_reviewed($id); })+
    };
}

reviewed_scenarios!(
    ("M01", 16, m01_receipt_precedes_presentation),
    ("M02", 7, m02_revocation_before_publish),
    ("M03", 14, m03_uncertain_cut_and_target_withdrawal),
    ("M04", 4, m04_saturation_and_definite_refusal),
    ("M05", 4, m05_artifact_deletion_and_stale_digest),
    ("M06", 8, m06_message_and_receipt_authorization),
    ("M07", 3, m07_connection_end_preserves_session),
    ("M08", 4, m08_cancel_after_possible_submission),
    ("M09", 2, m09_codec_renegotiation_refusal),
    ("M10", 4, m10_public_connection_readiness),
    ("M11", 5, m11_exact_membership_rollback),
    ("M12", 6, m12_provider_response_loss),
    ("M13", 4, m13_late_reservation_after_withdrawal),
    ("M14", 9, m14_distinct_notice_and_drain_timers),
    ("M15", 2, m15_revocation_during_saturation),
    ("M16", 10, m16_invitation_history_and_preferences),
);

#[test]
fn missing_or_mistyped_authority_cannot_authorize_a_transition() {
    let model = production_model();
    let state = model.initial_state();
    let arguments = Values::new();
    let mut facts = Values::from([("reservedCapacity".into(), Value::Bool(true))]);
    assert!(matches!(
        model.decide(&state, "conversation.create", &arguments, &facts),
        Err(ReduceError::MissingFact {
            field: "currentAuthority",
            ..
        })
    ));
    facts.insert("currentAuthority".into(), Value::Token("true".into()));
    assert!(matches!(
        model.decide(&state, "conversation.create", &arguments, &facts),
        Err(ReduceError::InvalidFact {
            field: "currentAuthority",
            ..
        })
    ));
    facts.insert("currentAuthority".into(), Value::Bool(false));
    let refused = model
        .decide(&state, "conversation.create", &arguments, &facts)
        .unwrap();
    assert!(matches!(
        refused.outcome,
        Outcome::GuardRejected("currentAuthority")
    ));
    assert_eq!(refused.state, state);
    assert!(refused.effects.is_empty());
}

#[test]
fn ready_candidate_rejects_stale_operation_binding_and_revision() {
    let case = case("M01");
    let model = production_model();
    let mut state = model.state_with(case.overrides.clone()).unwrap();
    let publish = case
        .steps
        .iter()
        .position(|step| step.event == "move.publish-request")
        .unwrap();
    for step in &case.steps[..publish] {
        state = checked_step(model, &state, step, "prepare M01 candidate");
    }
    let step = &case.steps[publish];
    for (key, stale, guard) in [
        (
            "custody",
            Value::Token("prior-attempt".into()),
            "correlated",
        ),
        (
            "binding",
            Value::Token("prior-decoder".into()),
            "currentBinding",
        ),
        ("revision", Value::U64(6), "currentRevision"),
    ] {
        let mut arguments = step.arguments.clone();
        arguments.insert(key.into(), stale);
        let refused = model
            .decide(&state, &step.event, &arguments, &step.facts)
            .unwrap();
        assert!(matches!(refused.outcome, Outcome::GuardRejected(name) if name == guard));
        assert_eq!(refused.state, state, "{key}: stale input changed state");
        assert!(
            refused.effects.is_empty(),
            "{key}: stale input emitted an effect"
        );
    }
    checked_step(
        model,
        &state,
        step,
        "publish M01 with original operation and binding",
    );
}
