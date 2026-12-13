//! Model V3 rules the validator required: a terminal Unknown never changes,
//! a withdrawn permit returns only under a strictly newer epoch, and the
//! runtime groups exclude every V2 row an approved rule replaced.
use std::collections::BTreeMap;

use connect_orchestration::{
    production_model, EventId, Outcome, ReduceError, State, Value, Values, SUPERSEDED_V2_ROWS,
};
use serde_json::Value as Json;

const ACTIVE: &str = include_str!("../../../orchestration/connect.yaml");
const SUPERSEDED: &str = include_str!("../../../orchestration/superseded-v2-rows.json");

fn chart() -> Json {
    serde_json::from_str(ACTIVE).unwrap()
}

fn sample(ty: &str, u64_value: u64) -> Value {
    match ty {
        "bool" => Value::Bool(true),
        "u64" => Value::U64(u64_value),
        "token" => Value::Token("t".to_owned()),
        "trackSet" => Value::TokenSet(vec!["t".to_owned()]),
        other => panic!("unknown type {other}"),
    }
}

/// A complete, well-typed payload and fact set. Event integers can be set
/// above fact integers so that strict-order guards pass as well as fail.
fn inputs(chart: &Json, event: &str, event_u64: u64, fact_u64: u64) -> (Values, Values) {
    let fields = chart["events"][event]["fields"].as_object().unwrap();
    let arguments = fields
        .iter()
        .map(|(name, ty)| (name.clone(), sample(ty.as_str().unwrap(), event_u64)))
        .collect();
    let facts = chart["facts"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, ty)| (name.clone(), sample(ty.as_str().unwrap(), fact_u64)))
        .collect();
    (arguments, facts)
}

/// The state a row's source predicate selects, using its first listed state
/// for each region unless overridden.
fn source_state(row: &Json, overrides: &[(&str, &str)]) -> State {
    let mut values: BTreeMap<String, String> = row["from"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(region, states)| (region.clone(), states[0].as_str().unwrap().to_owned()))
        .collect();
    for (region, state) in overrides {
        values.insert((*region).to_owned(), (*state).to_owned());
    }
    production_model().state_with(values).unwrap()
}

fn event(name: &str) -> EventId {
    EventId::parse(name).unwrap()
}

#[test]
fn no_transition_leaves_the_terminal_unknown_operation() {
    let chart = chart();
    let states = chart["regions"]["Operation.effect"]["states"]
        .as_array()
        .unwrap();
    assert!(states.contains(&Json::from("unknown")));
    let v2: Json =
        serde_json::from_str(include_str!("../../../orchestration/history/v2.yaml")).unwrap();
    assert!(!v2["regions"]["Operation.effect"]["states"]
        .as_array()
        .unwrap()
        .contains(&Json::from("unknown")));

    // Structure: only V3 rows enter `unknown`, and no row that reads it
    // assigns another Operation.effect. The only reader is the D7 re-hold,
    // which changes Capacity.hold alone.
    let mut readers = Vec::new();
    for row in chart["transitions"].as_array().unwrap() {
        let id = row["id"].as_str().unwrap();
        let reads = row["from"]["Operation.effect"]
            .as_array()
            .is_some_and(|s| s.contains(&Json::from("unknown")));
        let writes = row["assign"]["Operation.effect"].as_str();
        if writes == Some("unknown") {
            assert!(
                v2["transitions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|r| r["id"] != id),
                "{id} is a V2 row"
            );
        }
        if reads {
            readers.push(id);
            assert!(
                matches!(writes, None | Some("unknown")),
                "{id} leaves the terminal unknown state"
            );
        }
    }
    assert_eq!(readers, ["ORCH-OPERATION/restart-unknown-kept"]);

    // Behavior: every row of every event whose source names Operation.effect,
    // fired from `unknown` with every guard satisfiable, leaves it unknown.
    let model = production_model();
    for row in chart["transitions"].as_array().unwrap() {
        if row["from"]["Operation.effect"].is_null() {
            continue;
        }
        let name = row["on"].as_str().unwrap();
        let state = source_state(row, &[("Operation.effect", "unknown")]);
        for (event_u64, fact_u64) in [(1, 1), (2, 1), (1, 2)] {
            let (arguments, facts) = inputs(&chart, name, event_u64, fact_u64);
            let decision = model
                .decide_typed(&state, event(name), &arguments, &facts)
                .unwrap();
            assert_eq!(
                decision.state.get("Operation.effect"),
                Some("unknown"),
                "{name} from unknown: {:?}",
                decision.outcome
            );
        }
    }

    // The events the validator named are refused outright from unknown.
    let state = model
        .state_with(BTreeMap::from([(
            "Operation.effect".to_owned(),
            "unknown".to_owned(),
        )]))
        .unwrap();
    for name in [
        "effect-completion:applied",
        "effect-completion:not-applied",
        "effect-completion:unknown",
        "operation.reconcile",
        "operation.cancel",
        "operation.cancel-request",
        "effect-deadline",
    ] {
        let (arguments, facts) = inputs(&chart, name, 1, 1);
        let decision = model
            .decide_typed(&state, event(name), &arguments, &facts)
            .unwrap();
        assert_eq!(decision.outcome, Outcome::OutOfState, "{name}");
    }
}

#[test]
fn unknown_close_out_is_terminal_and_re_held_once() {
    let chart = chart();
    let model = production_model();
    let custody = |name: &str| inputs(&chart, name, 1, 1);
    for from in ["cancelling", "expiring"] {
        let state = model
            .state_with(BTreeMap::from([(
                "Operation.effect".to_owned(),
                from.to_owned(),
            )]))
            .unwrap();
        let (arguments, facts) = custody("effect-completion:unknown");
        let closed = model
            .decide_typed(
                &state,
                event("effect-completion:unknown"),
                &arguments,
                &facts,
            )
            .unwrap();
        assert_eq!(
            closed.outcome,
            Outcome::Transition("ORCH-OPERATION/abort-unknown")
        );
        assert_eq!(closed.state.get("Operation.effect"), Some("unknown"));
    }
    let state = model
        .state_with(BTreeMap::from([(
            "Operation.effect".to_owned(),
            "pending".to_owned(),
        )]))
        .unwrap();
    let (arguments, facts) = custody("operation.restart:unknown");
    let closed = model
        .decide_typed(
            &state,
            event("operation.restart:unknown"),
            &arguments,
            &facts,
        )
        .unwrap();
    assert_eq!(
        closed.outcome,
        Outcome::Transition("ORCH-OPERATION/restart-unknown")
    );
    assert_eq!(closed.state.get("Operation.effect"), Some("unknown"));
    assert_eq!(closed.state.get("Capacity.hold"), Some("unknown"));
    // A later restart re-holds a released reservation and changes nothing else.
    let released = model
        .state_with(BTreeMap::from([(
            "Operation.effect".to_owned(),
            "unknown".to_owned(),
        )]))
        .unwrap();
    let again = model
        .decide_typed(
            &released,
            event("operation.restart:unknown"),
            &arguments,
            &facts,
        )
        .unwrap();
    assert_eq!(
        again.outcome,
        Outcome::Transition("ORCH-OPERATION/restart-unknown-kept")
    );
    assert_eq!(again.state.get("Operation.effect"), Some("unknown"));
    assert!(again.effects.is_empty());
}

#[test]
fn a_withdrawn_permit_returns_only_under_a_newer_epoch() {
    let chart = chart();
    let model = production_model();
    let permit = event("session.permit");
    let at = |state: &str| {
        model
            .state_with(BTreeMap::from([(
                "Session.permit".to_owned(),
                state.to_owned(),
            )]))
            .unwrap()
    };
    let payload = |epoch: u64| {
        let (mut arguments, mut facts) = inputs(&chart, "session.permit", 1, 1);
        arguments.insert("revision".to_owned(), Value::U64(7));
        arguments.insert("epoch".to_owned(), Value::U64(epoch));
        facts.insert("revision".to_owned(), Value::U64(7));
        facts.insert("epoch".to_owned(), Value::U64(4));
        (arguments, facts)
    };

    let withdrawn = at("withdrawn");
    for epoch in [3, 4] {
        let (arguments, facts) = payload(epoch);
        let refused = model
            .decide_typed(&withdrawn, permit, &arguments, &facts)
            .unwrap();
        assert_eq!(refused.outcome, Outcome::GuardRejected("newerEpoch"));
        assert_eq!(refused.state.get("Session.permit"), Some("withdrawn"));
        assert!(refused.effects.is_empty());
    }
    let (arguments, facts) = payload(5);
    let renewed = model
        .decide_typed(&withdrawn, permit, &arguments, &facts)
        .unwrap();
    assert_eq!(
        renewed.outcome,
        Outcome::Transition("ORCH-SESSION-UPDATE/permit-renewed")
    );
    assert_eq!(renewed.state.get("Session.permit"), Some("permitted"));

    // A permit that was never withdrawn changes within its epoch.
    for from in ["absent", "permitted"] {
        let (arguments, facts) = payload(4);
        let granted = model
            .decide_typed(&at(from), permit, &arguments, &facts)
            .unwrap();
        assert_eq!(
            granted.outcome,
            Outcome::Transition("ORCH-SESSION-UPDATE/permit")
        );
    }

    // The chart states the guard: no row moves withdrawn -> permitted without it.
    for row in chart["transitions"].as_array().unwrap() {
        let reads = row["from"]["Session.permit"]
            .as_array()
            .is_some_and(|s| s.contains(&Json::from("withdrawn")));
        if reads && row["assign"]["Session.permit"] == "permitted" {
            assert!(
                row["guards"]
                    .as_array()
                    .unwrap()
                    .contains(&Json::from("newerEpoch")),
                "{}",
                row["id"]
            );
        }
    }
}

#[test]
fn runtime_groups_exclude_every_superseded_v2_row() {
    let chart = chart();
    let list: Json = serde_json::from_str(SUPERSEDED).unwrap();
    let listed: Vec<&str> = list["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect();
    assert_eq!(SUPERSEDED_V2_ROWS, listed.as_slice());
    let rules: Vec<&str> = list["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["rule"].as_str().unwrap())
        .collect();
    for rule in ["D1", "D2", "D9", "D10", "D11", "D12", "C2"] {
        assert!(rules.contains(&rule), "{rule} has no superseded row");
    }

    let model = production_model();
    for &id in EventId::ALL {
        for row in model.runtime_group(id) {
            assert!(!listed.contains(&row), "{row} is in a runtime group");
        }
    }
    for row in chart["transitions"].as_array().unwrap() {
        let id = row["id"].as_str().unwrap();
        let name = row["on"].as_str().unwrap();
        let in_group = model.runtime_group(event(name)).any(|r| r == id);
        assert_eq!(in_group, !listed.contains(&id), "{id}");
        if !listed.contains(&id) {
            continue;
        }
        // From the only state that selects the superseded row, the runtime
        // refuses, while the full chart (the old service path) reaches it.
        let state = source_state(row, &[]);
        for (event_u64, fact_u64) in [(1, 1), (2, 1), (1, 2)] {
            let (arguments, facts) = inputs(&chart, name, event_u64, fact_u64);
            let runtime = model
                .decide_runtime(&state, event(name), &arguments, &facts)
                .unwrap();
            assert_eq!(runtime.outcome, Outcome::OutOfState, "{id} is reachable");
            assert_eq!(runtime.state, state);
            let full = model.decide_typed(&state, event(name), &arguments, &facts);
            assert!(
                matches!(
                    full,
                    Ok(ref d) if d.outcome != Outcome::OutOfState
                ) || matches!(full, Err(ReduceError::MissingFact { .. })),
                "{id} is not selected by the full chart"
            );
        }
    }
}
