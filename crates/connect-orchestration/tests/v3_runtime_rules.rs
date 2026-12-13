//! Model V3 rules the validator required: the runtime groups exclude every
//! V2 row an approved rule replaced.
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
