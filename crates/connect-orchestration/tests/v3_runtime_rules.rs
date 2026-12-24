#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! Model V3 rules the validator required: a terminal Unknown never changes,
//! a withdrawn permit returns only under a strictly newer epoch, and the
//! runtime groups exclude every V2 row an approved rule replaced.
#[path = "../build_support/superseded.rs"]
mod superseded;

use std::collections::{BTreeMap, BTreeSet};

use connect_orchestration::{
    production_model, EventId, Outcome, ReduceError, State, Value, Values, SUPERSEDED_V2_ROWS,
};
use serde_json::Value as Json;

const ACTIVE: &str = include_str!("../../../orchestration/connect.yaml");
const SUPERSEDED: &str = include_str!("../../../orchestration/superseded-v2-rows.json");
const V2: &str = include_str!("../../../orchestration/history/v2.yaml");
/// Reviewed digest of the superseded-row list. Adding, removing or editing a
/// row changes it, so the list cannot grow without a reviewed test change.
const SUPERSEDED_SHA256: &str = "2eb0f72db27c849edee0053baaa33436235e4b65f8ddb7d3c890d47ae3ede274";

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
    // assigns another Operation.effect. The readers are the D7 re-hold and the
    // three lost call rows (ALIGN-029). They change Capacity.hold alone.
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
    assert_eq!(
        readers,
        [
            "ORCH-OPERATION/restart-unknown-kept",
            "ORCH-OPERATION/restart-unknown-released",
            "ORCH-OPERATION/custody-release",
            "ORCH-OPERATION/custody-release-copy",
            "ORCH-OPERATION/custody-release-unanswered",
        ]
    );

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

/// The effect may have happened before the abort reached its executor. Then the
/// exact confirmation finishes the operation, and nothing else can.
#[test]
fn a_cancelled_or_expired_operation_finishes_on_its_exact_confirmation() {
    use connect_orchestration::{
        typed::{
            connection_selection::{step, Event, GuardValues, OperationEffect, State},
            Refusal,
        },
        Effect,
    };
    let proved = GuardValues {
        event_custody_matches_fact_custody: true,
        event_applied_witness: true,
        ..GuardValues::default()
    };
    for from in [OperationEffect::Cancelling, OperationEffect::Expiring] {
        let state = State {
            operation_effect: from,
            ..State::default()
        };
        let (next, row) = step(state, Event::EffectCompletionApplied, &proved).unwrap();
        assert_eq!(next.operation_effect, OperationEffect::Applied);
        assert_eq!(row.effects, [Effect::JournalFinishOriginalOperation]);
        for (guard, facts) in [
            (
                "correlated",
                GuardValues {
                    event_custody_matches_fact_custody: false,
                    ..proved
                },
            ),
            (
                "appliedWitness",
                GuardValues {
                    event_applied_witness: false,
                    ..proved
                },
            ),
        ] {
            assert_eq!(
                step(state, Event::EffectCompletionApplied, &facts).unwrap_err(),
                Refusal::GuardRejected(guard)
            );
        }
        // Once finished, a late second answer changes nothing.
        assert_eq!(
            step(next, Event::EffectCompletionUnknown, &proved).unwrap_err(),
            Refusal::OutOfState
        );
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
    let mut listed: Vec<&str> = list["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect();
    assert_eq!(SUPERSEDED_V2_ROWS, listed.as_slice());
    for &id in connect_orchestration::HISTORY_ONLY_ROWS {
        if !listed.contains(&id) {
            listed.push(id);
        }
    }
    assert_eq!(
        connect_orchestration::RUNTIME_EXCLUDED_ROWS,
        listed.as_slice()
    );
    let rules: Vec<&str> = list["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["rule"].as_str().unwrap())
        .collect();
    for rule in ["D1", "D2", "D7", "D9", "D11", "D12", "C2"] {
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
        // The service may use older V2 rows only outside the history-only set.
        let state = source_state(row, &[]);
        for (event_u64, fact_u64) in [(1, 1), (2, 1), (1, 2)] {
            let (arguments, facts) = inputs(&chart, name, event_u64, fact_u64);
            let runtime = model
                .decide_runtime(&state, event(name), &arguments, &facts)
                .unwrap();
            assert_eq!(runtime.outcome, Outcome::OutOfState, "{id} is reachable");
            assert_eq!(runtime.state, state);
            let full = model.decide_typed(&state, event(name), &arguments, &facts);
            if connect_orchestration::HISTORY_ONLY_ROWS.contains(&id) {
                assert_eq!(full.unwrap(), runtime, "{id} exposed through service");
                assert_eq!(
                    model.decide(&state, name, &arguments, &facts).unwrap(),
                    runtime
                );
                continue;
            }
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

#[test]
fn the_runtime_group_never_reaches_an_uncertain_operation() {
    let chart = chart();
    let model = production_model();
    let runtime: Vec<&Json> = chart["transitions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| {
            let id = row["id"].as_str().unwrap();
            model
                .runtime_group(event(row["on"].as_str().unwrap()))
                .any(|r| r == id)
        })
        .collect();
    for row in &runtime {
        assert_ne!(
            row["assign"]["Operation.effect"], "uncertain",
            "{} reaches uncertain",
            row["id"]
        );
    }
    // Structural reachability over the runtime group alone, from initial states.
    let mut reached: BTreeMap<String, Vec<String>> = chart["regions"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, region)| {
            (
                name.clone(),
                vec![region["initial"].as_str().unwrap().to_owned()],
            )
        })
        .collect();
    loop {
        let mut changed = false;
        for row in &runtime {
            let enabled = row["from"]
                .as_object()
                .unwrap()
                .iter()
                .all(|(region, states)| {
                    states
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|s| reached[region].iter().any(|r| r == s.as_str().unwrap()))
                });
            if !enabled {
                continue;
            }
            for (region, state) in row["assign"].as_object().unwrap() {
                let state = state.as_str().unwrap().to_owned();
                let states = reached.get_mut(region).unwrap();
                if !states.contains(&state) {
                    states.push(state);
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }
    let operation = &reached["Operation.effect"];
    assert!(!operation.iter().any(|s| s == "uncertain"), "{operation:?}");
    assert!(operation.iter().any(|s| s == "unknown"), "{operation:?}");

    // An Unknown completion of a pending operation finishes it as terminal unknown.
    let pending = model
        .state_with(BTreeMap::from([(
            "Operation.effect".to_owned(),
            "pending".to_owned(),
        )]))
        .unwrap();
    let name = "effect-completion:unknown-terminal";
    let (arguments, facts) = inputs(&chart, name, 1, 1);
    let finished = model
        .decide_runtime(&pending, event(name), &arguments, &facts)
        .unwrap();
    assert_eq!(
        finished.outcome,
        Outcome::Transition("ORCH-OPERATION/unknown-terminal")
    );
    assert_eq!(finished.state.get("Operation.effect"), Some("unknown"));
    assert_eq!(
        finished
            .effects
            .iter()
            .map(|e| format!("{e:?}"))
            .collect::<Vec<_>>(),
        ["JournalFinishOriginalOperation"]
    );
    // The V2 inputs that led to uncertain are out of state in the runtime.
    for name in [
        "effect-completion:unknown",
        "operation.reconcile",
        "effect-deadline",
        "operation.cancel:possible-submission",
    ] {
        let (arguments, facts) = inputs(&chart, name, 2, 1);
        let refused = model
            .decide_runtime(&pending, event(name), &arguments, &facts)
            .unwrap();
        assert_eq!(refused.outcome, Outcome::OutOfState, "{name}");
    }
}

fn ids(rows: &Json) -> BTreeSet<String> {
    rows.as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn the_superseded_list_is_pinned_and_each_row_is_justified() {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(SUPERSEDED.as_bytes())),
        SUPERSEDED_SHA256
    );
    let list: Json = serde_json::from_str(SUPERSEDED).unwrap();
    let exact: Vec<(&str, &str)> = list["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["id"].as_str().unwrap(), row["rule"].as_str().unwrap()))
        .collect();
    assert_eq!(
        exact,
        [
            ("ORCH-OPERATION/cancel", "D1"),
            ("ORCH-OPERATION/cancel-after-submit", "D1"),
            ("ORCH-OPERATION/cancel-uncertain", "D1"),
            ("ORCH-OPERATION/effect-deadline", "D2"),
            ("ORCH-OPERATION/operation.reconcile", "D7"),
            ("ORCH-OPERATION/unknown", "D7"),
            ("ORCH-REPLACE/definite-no-cut", "D9"),
            ("ORCH-REPLACE/cancel-reserving-move.target-withdrawn", "D11"),
            ("ORCH-REPLACE/cancel-reserving-move.prepare-deadline", "D11"),
            ("ORCH-REPLACE/withdraw-during-cut", "D12"),
            ("ORCH-CONNECTION-PREPARE/connection.offer", "C2"),
            ("ORCH-REPLACE/release-reservation", "D11"),
            ("ORCH-REPLACE/withdraw-pre-cut", "D3"),
            ("ORCH-REPLACE/cancel-expired-preparation", "D2"),
            ("ORCH-CLOSE/conversation.close", "ALIGN-004"),
            ("ORCH-CLOSE/idle-expiry", "ALIGN-004"),
            ("ORCH-INVITE/first", "ALIGN-018"),
            ("ORCH-INVITE/additional", "ALIGN-018"),
        ]
    );

    let v2 = ids(&serde_json::from_str::<Json>(V2).unwrap()["transitions"]);
    let active = ids(&chart()["transitions"]);
    let check = |list: &Json, reads_v2: bool| {
        superseded::validate(list.to_string().as_bytes(), &v2, &active, reads_v2)
    };
    assert_eq!(check(&list, true).unwrap(), SUPERSEDED_V2_ROWS);
    assert_eq!(
        superseded::history_only(SUPERSEDED.as_bytes(), &active).unwrap(),
        connect_orchestration::HISTORY_ONLY_ROWS
    );
    let mut forged = list.clone();
    forged["history_only"].as_array_mut().unwrap().pop();
    assert!(superseded::history_only(forged.to_string().as_bytes(), &active).is_err());

    let mutated = |edit: &dyn Fn(&mut Json)| {
        let mut copy = list.clone();
        edit(&mut copy);
        copy
    };
    let push = |row: Json| {
        mutated(&move |l: &mut Json| l["rows"].as_array_mut().unwrap().push(row.clone()))
    };
    // An extra V2 row with nothing replacing it, under any rule.
    assert!(check(
        &push(serde_json::json!({"id": "ORCH-CREATE/request", "rule": "D1", "replaced_by": []})),
        true
    )
    .is_err());
    assert!(check(
        &push(serde_json::json!({"id": "ORCH-CREATE/request", "rule": "D1"})),
        true
    )
    .is_err());
    // An unknown rule ID.
    let unknown_rule = mutated(&|l: &mut Json| l["rows"][0]["rule"] = Json::from("D15"));
    assert!(check(&unknown_rule, true).is_err());
    let not_a_rule = mutated(&|l: &mut Json| l["rows"][0]["rule"] = Json::from("BE:13"));
    assert!(check(&not_a_rule, true).is_err());
    // A replacement that names a missing row, or a V2 row.
    let missing = mutated(&|l: &mut Json| {
        l["rows"][0]["replaced_by"] = serde_json::json!(["ORCH-OPERATION/no-such-row"])
    });
    assert!(check(&missing, true).is_err());
    let v2_replacement = mutated(&|l: &mut Json| {
        l["rows"][0]["replaced_by"] = serde_json::json!(["ORCH-OPERATION/applied"])
    });
    assert!(check(&v2_replacement, true).is_err());
    // A refused row needs a reason, and cannot also name replacements.
    let empty_reason = mutated(&|l: &mut Json| l["rows"][2]["refused"] = Json::from(" "));
    assert!(check(&empty_reason, true).is_err());
    let both = mutated(&|l: &mut Json| {
        l["rows"][2]["replaced_by"] = serde_json::json!(["ORCH-OPERATION/cancel-requested"])
    });
    assert!(check(&both, true).is_err());
    // A duplicate row, or a row that is not in V2.
    let duplicate = push(list["rows"][0].clone());
    assert!(check(&duplicate, true).is_err());
    let v3_row = push(serde_json::json!({
        "id": "ORCH-OPERATION/abort-unknown", "rule": "D1",
        "replaced_by": ["ORCH-OPERATION/cancel-confirmed"]
    }));
    assert!(check(&v3_row, true).is_err());

    // A listed row may leave the chart only once no V1/V2 original is read.
    let mut without = active.clone();
    without.remove("ORCH-OPERATION/cancel");
    let raw = SUPERSEDED.as_bytes();
    assert!(superseded::validate(raw, &v2, &without, true).is_err());
    assert!(superseded::validate(raw, &v2, &without, false).is_ok());
}

#[test]
fn a_drain_negotiated_move_still_drains_in_the_runtime_group() {
    let chart = chart();
    let model = production_model();
    assert!(!SUPERSEDED_V2_ROWS.contains(&"ORCH-NOTIFY/after-cut"));
    let cut = model
        .state_with(BTreeMap::from([
            (
                "Connection.selection".to_owned(),
                "publishPending".to_owned(),
            ),
            ("Operation.notice".to_owned(), "reserved".to_owned()),
        ]))
        .unwrap();
    for (name, row, next) in [
        ("physical-publication", "ORCH-NOTIFY/after-cut", "draining"),
        (
            "physical-publication:no-drain",
            "ORCH-NOTIFY/after-cut-no-drain",
            "successor",
        ),
    ] {
        let (arguments, facts) = inputs(&chart, name, 1, 1);
        let decision = model
            .decide_runtime(&cut, event(name), &arguments, &facts)
            .unwrap();
        assert_eq!(decision.outcome, Outcome::Transition(row));
        assert_eq!(decision.state.get("Connection.selection"), Some(next));
    }
}

/// The validator's case: ORCH-END/connection.end added under rule D1 with no
/// replacement would silently drop connection.end from the runtime group.
#[test]
fn adding_connection_end_under_d1_without_a_replacement_is_rejected() {
    use sha2::{Digest, Sha256};
    let mut list: Json = serde_json::from_str(SUPERSEDED).unwrap();
    list["rows"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"id": "ORCH-END/connection.end", "rule": "D1"}));
    let bytes = serde_json::to_string_pretty(&list).unwrap() + "\n";
    // The pinned digest no longer matches.
    assert_ne!(
        format!("{:x}", Sha256::digest(bytes.as_bytes())),
        SUPERSEDED_SHA256
    );
    // The build's list check refuses it, with or without an empty replaced_by.
    let v2 = ids(&serde_json::from_str::<Json>(V2).unwrap()["transitions"]);
    let active = ids(&chart()["transitions"]);
    assert!(v2.contains("ORCH-END/connection.end"));
    let error = superseded::validate(bytes.as_bytes(), &v2, &active, true).unwrap_err();
    assert!(error.contains("ORCH-END/connection.end"), "{error}");
    list["rows"].as_array_mut().unwrap().last_mut().unwrap()["replaced_by"] = serde_json::json!([]);
    assert!(superseded::validate(list.to_string().as_bytes(), &v2, &active, true).is_err());
    // And the shipped list keeps connection.end in its runtime group.
    let model = production_model();
    assert!(model
        .runtime_group(event("connection.end"))
        .any(|id| id == "ORCH-END/connection.end"));
}

#[path = "support/journal_paths.rs"]
mod journal_paths;
