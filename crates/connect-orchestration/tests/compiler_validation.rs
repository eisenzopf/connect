#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! Negative builds against the real chart and the same validators used by build.rs.
#[path = "../build_support/generate.rs"]
mod generate;
#[path = "../build_support/model.rs"]
mod model;

use serde_json::{json, Value};
use std::path::{Path, PathBuf};

const CHART: &str = include_str!("../../../orchestration/connect.yaml");
const AUDIT: &[u8] =
    include_bytes!("../../../docs/developer/connect-orchestration-contract-audit.json");
const LEDGER: &[u8] =
    include_bytes!("../../../docs/developer/connect-orchestration-state-machine-plan.json");

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn reject(change: impl FnOnce(&mut Value), expected: &str) {
    let mut input: Value = serde_json::from_str(CHART).unwrap();
    change(&mut input);
    let chart: model::Chart = serde_json::from_value(input).unwrap();
    let refs = model::References::parse(AUDIT, LEDGER).unwrap();
    let error = model::validate(&chart, &refs, &root()).expect_err("mutated model compiled");
    assert!(error.contains(expected), "{error} (expected {expected})");
}

#[test]
fn overlapping_source_states_remain_ambiguous_with_different_guards() {
    reject(
        |input| {
            let mut duplicate = input["transitions"][0].clone();
            duplicate["id"] = json!("ORCH-CREATE/ambiguous");
            duplicate["guards"] = json!(["finiteCapacity"]);
            input["transitions"].as_array_mut().unwrap().push(duplicate);
        },
        "ambiguous state match",
    );
}

#[test]
fn unknown_guards_effects_and_wrong_operand_types_are_rejected() {
    reject(
        |input| input["transitions"][0]["guards"][0] = json!("inventedGuard"),
        "unknown guard",
    );
    reject(
        |input| input["transitions"][0]["emit"][0] = json!("core.invented"),
        "unknown effect",
    );
    reject(
        |input| input["facts"]["currentAuthority"] = json!("u64"),
        "incompatible guard operands",
    );
    reject(
        |input| input["guards"]["currentAuthority"]["left"] = json!("event.unverified"),
        "unregistered operand",
    );
}

#[test]
fn a_region_cannot_be_smuggled_into_a_guard_operand() {
    reject(
        |input| input["guards"]["currentAuthority"]["left"] = json!("Session.permit"),
        "invalid operand namespace Session.permit",
    );
    reject(
        |input| input["guards"]["currentRevision"]["right"] = json!("Session.permit"),
        "invalid operand namespace Session.permit",
    );
}

#[test]
fn each_generated_predicate_reads_exactly_its_own_source_regions() {
    use connect_orchestration::RUNTIME_EXCLUDED_ROWS;
    use std::collections::BTreeMap;

    // The behavioral checks vary one unrelated region at a time. Also inspect
    // the actual compiled predicates so an extra condition requiring two
    // unrelated regions together cannot escape those checks.
    let chart: model::Chart = serde_json::from_str(CHART).unwrap();
    let mut expected: BTreeMap<_, _> = chart
        .transitions
        .iter()
        .filter(|row| !RUNTIME_EXCLUDED_ROWS.contains(&row.id.as_str()))
        .map(|row| {
            let fields: Vec<_> = row.from.keys().map(|r| generate::snake(r)).collect();
            (row.id.as_str(), fields)
        })
        .collect();
    let mut fields = Vec::new();
    for line in include_str!(concat!(env!("OUT_DIR"), "/typed.rs")).lines() {
        if line.starts_with("//") {
            continue;
        }
        for read in line.split("state.").skip(1) {
            let field = read
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .next()
                .unwrap();
            fields.push(field);
        }
        if let Some((_, row)) = line.split_once("Step { id: ") {
            let id = row.split('"').nth(1).unwrap();
            let from = expected
                .remove(id)
                .unwrap_or_else(|| panic!("unexpected row {id}"));
            assert_eq!(fields, from, "{id}");
            fields.clear();
        }
    }
    assert!(fields.is_empty(), "unscoped reads: {fields:?}");
    assert!(expected.is_empty(), "missing rows: {expected:?}");
}

#[test]
fn assignments_cannot_touch_unobserved_regions_or_unreachable_states() {
    reject(
        |input| input["transitions"][0]["assign"]["Operation.lifecycle"] = json!("done"),
        "assignment outside guarded region",
    );
    reject(
        |input| {
            input["regions"]["Conversation.lifecycle"]["states"]
                .as_array_mut()
                .unwrap()
                .push(json!("orphan"))
        },
        "unreachable state",
    );
}

#[test]
fn unresolved_contract_proof_and_family_references_are_rejected() {
    reject(
        |input| input["transitions"][0]["contract_paths"][0] = json!("contracts/invented.md"),
        "unresolved contract",
    );
    reject(
        |input| input["transitions"][0]["proof"] = json!("COS-T-invented"),
        "unknown proof",
    );
    reject(
        |input| input["transitions"][0]["family"] = json!("ORCH-unknown"),
        "unknown ORCH family",
    );
}

#[test]
fn duplicate_keys_and_missing_operands_do_not_silently_change_policy() {
    let repeated = CHART.replacen(
        "\"currentAuthority\": \"bool\"",
        "\"currentAuthority\": \"u64\", \"currentAuthority\": \"bool\"",
        1,
    );
    assert_ne!(repeated, CHART);
    let error = serde_json::from_str::<model::Chart>(&repeated)
        .err()
        .unwrap();
    assert!(error.to_string().contains("duplicate key currentAuthority"));
    let mut value: Value = serde_json::from_str(CHART).unwrap();
    value["guards"]["currentAuthority"]
        .as_object_mut()
        .unwrap()
        .remove("right");
    assert!(serde_json::from_value::<model::Chart>(value).is_err());
}

#[test]
fn output_is_deterministic_and_review_views_share_the_compiled_digest() {
    use connect_orchestration::compiler::MODEL_HASH;
    let chart: model::Chart = serde_json::from_str(CHART).unwrap();
    let generated = generate::generate(&chart, MODEL_HASH).unwrap();
    assert_eq!(
        generated.dispatch.as_bytes(),
        include_bytes!(concat!(env!("OUT_DIR"), "/model.rs"))
    );
    assert_eq!(
        generated.registry.as_bytes(),
        include_bytes!(concat!(env!("OUT_DIR"), "/registry.json"))
    );
    assert_eq!(
        generated.table.as_bytes(),
        include_bytes!(concat!(env!("OUT_DIR"), "/transitions.md"))
    );
    assert_eq!(
        generated.diagram.as_bytes(),
        include_bytes!(concat!(env!("OUT_DIR"), "/regions.mmd"))
    );
    assert_eq!(
        generated.html.as_bytes(),
        include_bytes!(concat!(env!("OUT_DIR"), "/index.html"))
    );
    for output in [
        &generated.registry,
        &generated.table,
        &generated.diagram,
        &generated.html,
    ] {
        assert!(output.contains(MODEL_HASH));
    }
    // The tracked views opened by reviewers must match the artifacts in this build.
    for (name, expected) in [
        ("index.html", &generated.html),
        ("registry.json", &generated.registry),
        ("regions.mmd", &generated.diagram),
        ("transitions.md", &generated.table),
    ] {
        let published = std::fs::read_to_string(root().join("orchestration/review").join(name))
            .expect("read tracked model review artifact");
        assert_eq!(&published, expected, "stale review artifact {name}");
    }
    for row in &chart.transitions {
        assert!(generated.table.contains(&row.id));
        assert!(generated.html.contains(&row.id));
    }
}

#[test]
fn a_chart_without_the_unknown_completion_binding_cannot_generate_dispatch() {
    let mut value: Value = serde_json::from_str(CHART).unwrap();
    let events = value["events"].as_object_mut().unwrap();
    let unknown = events.remove("effect-completion:unknown").unwrap();
    events.insert("effect-completion:unrecognized".to_owned(), unknown);
    for row in value["transitions"].as_array_mut().unwrap() {
        if row["on"] == "effect-completion:unknown" {
            row["on"] = json!("effect-completion:unrecognized");
        }
    }
    let chart: model::Chart = serde_json::from_value(value).unwrap();
    let refs = model::References::parse(AUDIT, LEDGER).unwrap();
    model::validate(&chart, &refs, &root()).unwrap();
    let error = generate::generate(&chart, "mutation").err().unwrap();
    assert!(
        error.contains("missing outcome event effect-completion:unknown"),
        "{error}"
    );
}
