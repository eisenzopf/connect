#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! Release provenance, directional policy, and the unchanged rules that make
//! the V1 and V2 native handoff observations readable under model V3.
#[path = "../build_support/recovery.rs"]
mod recovery;

use connect_orchestration::compiler::{
    supports_native_handoff_recovery, MODEL_HASH, MODEL_VERSION,
};
use recovery::Catalog;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const CATALOG: &str = include_str!("../../../orchestration/native-handoff-recovery.json");
const V1: &[u8] = include_bytes!("../../../orchestration/history/v1.yaml");
const V2: &[u8] = include_bytes!("../../../orchestration/history/v2.yaml");
const INITIAL_V3: &[u8] = include_bytes!("../../../orchestration/history/v3-initial.yaml");
const PREPARATION_V3: &[u8] = include_bytes!("../../../orchestration/history/v3-preparation.yaml");
const RECONCILIATION_V3: &[u8] =
    include_bytes!("../../../orchestration/history/v3-reconciliation.yaml");
const BEFORE_PARTY_GONE_V3: &[u8] =
    include_bytes!("../../../orchestration/history/v3-before-party-gone.yaml");
const BEFORE_HEARD_V3: &[u8] =
    include_bytes!("../../../orchestration/history/v3-before-handoff-heard.yaml");
const BEFORE_CONTACT_V3: &[u8] =
    include_bytes!("../../../orchestration/history/v3-before-contact-pairing.yaml");
const BEFORE_ABORT_APPLIED_V3: &[u8] =
    include_bytes!("../../../orchestration/history/v3-before-abort-applied.yaml");
const BEFORE_LOST_CALLS_V3: &[u8] =
    include_bytes!("../../../orchestration/history/v3-before-lost-calls.yaml");
const BEFORE_MEMBERSHIP_V3: &[u8] =
    include_bytes!("../../../orchestration/history/v3-before-membership.yaml");
const ACTIVE: &[u8] = include_bytes!("../../../orchestration/connect.yaml");
const REVIEW: &str =
    include_str!("../../../docs/developer/orchestration-readiness/design-reviews.json");

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn release(releases: &Value, version: u64) -> &str {
    releases["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["version"] == version)
        .unwrap()["sha256"]
        .as_str()
        .unwrap()
}

const SUPERSEDED: &str = include_str!("../../../orchestration/superseded-v2-rows.json");

/// The rows a release may drop: the superseded list, but only when the
/// release's catalog entry reads no V1 or V2 original. Release 3 reads both,
/// so in V3 every listed row must stay.
fn removable(catalog: &Value, version: u64) -> BTreeSet<String> {
    let entry = catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["version"] == version)
        .unwrap();
    let reads_v1_or_v2 = entry["readable_predecessors"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v == 1 || v == 2);
    if reads_v1_or_v2 {
        BTreeSet::new()
    } else {
        superseded()
    }
}

fn superseded() -> BTreeSet<String> {
    let list: Value = serde_json::from_str(SUPERSEDED).unwrap();
    list["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect()
}

/// Every element of `old` is present unchanged in `new`. Regions keep their
/// initial state and scope and their states as a prefix; transitions keep
/// their order as a prefix. New rows, events, guards, effects, facts, states
/// and regions are additions only, so no recorded predecessor rule changes.
/// The one permitted removal is a row listed in `superseded` (replaced by an
/// approved rule), with any event, guard or effect only those removed rows used.
fn assert_superset(old: &Value, new: &Value, superseded: &BTreeSet<String>) {
    let present: BTreeSet<&str> = new["transitions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect();
    let (kept, removed): (Vec<&Value>, Vec<&Value>) = old["transitions"]
        .as_array()
        .unwrap()
        .iter()
        .partition(|row| present.contains(row["id"].as_str().unwrap()));
    for row in &removed {
        let id = row["id"].as_str().unwrap();
        assert!(superseded.contains(id), "transition {id} removed");
    }
    // Names that only removed superseded rows referenced may go with them.
    let names = |rows: &[&Value]| -> BTreeSet<String> {
        rows.iter()
            .flat_map(|row| {
                let mut names = vec![row["on"].as_str().unwrap().to_owned()];
                for key in ["guards", "emit"] {
                    names.extend(
                        row[key]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|n| n.as_str().unwrap().to_owned()),
                    );
                }
                names
            })
            .collect()
    };
    let still_used = names(&kept);
    let orphaned: BTreeSet<String> = names(&removed).difference(&still_used).cloned().collect();
    for (key, value) in old.as_object().unwrap() {
        if key == "model_version" {
            continue;
        }
        let next = &new[key];
        match value {
            Value::Object(entries) if key == "regions" => {
                for (name, region) in entries {
                    let grown = &next[name];
                    assert_eq!(grown["initial"], region["initial"], "{name}");
                    assert_eq!(grown["scope"], region["scope"], "{name}");
                    let states = region["states"].as_array().unwrap();
                    assert_eq!(
                        &grown["states"].as_array().unwrap()[..states.len()],
                        states.as_slice(),
                        "{name}"
                    );
                }
            }
            Value::Object(entries) => {
                for (name, entry) in entries {
                    let removable = matches!(key.as_str(), "events" | "guards" | "effects")
                        && orphaned.contains(name)
                        && next.get(name).is_none();
                    if !removable {
                        assert_eq!(&next[name], entry, "{key}.{name} changed");
                    }
                }
            }
            Value::Array(_) if key == "transitions" => {
                let rows = next.as_array().unwrap();
                assert!(rows.len() >= kept.len(), "transitions");
                for (grown, row) in rows.iter().zip(&kept) {
                    assert_eq!(grown, *row, "transitions");
                }
            }
            Value::Array(rows) => {
                assert_eq!(
                    &next.as_array().unwrap()[..rows.len()],
                    rows.as_slice(),
                    "{key}"
                );
            }
            scalar => assert_eq!(next, scalar, "{key}"),
        }
    }
}

#[test]
fn supported_predecessor_preserves_the_reviewed_rules_and_effect_descriptors() {
    let review: Value = serde_json::from_str(REVIEW).unwrap();
    let original = review["reviews"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["review_id"] == "CR-03")
        .unwrap();
    let one = sha(V1);
    assert_eq!(one, original["inputs"]["model.yaml"].as_str().unwrap());

    let v1: Value = serde_json::from_slice(V1).unwrap();
    let mut v2: Value = serde_json::from_slice(V2).unwrap();
    let active: Value = serde_json::from_slice(ACTIVE).unwrap();
    let releases: Value = serde_json::from_str(CATALOG).unwrap();
    let two = release(&releases, 2);
    let three = release(&releases, 3);
    let original_three = sha(INITIAL_V3);
    let prior = sha(PREPARATION_V3);
    let reconciliation = sha(RECONCILIATION_V3);
    let membership_base = sha(BEFORE_MEMBERSHIP_V3);
    let contact_base = sha(BEFORE_CONTACT_V3);
    let abort_base = sha(BEFORE_ABORT_APPLIED_V3);
    let party_gone_base = sha(BEFORE_PARTY_GONE_V3);
    let heard_base = sha(BEFORE_HEARD_V3);
    let calls_base = sha(BEFORE_LOST_CALLS_V3);
    assert_ne!(prior, three);
    assert_ne!(original_three, three);
    assert_ne!(one, two);
    assert_ne!(two, three);
    assert_eq!(
        sha(V2),
        two,
        "the frozen V2 source is the reviewed V2 release"
    );
    assert_eq!(sha(ACTIVE), MODEL_HASH);

    let catalog: Catalog = serde_json::from_str(CATALOG).unwrap();
    assert!(catalog.predecessors(1, &one).unwrap().is_empty());
    assert_eq!(catalog.predecessors(2, two).unwrap(), [(1, one.as_str())]);
    assert_eq!(
        catalog.predecessors(3, three).unwrap(),
        [
            (1, one.as_str()),
            (2, two),
            (3, original_three.as_str()),
            (3, prior.as_str()),
            (3, reconciliation.as_str()),
            (3, membership_base.as_str()),
            (3, contact_base.as_str()),
            (3, abort_base.as_str()),
            (3, party_gone_base.as_str()),
            (3, heard_base.as_str()),
            (3, calls_base.as_str()),
        ]
    );
    assert!(supports_native_handoff_recovery(1, &one));
    match MODEL_VERSION {
        3 => {
            assert_eq!(MODEL_HASH, three);
            assert_eq!(active["model_version"], json!(3));
            assert!(supports_native_handoff_recovery(2, two));
            assert!(supports_native_handoff_recovery(3, three));
            assert!(supports_native_handoff_recovery(3, &original_three));
            assert!(!supports_native_handoff_recovery(2, &original_three));
            assert!(catalog.predecessors(3, &original_three).is_err());
            let initial: Value = serde_json::from_slice(INITIAL_V3).unwrap();
            let preparation: Value = serde_json::from_slice(PREPARATION_V3).unwrap();
            assert_superset(&initial, &preparation, &BTreeSet::new());
            let before: Value = serde_json::from_slice(RECONCILIATION_V3).unwrap();
            assert_superset(&preparation, &before, &BTreeSet::new());
            let previous: Value = serde_json::from_slice(BEFORE_MEMBERSHIP_V3).unwrap();
            assert_superset(&before, &previous, &BTreeSet::new());
            let before_contact: Value = serde_json::from_slice(BEFORE_CONTACT_V3).unwrap();
            assert_superset(&previous, &before_contact, &BTreeSet::new());
            let before_abort: Value = serde_json::from_slice(BEFORE_ABORT_APPLIED_V3).unwrap();
            assert_superset(&before_contact, &before_abort, &BTreeSet::new());
            assert!(supports_native_handoff_recovery(3, &abort_base));
            assert!(!supports_native_handoff_recovery(2, &abort_base));
            assert!(catalog.predecessors(3, &abort_base).is_err());
            let before_party_gone: Value = serde_json::from_slice(BEFORE_PARTY_GONE_V3).unwrap();
            assert_superset(&before_abort, &before_party_gone, &BTreeSet::new());
            let before_heard: Value = serde_json::from_slice(BEFORE_HEARD_V3).unwrap();
            assert_superset(&before_party_gone, &before_heard, &BTreeSet::new());
            let before_calls: Value = serde_json::from_slice(BEFORE_LOST_CALLS_V3).unwrap();
            assert_superset(&before_heard, &before_calls, &BTreeSet::new());
            assert_superset(&before_calls, &active, &BTreeSet::new());
            assert!(supports_native_handoff_recovery(3, &heard_base));
            assert!(!supports_native_handoff_recovery(2, &heard_base));
            assert!(catalog.predecessors(3, &heard_base).is_err());
            assert!(supports_native_handoff_recovery(3, &party_gone_base));
            assert!(!supports_native_handoff_recovery(2, &party_gone_base));
            assert!(catalog.predecessors(3, &party_gone_base).is_err());
            assert!(supports_native_handoff_recovery(3, &calls_base));
            assert!(!supports_native_handoff_recovery(2, &calls_base));
            assert!(catalog.predecessors(3, &calls_base).is_err());
            assert!(supports_native_handoff_recovery(3, &contact_base));
            assert!(!supports_native_handoff_recovery(2, &contact_base));
            assert!(catalog.predecessors(3, &contact_base).is_err());
            assert!(supports_native_handoff_recovery(3, &membership_base));
            assert!(!supports_native_handoff_recovery(2, &membership_base));
            assert!(catalog.predecessors(3, &membership_base).is_err());
            assert!(supports_native_handoff_recovery(3, &reconciliation));
            assert!(!supports_native_handoff_recovery(2, &reconciliation));
            assert!(catalog.predecessors(3, &reconciliation).is_err());
            assert!(supports_native_handoff_recovery(3, &prior));
            assert!(!supports_native_handoff_recovery(2, &prior));
            assert!(catalog.predecessors(3, &prior).is_err());
        }
        version => panic!("review release {version} against its native recovery policy"),
    }
    // V3 only adds to V2, and V2 only adds the release number to V1.
    assert_superset(
        &v2,
        &active,
        &removable(&releases, active["model_version"].as_u64().unwrap()),
    );
    assert_eq!(
        v2.as_object_mut().unwrap().remove("model_version"),
        Some(json!(2))
    );
    assert_eq!(v2, v1, "a semantic change needs a new compatibility review");

    // Substituting a digest, version, or unknown combination cannot grant recovery.
    for (version, digest) in [
        (1, two),
        (2, one.as_str()),
        (3, two),
        (0, MODEL_HASH),
        (4, MODEL_HASH),
        (2, ""),
    ] {
        assert!(!supports_native_handoff_recovery(version, digest));
        assert!(catalog.predecessors(version, digest).is_err());
    }
}

#[test]
fn duplicate_or_unreviewed_recovery_edges_fail_the_build() {
    let original: Value = serde_json::from_str(CATALOG).unwrap();
    for (index, value) in [
        (0, vec![sha(INITIAL_V3)]),
        (2, vec![]),
        (2, vec![sha(INITIAL_V3)]),
        (2, vec![sha(INITIAL_V3), "0".repeat(64)]),
        (2, vec![sha(INITIAL_V3), sha(ACTIVE)]),
        (2, vec![sha(INITIAL_V3), sha(INITIAL_V3)]),
    ] {
        let mut forged = original.clone();
        forged["models"][index]["readable_original_sha256"] = json!(value);
        let policy: Catalog = serde_json::from_value(forged).unwrap();
        assert!(policy.predecessors(3, MODEL_HASH).is_err());
    }
    let v1 = &original["models"][0];
    let v2 = &original["models"][1];
    let reject = |mutated: Value| {
        let catalog: Catalog = serde_json::from_value(mutated).unwrap();
        assert!(catalog
            .predecessors(2, v2["sha256"].as_str().unwrap())
            .is_err());
    };
    for predecessors in [json!([0]), json!([2]), json!([3]), json!([1, 1])] {
        let mut mutated = original.clone();
        mutated["models"][1]["readable_predecessors"] = predecessors;
        reject(mutated);
    }
    let mut backward_reader = original.clone();
    backward_reader["models"][0]["readable_predecessors"] = json!([2]);
    reject(backward_reader);
    let mut wrong_digest = original.clone();
    wrong_digest["models"][1]["sha256"] = json!("a".repeat(64));
    reject(wrong_digest);
    let mut malformed_digest = original.clone();
    malformed_digest["models"][0]["sha256"] = json!("G".repeat(64));
    reject(malformed_digest);
    let mut reused_digest = original.clone();
    reused_digest["models"][0]["sha256"] = v2["sha256"].clone();
    reject(reused_digest);
    reject(json!({"models":[v1,v2,v2]}));
}

fn removing(chart: &Value, id: &str) -> Value {
    let mut chart = chart.clone();
    let rows = chart["transitions"].as_array_mut().unwrap();
    let before = rows.len();
    rows.retain(|row| row["id"] != id);
    assert_eq!(rows.len() + 1, before, "{id}");
    chart
}

fn superset_holds(old: &Value, new: &Value, catalog: &Value) -> bool {
    let list = removable(catalog, 3);
    std::panic::catch_unwind(|| assert_superset(old, new, &list)).is_ok()
}

#[test]
fn only_superseded_v2_rows_may_be_removed_later() {
    let v2: Value = serde_json::from_slice(V2).unwrap();
    let active: Value = serde_json::from_slice(ACTIVE).unwrap();
    let shipped: Value = serde_json::from_str(CATALOG).unwrap();
    // Release 3 reads V1 and V2 originals: no V2 row may go, listed or not.
    assert!(superset_holds(&v2, &active, &shipped));
    let listed = superseded();
    for id in &listed {
        assert!(
            !superset_holds(&v2, &removing(&active, id), &shipped),
            "{id}"
        );
    }
    // A later catalog entry that reads neither may drop the listed rows only.
    let mut later = shipped.clone();
    for row in later["models"].as_array_mut().unwrap() {
        if row["version"] == 3 {
            row["readable_predecessors"] = json!([]);
        }
    }
    let catalog = &later;
    for id in &listed {
        assert!(superset_holds(&v2, &removing(&active, id), catalog), "{id}");
    }
    // Every listed row at once, with the event only they consumed.
    let mut all = active.clone();
    for id in &listed {
        all = removing(&all, id);
    }
    all["events"]
        .as_object_mut()
        .unwrap()
        .remove("operation.cancel:possible-submission")
        .unwrap();
    assert!(superset_holds(&v2, &all, catalog));
    assert!(!superset_holds(&v2, &all, &shipped));
    // Any unlisted V2 row, or an event a kept row still uses, cannot go.
    let unlisted = v2["transitions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .filter(|id| !listed.contains(*id))
        .collect::<Vec<_>>();
    assert_eq!(unlisted.len() + listed.len(), 145);
    for id in unlisted {
        assert!(
            !superset_holds(&v2, &removing(&active, id), catalog),
            "{id}"
        );
    }
    let mut kept_event = removing(&active, "ORCH-OPERATION/cancel");
    kept_event["events"]
        .as_object_mut()
        .unwrap()
        .remove("operation.cancel")
        .unwrap();
    assert!(
        !superset_holds(&v2, &kept_event, catalog),
        "operation.cancel is still used"
    );
    // Changing a listed row in place is still a change.
    let mut edited = active.clone();
    edited["transitions"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["id"] == "ORCH-OPERATION/cancel")
        .unwrap()["guards"] = json!(["correlated"]);
    assert!(!superset_holds(&v2, &edited, catalog));
}
