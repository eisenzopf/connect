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

const CATALOG: &str = include_str!("../../../orchestration/native-handoff-recovery.json");
const V1: &[u8] = include_bytes!("../../../orchestration/history/v1.yaml");
const V2: &[u8] = include_bytes!("../../../orchestration/history/v2.yaml");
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

/// Every element of `old` is present unchanged in `new`. Regions keep their
/// initial state and scope and their states as a prefix; transitions keep
/// their order as a prefix. New rows, events, guards, effects, facts, states
/// and regions are additions only, so no recorded predecessor rule changes.
fn assert_superset(old: &Value, new: &Value) {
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
                    assert_eq!(&next[name], entry, "{key}.{name} changed");
                }
            }
            Value::Array(rows) => {
                assert_eq!(&next.as_array().unwrap()[..rows.len()], rows.as_slice(), "{key}");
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
    assert_ne!(one, two);
    assert_ne!(two, three);
    assert_eq!(sha(V2), two, "the frozen V2 source is the reviewed V2 release");
    assert_eq!(sha(ACTIVE), MODEL_HASH);

    let catalog: Catalog = serde_json::from_str(CATALOG).unwrap();
    assert!(catalog.predecessors(1, &one).unwrap().is_empty());
    assert_eq!(catalog.predecessors(2, two).unwrap(), [(1, one.as_str())]);
    assert_eq!(
        catalog.predecessors(3, three).unwrap(),
        [(1, one.as_str()), (2, two)]
    );
    assert!(supports_native_handoff_recovery(1, &one));
    match MODEL_VERSION {
        3 => {
            assert_eq!(MODEL_HASH, three);
            assert_eq!(active["model_version"], json!(3));
            assert!(supports_native_handoff_recovery(2, two));
            assert!(supports_native_handoff_recovery(3, three));
        }
        version => panic!("review release {version} against its native recovery policy"),
    }
    // V3 only adds to V2, and V2 only adds the release number to V1.
    assert_superset(&v2, &active);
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
