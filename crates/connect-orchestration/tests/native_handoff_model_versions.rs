//! Release provenance, directional policy, and the unchanged rules that make
//! the V1 native handoff observation readable under model V2.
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
const ACTIVE: &[u8] = include_bytes!("../../../orchestration/connect.yaml");
const REVIEW: &str =
    include_str!("../../../docs/developer/orchestration-readiness/design-reviews.json");

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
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
    let mut active: Value = serde_json::from_slice(ACTIVE).unwrap();
    let releases: Value = serde_json::from_str(CATALOG).unwrap();
    let two = releases["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["version"] == 2)
        .unwrap()["sha256"]
        .as_str()
        .unwrap();
    assert_ne!(one, two);
    assert_eq!(sha(ACTIVE), MODEL_HASH);

    let catalog: Catalog = serde_json::from_str(CATALOG).unwrap();
    assert!(catalog.predecessors(1, &one).unwrap().is_empty());
    assert_eq!(catalog.predecessors(2, two).unwrap(), [(1, one.as_str())]);
    assert!(supports_native_handoff_recovery(1, &one));
    match MODEL_VERSION {
        1 => {
            assert_eq!(MODEL_HASH, one);
            assert!(!supports_native_handoff_recovery(2, two));
        }
        2 => {
            assert_eq!(MODEL_HASH, two);
            assert_eq!(
                active.as_object_mut().unwrap().remove("model_version"),
                Some(json!(2))
            );
            assert!(supports_native_handoff_recovery(2, two));
        }
        version => panic!("review release {version} against its native recovery policy"),
    }
    assert_eq!(
        active, v1,
        "a semantic change needs a new compatibility review"
    );

    // Substituting a digest, version, or unknown combination cannot grant recovery.
    for (version, digest) in [
        (1, two),
        (2, one.as_str()),
        (0, MODEL_HASH),
        (3, MODEL_HASH),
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
