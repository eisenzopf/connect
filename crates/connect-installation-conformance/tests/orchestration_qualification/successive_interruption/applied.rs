//! Independent, read-only witnesses for the committed effect and the still-unprojected roles.
use super::*;
use journal::{Journal, ATTEMPT, CONTROL};
use sha2::{Digest, Sha256};

pub(super) fn assert_original(database: &Path, original: &str, state: &str, revision: u64) {
    let snapshot = Journal::read(database);
    let rows = snapshot.successor(original);
    let latest = rows.last().unwrap();
    assert_eq!(latest.revision, revision);
    assert_eq!(latest.body["progress"]["state"], state);
    assert!(latest.body["progress"]["result"].is_null());
    match state {
        "preparing" => assert!(latest.body["step"]["applied"].is_object()),
        "unknown" => assert!(latest.body["change"]["settle"].is_object()),
        _ => panic!("unexpected recorded-cut state"),
    }
}

pub(super) fn projection(database: &Path, from: &str, to: &str) -> Value {
    let snapshot = Journal::read(database);
    let view = snapshot.roster();
    let first = view.completed(setup::FIRST.handoff);
    let second = view.completed(setup::SUCCESSOR.handoff);
    assert_eq!(first, 1, "expected H1's committed Session handoff");
    assert_eq!(second, 0, "second handoff emitted a completed projection");
    json!({"topology_revision":view.revision,"outgoing":view.appearance(from),
        "incoming":view.appearance(to),"first_completed_handoff_events":first,
        "completed_handoff_events":second})
}

/// Match the public causal observation to the same physical attempt, effect, original
/// and prior boot by independent SQLite access. The observation contains no new authority.
pub(super) fn custody(database: &Path, data: &Value, effect_id: &str) -> Value {
    let snapshot = Journal::read(database);
    let version = connect_store::SCHEMA_VERSION;
    let original = data["second_original"].as_str().unwrap();
    let rows = snapshot.successor(original);
    let [admit, reserve, begin, applied, recovery @ ..] = rows.as_slice() else {
        panic!("missing physical handoff custody");
    };
    // Exactly one reservation, one spent submission and one confirmed observation.
    // Only recovery of this same original may follow the physical receipt.
    assert!(
        recovery.is_empty()
            || (recovery.len() == 1
                && recovery[0].kind == CONTROL
                && recovery[0].body["change"]["settle"].is_object()
                && recovery[0].body["progress"]["state"] == "unknown")
    );
    let binding = &reserve.body["step"]["reserve"];
    let attempt = binding["attempt"].as_str().unwrap();
    assert!(!attempt.is_empty());
    assert_eq!(binding["runtime"], data["prior_runtime"]);
    assert_eq!(admit.body["change"]["admit"]["runtime"], binding["runtime"]);
    assert_eq!(binding["effect"], effect_id);
    assert_eq!(admit.body["progress"]["conversation"], data["room"]);
    assert_eq!(
        admit.body["change"]["admit"]["expected"],
        data["input_revision"]
    );
    let plan = binding["plan"].as_str().unwrap();
    assert_eq!(
        binding["hash"],
        hex::encode(Sha256::digest(plan.as_bytes()))
    );
    for step in [reserve, begin, applied] {
        assert_eq!(step.kind, ATTEMPT);
        assert_eq!(step.body["attempt"], attempt);
        assert_eq!(step.body["effect"], effect_id);
        assert_eq!(step.body["progress"]["state"], "preparing");
    }
    assert_eq!(begin.body["step"], "begin");
    assert!(binding["until"].as_i64().unwrap() > begin.body["at"].as_i64().unwrap());
    let confirmed = &applied.body["step"]["applied"];
    let physical = confirmed["observation"].as_str().unwrap();
    let public = confirmed["public"].as_str().unwrap();
    let observation_id = &applied.name;
    let digest = hex::encode(Sha256::digest(public.as_bytes()));
    let observation: Value = serde_json::from_str(physical).unwrap();
    let fact: Value = serde_json::from_str(public).unwrap();
    let count = rows
        .iter()
        .filter(|f| f.body["step"].get("applied").is_some())
        .count();
    assert_eq!(count, 1);
    let role = &observation["participant_handoff"];
    assert_eq!(observation["operation_id"], original);
    assert_eq!(role["operation_id"], original);
    assert_eq!(role["correlation_id"], original);
    assert_eq!(role["session"], SID);
    assert_eq!(role["outgoing"], data["from"]);
    assert_eq!(role["incoming"], data["to"]);
    assert_eq!(role["admitted"], data["runtime_connections"][1]);
    assert_eq!(role["retained"], data["runtime_connections"][2]);
    assert_eq!(fact["operation_id"], setup::SUCCESSOR.handoff);
    assert_eq!(fact["native_handoff_applied"], true);
    assert_eq!(fact["source_participant"], role["outgoing"]);
    assert_eq!(fact["target_participant"], role["incoming"]);
    assert_eq!(fact["outgoing_epoch"], role["outgoing_epoch"]);
    assert_eq!(fact["incoming_epoch"], role["incoming_epoch"]);
    let prior = &data["precut_projection"];
    assert_eq!(fact["outgoing_epoch"], prior["outgoing"]["epoch"]);
    assert_eq!(fact["incoming_epoch"], prior["incoming"]["epoch"]);
    assert_eq!(prior["topology_revision"], data["input_revision"]);
    assert_eq!(prior["outgoing"]["role"], "participant");
    assert_eq!(role["outgoing_role"], "observer");
    assert_eq!(fact["outgoing_role"], role["outgoing_role"]);
    assert_eq!(fact["incoming_role"], role["incoming_role"]);
    assert_eq!(fact["participant_revision"], role["revision"]);
    assert_eq!(fact["audience_revision"], observation["audience_revision"]);
    json!({"store_schema_version":version,"attempt_id":attempt,"effect_id":effect_id,"observation_id":observation_id,
        "observation_digest":digest,"physical_receipt_sha256":hex::encode(Sha256::digest(physical.as_bytes())),
        "source":"native-handoff","observation_count":count,"fact":fact})
}
