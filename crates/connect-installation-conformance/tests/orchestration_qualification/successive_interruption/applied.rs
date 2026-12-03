//! Independent, read-only witnesses for the committed effect and the still-unprojected roles.
use super::*;
use rusqlite::{params, Connection, OpenFlags};
use sha2::{Digest, Sha256};

fn reader(database: &Path) -> Connection {
    Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

pub(super) fn assert_original(database: &Path, original: &str, state: &str, revision: u64) {
    let row: (String, u64, bool) = reader(database)
        .query_row(
            "SELECT state,revision,result_json IS NULL FROM operations WHERE record_id=?1",
            [original],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(row, (state.into(), revision, true));
}

pub(super) fn projection(database: &Path, from: &str, to: &str) -> Value {
    let db = reader(database);
    let role = |id: &str| {
        db.query_row(
            "SELECT role, membership_epoch FROM session_participants
             WHERE session_id=?1 AND participant_id=?2 ORDER BY membership_epoch DESC LIMIT 1",
            params![SID, id],
            |r| Ok(json!({"role":r.get::<_,String>(0)?, "epoch":r.get::<_,u64>(1)?})),
        )
        .unwrap()
    };
    let revision: u64 = db
        .query_row(
            "SELECT topology_revision FROM sessions WHERE id=?1",
            [SID],
            |r| r.get(0),
        )
        .unwrap();
    let completed = |logical_operation: &str| -> u64 {
        db.query_row(
            "SELECT COUNT(*) FROM journal WHERE kind='session_control'
         AND json_extract(data_json,'$.action')='session.handoff'
         AND json_extract(data_json,'$.source_id')=?1
         AND json_extract(data_json,'$.operation_id')=?2",
            params![SID, logical_operation],
            |r| r.get(0),
        )
        .unwrap()
    };
    let first = completed(setup::FIRST.handoff);
    let second = completed(setup::SUCCESSOR.handoff);
    assert_eq!(
        first, 1,
        "the same projection query must find H1's completed owner event"
    );
    assert_eq!(second, 0, "second handoff emitted a completed projection");
    json!({"topology_revision":revision,"outgoing":role(from),"incoming":role(to),"first_completed_handoff_events":first,"completed_handoff_events":second})
}

/// Match the public causal observation to the same physical attempt, effect, original
/// and prior boot by independent SQLite access. The observation contains no new authority.
pub(super) fn custody(database: &Path, data: &Value, effect_id: &str) -> Value {
    let db = reader(database);
    let version: u32 = db
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, connect_store::SCHEMA_VERSION);
    let original = data["second_original"].as_str().unwrap();
    let (attempt, applied, observation_id, digest, fact): (String, String, String, String, String) =
        db.query_row(
            "SELECT n.attempt_id,n.applied_json,b.id,b.digest,b.data_json FROM native_handoffs n
             JOIN operation_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id
             JOIN operation_observations b ON b.operation_record_id=n.operation_record_id
                 AND b.source='native-handoff' AND b.source_event_id=n.attempt_id
             WHERE n.operation_record_id=?1 AND n.effect_id=?2 AND n.runtime_epoch=?3 AND n.started=1
                 AND e.state='confirmed' AND e.attempt=1 AND e.submission_generation=1",
            params![original, effect_id, data["prior_runtime"].as_str().unwrap()],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))
        ).expect("missing committed native observation for this exact physical attempt");
    let count: u64 = db.query_row(
        "SELECT COUNT(*) FROM operation_observations WHERE operation_record_id=?1 AND source='native-handoff'",
        [original], |r| r.get(0)
    ).unwrap();
    assert_eq!(count, 1);
    assert_eq!(
        hex::encode(Sha256::digest(fact.as_bytes())),
        digest,
        "public observation digest must match the stored canonical bytes"
    );
    let observation: Value = serde_json::from_str(&applied).unwrap();
    let fact: Value = serde_json::from_str(&fact).unwrap();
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
        "observation_digest":digest,"physical_receipt_sha256":hex::encode(Sha256::digest(applied.as_bytes())),
        "source":"native-handoff","observation_count":count,"fact":fact})
}
