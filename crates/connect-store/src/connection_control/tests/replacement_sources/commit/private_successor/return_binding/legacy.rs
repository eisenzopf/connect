//! Historical SQL counter-test only. Project the signed native consultation and
//! ordered replacement facts into the columns migration 117 reads. This private
//! database never opens Store or reinstates a legacy table in a live runtime.
use crate::changed_rows::Changed as _;
use crate::provisioning::canonical_json;
use rusqlite::{params, Connection};
use serde_json::Value;

const PROJECTION: &str = r#"
CREATE TABLE consultation(record_id, selection, partner, primary_id, audience);
CREATE TABLE moves(record_id TEXT PRIMARY KEY, lineage TEXT NOT NULL);
CREATE TABLE request(primary_id);
CREATE VIEW generations AS SELECT record_id, lineage,
 json_extract(lineage,'$.predecessor_record_id') AS prior_id,
 json_extract(lineage,'$.predecessor') AS prior,
 json_extract(lineage,'$.target') AS target FROM moves;

CREATE VIEW native_consultation_attempts AS SELECT record_id AS operation_record_id,
 'consult' AS effect_id, 1 AS started, '{}' AS applied_json, 'epoch' AS runtime_epoch,
 selection AS selection_json FROM consultation;
CREATE VIEW consultation_candidate_bindings AS SELECT record_id AS operation_record_id,
 'epoch' AS runtime_epoch, audience AS audience_json, primary_id AS primary_connection_id,
 'native' AS candidate_kind, partner AS connection_id FROM consultation;
CREATE VIEW credentials AS SELECT 'actor' AS id, 'owner' AS identity_id, 0 AS revoked;
CREATE VIEW operations AS SELECT 'return' AS record_id, 'accepted' AS state, 'digest' AS digest,
 'session.consult.return' AS command_type, 'owner' AS owner_id, primary_id AS connection_id,
 'room' AS conversation_id, 'session' AS session_id, NULL AS result_json FROM request
 UNION ALL SELECT record_id, 'completed', NULL, NULL, NULL, json_extract(prior,'$.connection_id'),
 'room', 'session', '{"activation_state":"ready"}' FROM generations;
CREATE VIEW operation_effects AS SELECT 'consult' AS id, record_id AS operation_record_id,
 'confirmed' AS state, NULL AS provider, 1 AS attempt, 1 AS submission_generation FROM consultation
 UNION ALL SELECT record_id, record_id, 'confirmed', 'native-replacement-commit', 1, 1 FROM moves
 UNION ALL SELECT prior_id, prior_id, 'confirmed', NULL, 1, 1 FROM generations
 WHERE prior_id NOT IN (SELECT record_id FROM moves);

CREATE VIEW native_replacements AS SELECT record_id AS operation_record_id, 'epoch' AS runtime_epoch,
 json_extract(target,'$.generation') AS generation,
 json_extract(target,'$.connection_id') AS candidate_connection_id,
 json_extract(target,'$.runtime_connection_id') AS candidate_runtime_id,
 json_object('source_generation',json_extract(prior,'$.generation'),
  'expected_preparation',json_object('source',json_extract(prior,'$.runtime_connection_id')),
  'target_device_kind',json_extract(target,'$.device_kind'),
  'target_device_platform',json_extract(target,'$.device_platform')) AS plan_json FROM generations;
CREATE VIEW native_replacement_steps AS SELECT record_id AS operation_record_id,
 'commit' AS phase, 1 AS started, record_id AS effect_id, record_id AS attempt_id,
 json_object('projection',json_object('private_successor',json(lineage)),
  'movement',json_object('candidate',json_extract(target,'$.runtime_connection_id'),
   'generation',json_extract(target,'$.generation'))) AS observation_json FROM generations;
CREATE VIEW native_replacement_lifetimes AS SELECT record_id AS operation_record_id,
 'epoch' AS attempt_runtime, record_id AS attempt_id, record_id AS effect_id,
 json_extract(target,'$.generation') AS generation, json_extract(target,'$.credential_id') AS credential_id,
 json_extract(target,'$.key_id') AS key_id, json_extract(target,'$.device_id') AS device_id,
 json_extract(target,'$.endpoint_id') AS endpoint_id, json_extract(target,'$.participant_id') AS participant_id,
 json_extract(target,'$.membership_epoch') AS membership_epoch,
 json_extract(target,'$.physical_expires_at') AS source_expires_at FROM generations;
CREATE VIEW native_admission_sources AS SELECT prior_id AS operation_record_id,
 prior_id AS effect_id, 'completed' AS state, 'epoch' AS attempt_runtime,
 json_extract(prior,'$.connection_id') AS connection_id, json_extract(prior,'$.generation') AS generation
 FROM generations;
CREATE VIEW native_connection_lifetimes AS SELECT operation_record_id, connection_id,
 attempt_runtime AS runtime_epoch, generation FROM native_admission_sources;
CREATE VIEW connection_offers AS SELECT json_extract(prior,'$.connection_id') AS connection_id,
 json_extract(prior,'$.runtime_connection_id') AS runtime_connection_id FROM generations;

-- SQLite resolves both branches. No SIP rows participate in this native proof.
CREATE TABLE initial_telephone_operations(operation_record_id, parent_kind, parent_record_id,
 attempt_runtime, signaling_started, runtime_connection_id, sip_call_id);
CREATE TABLE initial_telephone_answers(operation_record_id, accepted, acceptance_kind,
 acceptance_record_id, connected_at, connected_json);
CREATE TABLE initial_telephone_private_acceptances(operation_record_id, consultation_record_id,
 endpoint_id, endpoint_revision, endpoint_credential_id, participant_id, membership_epoch);
CREATE TABLE native_consultation_returns(operation_record_id, consultation_record_id,
 credential_id, runtime_epoch, original_digest, context_selection_json, audience_json);
-- Migration 117 drops and replaces the prior trigger.
CREATE TRIGGER native_return_binding BEFORE INSERT ON native_consultation_returns
 BEGIN SELECT RAISE(ABORT,'missing migration 117'); END;
"#;

#[allow(clippy::too_many_arguments)]
pub(super) fn probe(
    original: &str,
    parent: &str,
    candidate: &str,
    audience: &str,
    captures: &[Value],
    selection: &Value,
    requested_audience: &str,
    requested_parent: &str,
    requested_primary: &str,
    accepted: bool,
) {
    let mut db = Connection::open_in_memory().unwrap();
    db.execute_batch(PROJECTION).unwrap();
    db.execute_batch(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/migrations/117_private_successor_return_binding.sql"
    )))
    .unwrap();

    let mut expected: Value = serde_json::from_str(original).unwrap();
    let slots = expected["private"].as_array_mut().unwrap();
    assert_eq!(slots.len(), 2);
    let partner = slots
        .iter()
        .position(|s| s["connection_id"] == candidate)
        .unwrap();
    let primary = &mut slots[1 - partner];
    let original_id = primary["connection_id"].as_str().unwrap();
    assert_ne!(original_id, candidate);
    db.execute(
        "INSERT INTO consultation VALUES (?1,?2,?3,?4,?5)",
        params![parent, original, candidate, original_id, audience],
    )
    .changed();
    for (index, capture) in captures.iter().enumerate() {
        // Only a subsequent capture names the preceding move's operation.
        let record = captures
            .get(index + 1)
            .map(|next| next["predecessor_record_id"].as_str().unwrap())
            .unwrap_or("last-move");
        db.execute(
            "INSERT INTO moves VALUES (?1,?2)",
            params![record, canonical_json(capture).unwrap()],
        )
        .changed();
    }
    let projected: i64 = db
        .query_row(
            "SELECT count(*) FROM native_private_replacement_captures WHERE consultation_record_id=?1",
            [parent],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(projected as usize, captures.len());
    let target = &captures.last().unwrap()["target"];
    *primary = target.clone();
    let mut attempt = |record: &str, context: &Value, viewers: &str, source: &str| {
        let tx = db.transaction().unwrap();
        tx.execute("INSERT INTO request VALUES (?1)", [source])
            .changed();
        let outcome = tx.execute(
            "INSERT INTO native_consultation_returns VALUES ('return',?1,'actor','epoch','digest',?2,?3)",
            params![record, canonical_json(context).unwrap(), viewers],
        );
        tx.rollback().unwrap();
        outcome
    };
    if !accepted {
        // A broken projection must never pass a negative probe by rejecting all rows.
        assert_eq!(
            attempt(
                parent,
                &expected,
                audience,
                target["connection_id"].as_str().unwrap()
            )
            .unwrap(),
            1
        );
    }
    let result = attempt(
        requested_parent,
        selection,
        requested_audience,
        requested_primary,
    );
    if accepted {
        assert_eq!(result.unwrap(), 1);
    } else {
        match result.unwrap_err() {
            rusqlite::Error::SqliteFailure(code, Some(message)) => {
                assert_eq!(code.code, rusqlite::ErrorCode::ConstraintViolation);
                assert_eq!(message, "return context has no original typed application");
            }
            error => panic!("unexpected failure before return binding: {error}"),
        }
    }
}
