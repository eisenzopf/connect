CREATE INDEX IF NOT EXISTS connections_session_runtime_state
    ON connections(session_id, observed_runtime_id, state, id, generation);
CREATE INDEX IF NOT EXISTS journal_causal_record
    ON journal(operation_record_id, recipient) WHERE operation_record_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS journal_causal_decision
    ON journal(json_extract(data_json,'$.decision_record_id'), recipient)
    WHERE json_extract(data_json,'$.decision_record_id') IS NOT NULL;
CREATE INDEX IF NOT EXISTS journal_causal_operation
    ON journal(json_extract(data_json,'$.operation_id'), recipient)
    WHERE json_extract(data_json,'$.operation_id') IS NOT NULL;
CREATE INDEX IF NOT EXISTS observations_causal_record
    ON operation_observations(operation_record_id, observed_at, id)
    WHERE source<>'native-session-owner-admission';
CREATE INDEX IF NOT EXISTS operation_effects_original_id
    ON operation_effects(operation_record_id, id);
