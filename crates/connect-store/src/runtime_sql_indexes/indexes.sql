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
CREATE INDEX IF NOT EXISTS unreserved_session_handoffs
    ON operations(record_id)
    WHERE command_type='session.handoff' AND ledger_version=1 AND state='accepted'
      AND worker_generation=0 AND lease_owner IS NULL AND cancel_requested=0 AND tombstoned=0;
CREATE INDEX IF NOT EXISTS pending_transition_recovery
    ON operations(created_at, record_id)
    WHERE ledger_version=1 AND state NOT IN ('completed','cancelled','failed','unknown');
CREATE INDEX IF NOT EXISTS pending_record_finalization
    ON session_record_intents(session_id, uuid)
    WHERE state='pending';
CREATE INDEX IF NOT EXISTS idle_conversation_start
    ON conversations(conversation_k, id, opened_at, idle_close_secs)
    WHERE policy='ephemeral' AND closed=0 AND idle_close_secs IS NOT NULL;
CREATE INDEX IF NOT EXISTS idle_open_voice
    ON voice_calls(conversation_id)
    WHERE state NOT IN ('ended','cancelled','failed','forbidden');
CREATE INDEX IF NOT EXISTS idle_open_sip
    ON sip_legs(conversation_id)
    WHERE state NOT IN ('ended','cancelled','failed','forbidden');
CREATE INDEX IF NOT EXISTS pending_retention_order
    ON record_retention_jobs(cutoff, uuid)
    WHERE state='pending';
CREATE INDEX IF NOT EXISTS idle_open_sessions
    ON sessions(conversation_id)
    WHERE state NOT IN ('ended','rejected','cancelled','failed');
CREATE INDEX IF NOT EXISTS idle_open_operations
    ON operations(conversation_id)
    WHERE ledger_version=1 AND state NOT IN ('completed','cancelled','failed');

-- Recipient- and conversation-bounded resync after physical release or restart.
CREATE INDEX IF NOT EXISTS journal_session_observations
    ON journal(conversation_id,recipient,recipient_epoch,sequence)
    WHERE kind IN ('connection_ready','connection_retired') AND operation_record_id IS NULL;
