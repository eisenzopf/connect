-- Fresh installations only. Session identifiers in dependent records are
-- scoped by the typed owner. There is no second mutable Session directory.
DROP TRIGGER freeze_session_terminal_fact;
DROP TRIGGER session_invitation_cancellation_binding;
DROP VIEW session_connected_presence;
DROP VIEW pending_session_invitations;
DROP VIEW session_terminal_event_snapshot;
DROP VIEW session_record_terminal_snapshot;
DROP TABLE session_participants;
DROP TABLE sessions;
DROP TABLE session_control;
DROP TABLE session_presence_capabilities;
DROP TABLE main_sessions;
DROP TABLE session_bindings;
DROP TABLE session_reconnect_boundaries;

-- Only record readiness still uses this Store cursor. Session appearance,
-- start and end facts share the durable journal sequence.
DROP VIEW session_lifecycle_hints;
DROP VIEW next_lifecycle_key;
CREATE VIEW next_lifecycle_key AS
 SELECT coalesce(max(fact_k), 0) + 1 AS next_k FROM record_ready_facts;
CREATE VIEW session_lifecycle_hints(sequence,kind,fact_id,conversation_id,session_id) AS
 SELECT fact_k,CAST('record_ready' AS TEXT),uuid,conversation_id,session_id FROM record_ready_facts;

DROP TABLE session_invitation_decisions;
DROP TABLE session_invitation_cancellations;
DROP TABLE session_invitation_gateway_targets;
DROP TABLE session_invitation_targets;
DROP TABLE session_invitation_sources;
DROP TABLE session_participant_facts;
DROP TABLE session_started_facts;
DROP TABLE session_terminal_facts;
DROP TABLE session_codec_targets;
DROP TABLE session_codec_batches;
DROP TABLE session_reconnect_policy;
PRAGMA user_version=155;
