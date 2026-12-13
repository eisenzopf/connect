-- connect-durable schema 1. Every table is named durable_* and has exactly one
-- writer module in this crate. No triggers, views or CHECK constraints: every
-- integrity and permission rule is enforced in Rust by that writer. Keys and
-- UNIQUE constraints name identity only.
CREATE TABLE durable_schema (
 version INTEGER PRIMARY KEY,
 applied_at INTEGER NOT NULL
);
-- operations.rs: results only. One row per logical operation: Accepted at
-- accept, Committing only immediately before an external attempt is sent,
-- then a final outcome (Succeeded, or Failed with a code such as
-- `interrupted` or `expired`), or Unknown when a restart found it committing.
-- Every update raises revision; recovery close-outs are conditional on it.
CREATE TABLE durable_operations (
 record_id INTEGER PRIMARY KEY,
 tenant_id TEXT NOT NULL,
 owner_id TEXT NOT NULL,
 operation_id TEXT NOT NULL,
 command_type TEXT NOT NULL,
 digest TEXT NOT NULL,
 conversation_id TEXT,
 session_id TEXT,
 intent_json TEXT,
 state TEXT NOT NULL,
 code TEXT,
 attempt INTEGER NOT NULL,
 revision INTEGER NOT NULL,
 owner_epoch TEXT NOT NULL,
 expires_at INTEGER,
 outcome_json TEXT,
 accepted_at INTEGER NOT NULL,
 finished_at INTEGER,
 UNIQUE(tenant_id, owner_id, operation_id)
);
CREATE INDEX durable_operations_open ON durable_operations(state) WHERE state IN ('accepted','committing','unknown');
-- journal.rs: append-only. AUTOINCREMENT keeps every sequence above every
-- earlier one, also after retention removes old rows.
CREATE TABLE durable_journal (
 sequence INTEGER PRIMARY KEY AUTOINCREMENT,
 id TEXT NOT NULL UNIQUE,
 recipient TEXT NOT NULL,
 conversation_id TEXT NOT NULL,
 kind TEXT NOT NULL,
 operation_record_id INTEGER,
 operation_id TEXT,
 recipient_participant_id TEXT,
 recipient_epoch INTEGER,
 resource_kind TEXT NOT NULL,
 resource_id TEXT NOT NULL,
 resource_revision INTEGER NOT NULL,
 source_kind TEXT NOT NULL,
 correlation_id TEXT NOT NULL,
 body_json TEXT,
 observed_at INTEGER NOT NULL
);
CREATE INDEX durable_journal_recipient ON durable_journal(recipient, sequence);
-- external_effects.rs: only attempts that leave the process (SIP, provider,
-- device signal). Begun before the request is sent, settled once.
CREATE TABLE durable_external_effects (
 id TEXT PRIMARY KEY,
 operation_record_id INTEGER NOT NULL,
 provider TEXT NOT NULL,
 idempotency_key TEXT NOT NULL,
 state TEXT NOT NULL,
 owner_epoch TEXT NOT NULL,
 provider_ref TEXT,
 observation_json TEXT,
 created_at INTEGER NOT NULL,
 settled_at INTEGER,
 UNIQUE(provider, idempotency_key)
);
CREATE INDEX durable_external_effects_open ON durable_external_effects(state) WHERE state IN ('submitting','unknown');
-- call_records.rs: written at answer and at end.
CREATE TABLE durable_call_records (
 call_id TEXT PRIMARY KEY,
 tenant_id TEXT NOT NULL,
 conversation_id TEXT NOT NULL,
 session_id TEXT,
 operation_record_id INTEGER,
 direction TEXT NOT NULL,
 from_uri TEXT NOT NULL,
 to_uri TEXT NOT NULL,
 answered_at INTEGER NOT NULL,
 ended_at INTEGER,
 end_reason TEXT
);
