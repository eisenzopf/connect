-- connect-durable schema 1 (v2 design, replaced in place before any
-- production writer existed). Every table is named durable_* and has exactly
-- one writer module in this crate. No triggers, views, CHECK constraints or
-- foreign-key enforcement: every rule is a Rust check in that writer.
--
-- Write-rate rules: INTEGER keys assigned densely by the single writer from an
-- in-memory counter (no AUTOINCREMENT, no UUID index); fixed vocabularies are
-- INTEGER codes defined in Rust (src/codes.rs); repeated client strings live
-- in small dictionaries; no inline JSON in hot tables.
CREATE TABLE durable_schema (
 version INTEGER PRIMARY KEY,
 applied_at INTEGER NOT NULL
);

-- dictionaries.rs. Client-supplied text, interned once. The writer's map
-- holds only pinned (live) entries; a miss is one read on the UNIQUE column.
CREATE TABLE durable_tenants (
 tenant_k INTEGER PRIMARY KEY,
 tenant_id TEXT NOT NULL UNIQUE
);
CREATE TABLE durable_principals (
 principal_k INTEGER PRIMARY KEY,
 tenant_k INTEGER NOT NULL,
 principal_id TEXT NOT NULL,
 UNIQUE(tenant_k, principal_id)
);
-- Server-issued: the external ID is the encoded key, so there is no text
-- column, no UNIQUE index and no in-memory map.
CREATE TABLE durable_sessions (
 session_k INTEGER PRIMARY KEY,
 conversation_k INTEGER NOT NULL
);

-- membership.rs. A conversation is server-issued (external ID = encoded
-- key). revision is raised by every membership or invitation write; each
-- write names the base revision it was decided on and a stale one is
-- refused. The writer keeps live conversations' revisions in memory.
CREATE TABLE durable_conversations (
 conversation_k INTEGER PRIMARY KEY,
 tenant_k INTEGER NOT NULL,
 revision INTEGER NOT NULL
);
CREATE TABLE durable_members (
 conversation_k INTEGER NOT NULL,
 principal_k INTEGER NOT NULL,
 role INTEGER NOT NULL,
 epoch INTEGER NOT NULL,
 active INTEGER NOT NULL,
 PRIMARY KEY(conversation_k, principal_k)
) WITHOUT ROWID;
-- Expiry is computed from expires_at and never written.
CREATE TABLE durable_invitations (
 invite_k INTEGER PRIMARY KEY,
 conversation_k INTEGER NOT NULL,
 principal_k INTEGER NOT NULL,
 role INTEGER NOT NULL,
 expires_at INTEGER NOT NULL,
 state INTEGER NOT NULL
);
-- The load snapshot reads one conversation's pending invitations.
CREATE INDEX durable_invitations_conversation ON durable_invitations(conversation_k);

-- operations.rs: one row per logical operation. Accepted, Committing only
-- immediately before an external attempt is sent, then final. Every update
-- raises revision; recovery close-outs are conditional on it.
CREATE TABLE durable_operations (
 op_k INTEGER PRIMARY KEY,
 tenant_k INTEGER NOT NULL,
 owner_k INTEGER NOT NULL,
 operation_id BLOB NOT NULL,
 command INTEGER NOT NULL,
 digest BLOB NOT NULL,
 session_k INTEGER,
 state INTEGER NOT NULL,
 code INTEGER,
 revision INTEGER NOT NULL,
 owner_epoch INTEGER NOT NULL,
 terminal_reserve INTEGER,
 expires_at INTEGER,
 accepted_at INTEGER NOT NULL,
 finished_at INTEGER,
 UNIQUE(owner_k, operation_id)
);
-- Accepted (1), Committing (2), Unknown (6): start-up recovery reads only these.
CREATE INDEX durable_operations_open ON durable_operations(state) WHERE state IN (1,2,6);
-- Written in the finish transaction only when the outcome has a payload.
CREATE TABLE durable_operation_outcomes (
 op_k INTEGER PRIMARY KEY,
 outcome BLOB NOT NULL
);
-- One row (ledger = 1), written only by purge: the cumulative count of purged
-- rows and the highest key assigned at that purge. Live count =
-- max(max(op_k), high_op_k) - removed_total, O(1) at open.
CREATE TABLE durable_operation_purges (
 ledger INTEGER PRIMARY KEY,
 high_op_k INTEGER NOT NULL,
 removed_total INTEGER NOT NULL,
 purged_at INTEGER NOT NULL
);

-- journal.rs: the event once, then one narrow delivery row per recipient.
-- delivery_total is the cumulative delivery count through this event.
CREATE TABLE durable_journal_events (
 seq INTEGER PRIMARY KEY,
 conversation_k INTEGER NOT NULL,
 kind INTEGER NOT NULL,
 op_k INTEGER,
 resource_kind INTEGER NOT NULL,
 resource_k INTEGER NOT NULL,
 resource_revision INTEGER NOT NULL,
 source_kind INTEGER NOT NULL,
 correlation BLOB NOT NULL,
 body BLOB,
 observed_at INTEGER NOT NULL,
 delivery_total INTEGER NOT NULL
);
CREATE TABLE durable_journal_deliveries (
 recipient_k INTEGER NOT NULL,
 seq INTEGER NOT NULL,
 recipient_epoch INTEGER NOT NULL,
 PRIMARY KEY(recipient_k, seq)
) WITHOUT ROWID;
-- One row (ledger = 1), written only by retention: everything at or below
-- through_seq is gone; through_total is the delivery_total of that event. A
-- retention in progress records its target and the deliveries already
-- removed above through_seq, so the counters stay exact between batches.
CREATE TABLE durable_journal_retention (
 ledger INTEGER PRIMARY KEY,
 through_seq INTEGER NOT NULL,
 through_total INTEGER NOT NULL,
 pending_through INTEGER,
 pending_removed INTEGER NOT NULL,
 sweep_cursor INTEGER
);

-- external_effects.rs: attempts that leave the process. Written as
-- Submitting (1) and committed before the send; settled once.
CREATE TABLE durable_external_effects (
 effect_k INTEGER PRIMARY KEY,
 op_k INTEGER NOT NULL,
 provider INTEGER NOT NULL,
 idempotency_key BLOB NOT NULL,
 state INTEGER NOT NULL,
 owner_epoch INTEGER NOT NULL,
 provider_ref TEXT,
 created_at INTEGER NOT NULL,
 settled_at INTEGER,
 UNIQUE(provider, idempotency_key)
);
-- Submitting (1), Unknown (4).
CREATE INDEX durable_external_effects_open ON durable_external_effects(state) WHERE state IN (1,4);

-- call_records.rs: append-only. call_id is the SIP Call-ID as plain text,
-- with no index: legs are addressed by call_k.
CREATE TABLE durable_call_answers (
 call_k INTEGER PRIMARY KEY,
 call_id TEXT NOT NULL,
 tenant_k INTEGER NOT NULL,
 conversation_k INTEGER NOT NULL,
 session_k INTEGER,
 op_k INTEGER,
 parent_call_k INTEGER,
 direction INTEGER NOT NULL,
 from_uri TEXT NOT NULL,
 to_uri TEXT NOT NULL,
 answered_at INTEGER NOT NULL
);
-- A single INTEGER PRIMARY KEY is already the clustered key of a rowid
-- table, so WITHOUT ROWID would add nothing here.
CREATE TABLE durable_call_ends (
 call_k INTEGER PRIMARY KEY,
 ended_at INTEGER NOT NULL,
 end_reason INTEGER NOT NULL
);
