-- connect-durable schema 1 (v3 design, replaced in place before any
-- production writer existed). Every table is named durable_* and has exactly
-- one writer module in this crate. No triggers, views, CHECK constraints or
-- foreign-key enforcement: every rule is a Rust check in that writer.
--
-- Write-rate rules: INTEGER keys, never looked up from a string on the write
-- path (provisioning writes tenant_k and principal_k; the runtime assigns
-- conversation_k, session_k and call_k from reserved blocks; the writer
-- assigns op_k, effect_k, seq and invite_k densely); no AUTOINCREMENT and no
-- UUID index; fixed vocabularies are INTEGER codes defined in Rust
-- (src/codes.rs); no inline JSON in hot tables.
CREATE TABLE durable_schema (
 version INTEGER PRIMARY KEY,
 applied_at INTEGER NOT NULL
);

-- blocks.rs. One row per reserved block of 2^20 runtime keys.
CREATE TABLE durable_key_blocks (
 kind INTEGER NOT NULL,
 block INTEGER NOT NULL,
 reserved_at INTEGER NOT NULL,
 PRIMARY KEY(kind,block)
) WITHOUT ROWID;

-- provisioning.rs. Written when a tenant or identity is provisioned, never
-- per call; the UNIQUE text index serves provisioning only.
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
-- membership.rs. Sessions and conversations are keyed by runtime keys; the
-- external ID is the encoded key, so there is no text column or index.
CREATE TABLE durable_sessions (
 session_k INTEGER PRIMARY KEY,
 conversation_k INTEGER NOT NULL
);
-- A conversation is keyed by a runtime key (external ID = encoded key). revision is raised by every membership or invitation write; each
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

-- operations.rs: one row per logical operation. The UNIQUE index is the
-- idempotency backstop behind the owner's in-memory window; it leads with
-- operation_id so time-ordered IDs insert at its right edge. Accepted, Committing only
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
 UNIQUE(operation_id, owner_k)
);
-- Accepted (1), Committing (2), Unknown (6): start-up recovery reads only these.
CREATE INDEX durable_operations_open ON durable_operations(state) WHERE state IN (1,2,6);
-- Written in the finish transaction only when the outcome has a payload.
CREATE TABLE durable_operation_outcomes (
 op_k INTEGER PRIMARY KEY,
 outcome BLOB NOT NULL
);
-- One row (ledger = 1), written only by purge: the cumulative count of rows
-- purge actually deleted (changes()) and the highest key assigned at that
-- purge. Live count = max(max(op_k), high_op_k) - purged_total, O(1) at open.
CREATE TABLE durable_operation_purges (
 ledger INTEGER PRIMARY KEY,
 high_op_k INTEGER NOT NULL,
 purged_total INTEGER NOT NULL,
 purged_at INTEGER NOT NULL
);
-- Written only by purge: each tenant's purged operation rows, for the
-- per-tenant rebuild at open.
CREATE TABLE durable_tenant_purges (
 tenant_k INTEGER PRIMARY KEY,
 operations INTEGER NOT NULL
);

-- journal.rs: the catalog of journal periods. Each period's rows live in
-- durable_journal_events_p<N> (seq INTEGER PRIMARY KEY, plus an index on
-- (conversation_k, seq)) and durable_journal_deliveries_p<N> (PRIMARY KEY
-- (seq, recipient_k), WITHOUT ROWID), created by journal.rs when the period
-- opens and dropped whole when it is retired. last_* are set at close.
CREATE TABLE durable_journal_periods (
 period INTEGER PRIMARY KEY,
 first_seq INTEGER NOT NULL,
 last_seq INTEGER,
 last_op_k INTEGER,
 last_delivery_total INTEGER,
 opened_at INTEGER NOT NULL,
 closed_at INTEGER,
 dropped_at INTEGER
);
-- Written once per tenant when a period closes: the operations accepted
-- and the deliveries written in that period.
CREATE TABLE durable_tenant_period_totals (
 period INTEGER NOT NULL,
 tenant_k INTEGER NOT NULL,
 operations INTEGER NOT NULL,
 deliveries INTEGER NOT NULL,
 PRIMARY KEY(period,tenant_k)
) WITHOUT ROWID;

-- external_effects.rs: attempts that leave the process. Written as
-- Submitting (1) and committed before the send; settled once. The provider
-- idempotency key is derived (installation ID, effect_k), never stored.
CREATE TABLE durable_external_effects (
 effect_k INTEGER PRIMARY KEY,
 op_k INTEGER NOT NULL,
 provider INTEGER NOT NULL,
 state INTEGER NOT NULL,
 owner_epoch INTEGER NOT NULL,
 provider_ref TEXT,
 created_at INTEGER NOT NULL,
 settled_at INTEGER
);
-- Submitting (1), Unknown (4).
CREATE INDEX durable_external_effects_open ON durable_external_effects(state) WHERE state IN (1,4);

-- call_records.rs: append-only. call_k is a runtime key. call_id is the SIP
-- Call-ID as plain text with no index: retransmits match the runtime's
-- in-memory index of live calls.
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
