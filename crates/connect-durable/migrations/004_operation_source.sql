-- An operation's immutable public address for status and replay. No
-- second table, query or journal write. Accepted revision fences a delayed
-- completion after the same interrupted operation ID has been readmitted.
ALTER TABLE durable_operations ADD COLUMN conversation_id TEXT;
ALTER TABLE durable_operations ADD COLUMN session_id TEXT;
ALTER TABLE durable_operations ADD COLUMN connection_id TEXT;
ALTER TABLE durable_operations ADD COLUMN expected_revision INTEGER;
ALTER TABLE durable_operations ADD COLUMN committing_at INTEGER;
ALTER TABLE durable_operations ADD COLUMN accepted_revision INTEGER NOT NULL DEFAULT 1;
