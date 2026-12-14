-- Runtime journal entries a finish or close-out owes connect-store's journal
-- (operations.rs). The finish transaction writes the row with the entries'
-- stable IDs; the row is deleted once the append committed, and start-up
-- recovery replays whatever is left. Present only while owed.
CREATE TABLE durable_owed_journal (
 op_k INTEGER PRIMARY KEY,
 entries BLOB NOT NULL
);
-- The connect-store conversation a runtime operation's journal entries are
-- addressed to, interned once per conversation (operations.rs), so a
-- restart close-out can journal from the row alone. Operations name it by
-- integer key.
CREATE TABLE durable_journal_conversations (
 journal_k INTEGER PRIMARY KEY,
 tenant_k INTEGER NOT NULL,
 conversation_id TEXT NOT NULL,
 UNIQUE(tenant_k, conversation_id)
);
ALTER TABLE durable_operations ADD COLUMN journal_k INTEGER;
