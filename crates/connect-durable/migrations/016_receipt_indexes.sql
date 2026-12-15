-- seq is the INTEGER PRIMARY KEY, hence already the last key of each
-- nonunique index. Keep the same ascending tie break exactly once.
DROP INDEX journal_phases;
CREATE INDEX journal_phases ON durable_journal_facts(original_seq);
DROP INDEX journal_conversation;
CREATE INDEX journal_conversation ON durable_journal_facts(tenant_k, conversation_k)
    WHERE conversation_k IS NOT NULL;
-- Standalone receipts resolve their original sequence from the Rust
-- operation owner, then use journal_phases for the whole chain.
DROP INDEX journal_subject;
CREATE INDEX journal_subject ON durable_journal_facts(tenant_k, subject_kind, subject_k)
    WHERE subject_kind<>16;
