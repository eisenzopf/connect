-- The journal append validates its own rows (`checked_rows!` in journal_append.rs).
-- What stays here is the writer guard, until the ordinary journal table goes:
-- no other INSERT may reach the table, on any connection. It reads no row.
DROP TRIGGER journal_append_derived;
CREATE TRIGGER journal_append_only BEFORE INSERT ON journal
 WHEN NOT connect_store_writer_guard_v1('bookkeeping',NULL) OR NOT connect_store_journal_append_v1()
 BEGIN SELECT RAISE(ABORT,'journal rows are written only by the journal append'); END;
-- A closed Conversation is one fact in the owner's journal. The append refuses
-- that kind, so this trigger could only cost every other row its check.
DROP TRIGGER freeze_conversation_closure;
-- Retention moves the cursor floor once for each batch it removes. This
-- trigger wrote that single row again for every removed event.
DROP TRIGGER journal_retention_gap;
PRAGMA user_version=163;
