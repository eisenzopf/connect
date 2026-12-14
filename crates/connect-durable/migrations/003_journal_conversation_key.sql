-- The integer key of the connect-store conversation a runtime operation's
-- journal entries are addressed to (operations.rs), written by the accept
-- INSERT itself, so a restart close-out can journal from the row alone. The
-- Session owner supplies the key, read once when the Session opens; there is
-- no lookup table and no name-to-key map. Transition only (boundary entries
-- 3 and 6): it goes when the conversation owner assigns conversation_k and
-- the journal moves to connect-durable.
ALTER TABLE durable_operations ADD COLUMN journal_conversation_k INTEGER;
