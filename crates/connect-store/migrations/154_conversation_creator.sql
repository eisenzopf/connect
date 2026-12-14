-- Conversation creation records the original owner alongside the stable
-- numeric key. Session activation never infers an owner from roster order.
ALTER TABLE conversations ADD COLUMN creator_identity TEXT REFERENCES identities(id);
CREATE TRIGGER conversation_creator_immutable BEFORE UPDATE OF creator_identity ON conversations
WHEN NEW.creator_identity IS NOT OLD.creator_identity
BEGIN SELECT RAISE(ABORT,'conversation owner is immutable'); END;
PRAGMA user_version=154;
