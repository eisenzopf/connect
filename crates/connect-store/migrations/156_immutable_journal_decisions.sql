-- Decision linkage is part of the original append. No post-insert derivation
-- remains on the conversation journal, including the old JSON exception.
DROP TRIGGER journal_fact_immutable;
CREATE TRIGGER journal_fact_immutable BEFORE UPDATE ON journal
BEGIN
 SELECT RAISE(ABORT,'journal fact metadata is immutable');
END;
PRAGMA user_version=156;
