-- Finished device replacements carry the only durable public observation.
-- A cold snapshot seeks inside a single Session in publication order.
CREATE INDEX durable_operations_published
 ON durable_operations(journal_conversation_k,session_id,expected_revision)
 WHERE session_id IS NOT NULL AND state=3 AND command=2;
