-- Four immutable sources, one order, no second write for notification.
-- The writer already holds a SQLite write transaction. Each single fact
-- INSERT reads just the right edge of each integer primary key. The next
-- INSERT sees the previous key in that transaction, including in a trigger.
-- No committed key can disappear when recipient delivery rows are purged.
CREATE VIEW next_lifecycle_key AS SELECT 1+max(
 coalesce((SELECT max(fact_k) FROM session_participant_facts),0),
 coalesce((SELECT max(fact_k) FROM session_started_facts),0),
 coalesce((SELECT max(fact_k) FROM session_terminal_facts),0),
 coalesce((SELECT max(fact_k) FROM record_ready_facts),0)
) AS next_k;

-- Keep the same TEXT affinity in every branch. Without the casts SQLite
-- collects and sorts all rows after the cursor before returning a small page.
CREATE VIEW session_lifecycle_hints(sequence,kind,fact_id,conversation_id,session_id) AS
 SELECT fact_k,kind,fact_id,conversation_id,session_id FROM session_participant_facts
 UNION ALL
 SELECT fact_k,CAST('session_started' AS TEXT),session_id,conversation_id,session_id FROM session_started_facts
 UNION ALL
 SELECT fact_k,CAST('session_ended' AS TEXT),session_id,conversation_id,session_id FROM session_terminal_facts
 UNION ALL
 SELECT fact_k,CAST('record_ready' AS TEXT),uuid,conversation_id,session_id FROM record_ready_facts;

PRAGMA user_version=151;
