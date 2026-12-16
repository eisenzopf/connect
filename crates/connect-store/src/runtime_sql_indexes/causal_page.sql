-- Deduplicate journal rows that mention the original in several fields. Each
-- branch selects sequences using an operation index before evaluating visibility.
WITH /*rows of operation ?2 ?3*/ candidates(sequence) AS MATERIALIZED (
    SELECT sequence FROM journal WHERE operation_record_id=?2 AND recipient=?1
    UNION
    SELECT sequence FROM journal WHERE json_extract(data_json,'$.decision_record_id')=?2 AND recipient=?1
    UNION
    SELECT sequence FROM journal WHERE json_extract(data_json,'$.operation_id')=?3 AND recipient=?1
), events(id, position, family) AS (
    SELECT j.id, j.sequence, 0
    FROM candidates c CROSS JOIN journal j ON j.sequence=c.sequence
    WHERE j.recipient=?1 AND CASE
        -- A bound room lets SQLite seek both branches of the participant
        -- projection. Correlating the room alone scans every conversation.
        -- The hint never authorizes visibility or drops cross-room aliases.
        WHEN j.conversation_id=?4 THEN EXISTS (
            SELECT 1 FROM visible_journal v
            WHERE v.sequence=j.sequence AND v.recipient=?1 AND v.conversation_id=?4
        )
        ELSE EXISTS (
            SELECT 1 FROM visible_journal v
            WHERE v.sequence=j.sequence AND v.recipient=?1
        )
    END
    UNION ALL
    -- Owner binding is private recovery metadata, not a participant-visible fact.
    SELECT id, observed_at, 1 FROM operation_observations
    WHERE operation_record_id=?2 AND source<>'native-session-owner-admission'
)
-- Only ordinary journal events have allocator positions. Observations stay
-- after the event stream, ordered by their existing timestamp and ID.
SELECT id, count(*) OVER (), CASE WHEN family=0 THEN position END AS journal_position
FROM events ORDER BY family, position, id LIMIT 100
