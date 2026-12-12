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
    FROM candidates c CROSS JOIN visible_journal j ON j.sequence=c.sequence
    WHERE j.recipient=?1
    UNION ALL
    -- Owner binding is private recovery metadata, not a participant-visible fact.
    SELECT id, observed_at, 1 FROM operation_observations
    WHERE operation_record_id=?2 AND source<>'native-session-owner-admission'
)
SELECT id, count(*) OVER () FROM events ORDER BY family, position, id LIMIT 100
