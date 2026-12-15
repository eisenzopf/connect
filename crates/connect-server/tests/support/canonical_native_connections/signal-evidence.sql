-- Test-only inspection of the private journal. The last 32 bytes are the
-- installation seal. Physical outcomes must refer to their own frozen target.
WITH evidence AS (
    SELECT *,CAST(substr(body,1,length(body)-32) AS TEXT) AS payload
    FROM durable_journal_facts WHERE subject_kind=15
), originals AS (
    SELECT seq,mutation_id AS operation_id,hex(digest) AS witness,
           json_extract(payload,'$.Open') AS source,
           json_extract(payload,'$.Open.record') AS record_id,
           json_extract(payload,'$.Open.owner') AS owner_id,
           json_extract(payload,'$.Open.expires') AS expires_at,
           json_extract(payload,'$.Open.observation.Telephone') AS received,
           json_extract(payload,'$.Open.observation.Signed') AS sent
    FROM evidence WHERE kind IN (1,2) AND json_type(payload,'$.Open')='object'
), targets AS (
    SELECT o.record_id AS operation_record_id, t.key AS target_record_id,
           t.value AS target_json,json_extract(t.value,'$.kind') AS target_kind,
           json_extract(t.value,'$.registration_tag') AS registration_tag,
           o.received IS NOT NULL AS inbound,a.seq IS NOT NULL AS attempted,
           json_extract(a.payload,'$.Start.frame') AS frame_id,json_extract(a.payload,'$.Start.channel') AS channel,
           json_extract(b.payload,'$.Outcome.disposition') AS disposition
    FROM originals o JOIN json_each(o.source,'$.targets') t
    LEFT JOIN evidence a ON a.original_seq=o.seq AND a.kind=4 AND json_extract(a.payload,'$.Start.target')=t.key
    LEFT JOIN evidence b ON b.original_seq=o.seq AND json_extract(b.payload,'$.Outcome.target')=t.key
        AND (b.attempt_seq=a.seq OR (b.attempt_seq IS NULL AND a.seq IS NULL))
), sent_targets AS (
    SELECT * FROM targets WHERE NOT inbound
), sent_native AS (
    SELECT * FROM sent_targets WHERE target_kind='native'
), sent_initial AS (
    SELECT * FROM sent_targets WHERE target_kind='sip-initial'
), sent_established AS (
    SELECT * FROM sent_targets WHERE target_kind='sip-established'
), received_targets AS (
    SELECT * FROM targets WHERE inbound
), signals AS (
    SELECT o.*, (SELECT max(revision) FROM evidence WHERE original_seq=o.seq) AS revision,
       CASE WHEN EXISTS(SELECT 1 FROM targets WHERE operation_record_id=o.record_id AND disposition IS NULL) THEN 'preparing'
            WHEN EXISTS(SELECT 1 FROM targets WHERE operation_record_id=o.record_id AND disposition='outcome_unknown') THEN 'unknown'
            WHEN EXISTS(SELECT 1 FROM targets WHERE operation_record_id=o.record_id AND disposition='not_started') THEN 'failed'
            WHEN o.sent IS NULL AND o.received IS NULL THEN 'failed'
            ELSE 'completed' END AS state
    FROM originals o
), sent_signals AS (
    SELECT record_id AS operation_record_id,sent AS observation_json FROM signals WHERE sent IS NOT NULL
), received_signals AS (
    SELECT record_id AS operation_record_id,received AS observation_json,state!='preparing' AS closed,
        json_extract(source,'$.parent') AS parent_record_id,
        json_extract(source,'$.binding.kind') AS parent_kind,
        json_extract(source,'$.binding') AS source_json
    FROM signals WHERE received IS NOT NULL
)
