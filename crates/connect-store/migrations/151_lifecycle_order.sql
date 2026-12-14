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

CREATE TRIGGER freeze_session_terminal_fact AFTER INSERT ON journal
 WHEN (NEW.kind='session_ended' OR (NEW.kind='session_control' AND json_extract(NEW.data_json,'$.session.state')='ended'))
 BEGIN
 INSERT INTO session_terminal_facts(fact_k,session_id,conversation_id,journal_kind,resource_revision,fact_json)
 SELECT (SELECT next_k FROM next_lifecycle_key),v.session_id,v.conversation_id,NEW.kind,v.resource_revision,
 json_object('session',json(CASE WHEN NEW.kind='session_control' THEN json_extract(NEW.data_json,'$.session') ELSE v.session_json END),
 'by_participant',v.by_participant,'by_membership_epoch',v.by_membership_epoch,'reason_code',v.reason_code,'reason',v.reason,'ended_at',v.ended_at)
 FROM session_terminal_event_snapshot v WHERE v.conversation_id=NEW.conversation_id AND v.session_id=COALESCE(json_extract(NEW.data_json,'$.session.id'),json_extract(NEW.session_json,'$.id'))
 AND NOT EXISTS(SELECT 1 FROM session_terminal_facts f WHERE f.session_id=v.session_id);
 END;
PRAGMA user_version=151;
