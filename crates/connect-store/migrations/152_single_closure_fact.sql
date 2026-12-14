-- Each recipient still passes the journal guard. Only the first delivery
-- freezes a fact. Later deliveries skip the snapshot and its INSERT.
-- Capture the original audience alongside the snapshot, once per Session.
CREATE TRIGGER freeze_session_terminal_fact AFTER INSERT ON journal
 WHEN (NEW.kind='session_ended' OR (NEW.kind='session_control' AND json_extract(NEW.data_json,'$.session.state')='ended'))
 AND NOT EXISTS (SELECT 1 FROM session_terminal_facts f
 WHERE f.session_id=COALESCE(json_extract(NEW.data_json,'$.session.id'),json_extract(NEW.session_json,'$.id')))
 BEGIN
 INSERT INTO session_terminal_facts(fact_k,session_id,conversation_id,journal_kind,resource_revision,fact_json,audience_json)
 SELECT (SELECT next_k FROM next_lifecycle_key),v.session_id,v.conversation_id,NEW.kind,v.resource_revision,
 json_object('session',json(CASE WHEN NEW.kind='session_control' THEN json_extract(NEW.data_json,'$.session') ELSE v.session_json END),
 'by_participant',v.by_participant,'by_membership_epoch',v.by_membership_epoch,'reason_code',v.reason_code,'reason',v.reason,'ended_at',v.ended_at),
 (SELECT json_group_array(json_array(p.identity_id,p.participant_id,p.membership_epoch)
                          ORDER BY p.participant_id,p.membership_epoch)
  FROM content_audiences a JOIN participants p ON p.participant_id=a.participant_id
   AND p.membership_epoch=a.membership_epoch AND p.conversation_id=a.conversation_id AND p.active=1
  JOIN identities i ON i.id=p.identity_id AND i.revoked=0
  WHERE a.kind='session' AND a.id=v.session_id AND a.conversation_id=v.conversation_id)
 FROM session_terminal_event_snapshot v WHERE v.conversation_id=NEW.conversation_id AND v.session_id=COALESCE(json_extract(NEW.data_json,'$.session.id'),json_extract(NEW.session_json,'$.id'));
 END;

-- Skip only an already verified match. The original check still aborts
-- on a missing, reopened or conflicting Conversation.
DROP TRIGGER freeze_conversation_closure;
CREATE TRIGGER freeze_conversation_closure AFTER INSERT ON journal
 WHEN NEW.kind='conversation_closed'
 AND NOT EXISTS(SELECT 1 FROM conversation_closure_facts f JOIN conversations c ON c.id=f.conversation_id
 WHERE f.conversation_id=NEW.conversation_id AND c.closed=1 AND f.reason_code IS c.reason_code
 AND f.reason IS c.reason AND f.closed_at IS c.closed_at)
 BEGIN
 INSERT OR IGNORE INTO conversation_closure_facts(conversation_id,reason_code,reason,closed_at)
 SELECT id,reason_code,reason,closed_at FROM conversations WHERE id=NEW.conversation_id AND closed=1;
 SELECT CASE WHEN NOT EXISTS(SELECT 1 FROM conversation_closure_facts f JOIN conversations c ON c.id=f.conversation_id
 WHERE f.conversation_id=NEW.conversation_id AND c.closed=1 AND f.reason_code IS c.reason_code
 AND f.reason IS c.reason AND f.closed_at IS c.closed_at)
 THEN RAISE(ABORT,'journal closure requires an original committed fact') END;
 END;

PRAGMA user_version=152;
