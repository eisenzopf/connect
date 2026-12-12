-- Journal appends derive the recipient membership epoch, the observation time
-- and the original fact metadata inside their single INSERT (journal_append.rs).
-- The former AFTER INSERT triggers wrote them back with UPDATE journal, which
-- re-ran every journal UPDATE trigger three times per row. This check refuses a
-- writer that bypasses the append instead of repairing its row: a missing
-- value, a recipient binding that is not the recipient's own participant in
-- this Conversation or names an epoch it never held, or a revision other than
-- the one the resource row holds. An earlier epoch of the recipient's own
-- participant stays allowed: historical facts keep their original epoch, and
-- visibility requires the current epoch, so such a row reveals nothing.
-- Each condition is one indexed lookup in the WHEN clause.
DROP TRIGGER freeze_journal_epoch;
DROP TRIGGER journal_observed_time;
DROP TRIGGER journal_fact_metadata;
CREATE TRIGGER journal_append_derived BEFORE INSERT ON journal
 WHEN NEW.observed_at=0 OR NEW.resource_revision IS NULL
 OR json_type(NEW.source_json,'$.kind') IS NOT 'text' OR json_type(NEW.source_json,'$.correlation_id') IS NOT 'text'
 OR ((NEW.recipient_participant_id IS NULL OR NEW.recipient_epoch IS NULL)
  AND EXISTS(SELECT 1 FROM participants WHERE conversation_id=NEW.conversation_id AND identity_id=NEW.recipient AND active=1))
 OR ((NEW.recipient_participant_id IS NOT NULL OR NEW.recipient_epoch IS NOT NULL)
  AND NOT EXISTS(SELECT 1 FROM participants WHERE participant_id=NEW.recipient_participant_id AND conversation_id=NEW.conversation_id AND identity_id=NEW.recipient AND NEW.recipient_epoch BETWEEN 1 AND membership_epoch))
 OR NEW.resource_revision IS NOT CASE
  WHEN json_extract(NEW.data_json,'$.receipt') IS NOT NULL THEN (SELECT COUNT(*) FROM message_receipts r WHERE r.message_id=json_extract(NEW.data_json,'$.receipt.message_id') AND r.participant_id=json_extract(NEW.data_json,'$.receipt.participant_id') AND r.membership_epoch=json_extract(NEW.data_json,'$.receipt.membership_epoch') AND r.channel=json_extract(NEW.data_json,'$.receipt.channel') AND r.delivery_id=json_extract(NEW.data_json,'$.receipt.delivery_id'))
  WHEN NEW.session_json IS NOT NULL THEN (SELECT state_revision FROM sessions WHERE id=json_extract(NEW.session_json,'$.id'))
  WHEN NEW.artifact_json IS NOT NULL THEN (SELECT state_revision FROM artifacts WHERE id=json_extract(NEW.artifact_json,'$.id'))
  WHEN NEW.call_json IS NOT NULL THEN (SELECT state_revision FROM voice_calls WHERE id=json_extract(NEW.call_json,'$.id'))
  WHEN NEW.message_id IS NOT NULL THEN 1
  WHEN json_extract(NEW.data_json,'$.source_kind')='session' AND NEW.operation_record_id IS NULL THEN (SELECT state_revision FROM sessions WHERE id=json_extract(NEW.data_json,'$.source_id'))
  WHEN json_extract(NEW.data_json,'$.source_kind')='sip_leg' THEN (SELECT state_revision FROM sip_legs WHERE id=json_extract(NEW.data_json,'$.source_id'))
  WHEN json_extract(NEW.data_json,'$.source_kind')='context_delivery' THEN (SELECT state_revision FROM context_deliveries WHERE id=json_extract(NEW.data_json,'$.source_id'))
  ELSE NEW.resource_revision END
 OR (json_extract(NEW.data_json,'$.operation_id') IS NULL
  AND (EXISTS(SELECT 1 FROM operations WHERE record_id=NEW.operation_record_id AND owner_id=NEW.recipient)
  OR EXISTS(SELECT 1 FROM journal_context WHERE singleton=1 AND actor=NEW.recipient)))
 BEGIN SELECT RAISE(ABORT,'journal append requires its derived membership, time and fact metadata'); END;
PRAGMA user_version=139;
