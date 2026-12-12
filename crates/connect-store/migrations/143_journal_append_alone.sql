-- One journal append is one statement, trigger bodies included. Only
-- journal_append::append writes journal rows: the insert check now requires its
-- registered Store SQL unit (the former connect_writer_journal_insert guard) and
-- the append itself (connect_store_journal_append_v1, set only while append runs),
-- so no other INSERT, and so no explicit sequence, reaches the table.
-- AUTOINCREMENT assigns each sequence above every earlier one, which replaces
-- connect_writer_journal_append; append reports operation names itself.
-- Both conditions are function calls in the WHEN clause and run no statement.
DROP TRIGGER journal_append_derived;
CREATE TRIGGER journal_append_derived BEFORE INSERT ON journal
 WHEN NOT connect_store_writer_guard_v1('bookkeeping',NULL) OR NOT connect_store_journal_append_v1()
 OR NEW.observed_at=0 OR NEW.resource_revision IS NULL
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
PRAGMA user_version=143;
