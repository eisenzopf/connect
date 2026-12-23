-- Fresh installations only. Keep the participant binding interface for
-- stored programs. An opening does not require a bootstrap Conversation.
CREATE VIEW connect_current_participants_v161 AS
SELECT * FROM participants p WHERE NOT connect_grant_covered(p.conversation_id,1,p.identity_id)
UNION ALL
SELECT v.id,d.key,json_extract(d.value,'$.member.participant_id'),v.tenant_id,
 json_extract(d.value,'$.member.kind'),json_extract(d.value,'$.member.role'),
 json_extract(d.value,'$.member.membership_epoch'),json_extract(d.value,'$.member.active'),
 json_extract(d.value,'$.joined'),json_extract(d.value,'$.removed'),json_extract(d.value,'$.member.removal_reason')
 FROM conversations v CROSS JOIN json_each(connect_grant_changes(v.id,1)) d
UNION ALL
SELECT v.value,d.key,json_extract(d.value,'$.member.participant_id'),connect_room_column_v1(v.value,2),
 json_extract(d.value,'$.member.kind'),json_extract(d.value,'$.member.role'),
 json_extract(d.value,'$.member.membership_epoch'),json_extract(d.value,'$.member.active'),
 json_extract(d.value,'$.joined'),json_extract(d.value,'$.removed'),json_extract(d.value,'$.member.removal_reason')
 FROM json_each(connect_openings_v1()) v CROSS JOIN json_each(connect_grant_changes(v.value,1)) d;
-- A closed Conversation is one fact in the owner's journal. The append refuses
-- that kind, so this trigger could only cost every other row its check.
DROP TRIGGER freeze_conversation_closure;
-- Retention moves the cursor floor once for each batch it removes. This
-- trigger wrote that single row again for every removed event.
DROP TRIGGER journal_retention_gap;
PRAGMA user_version=162;
