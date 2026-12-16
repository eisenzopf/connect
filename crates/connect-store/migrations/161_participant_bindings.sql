-- Fresh installation only. Parent declarations are rebound on empty
-- tables by membership/journal/parent_schema.rs. Historical Store rows
-- remain addressable until their first journaled membership transition.
-- Stored programs resolve unqualified tables in their own schema. Hard-coding
-- main would invalidate a database attached under a different name.
CREATE VIEW connect_current_participants_v161 AS
SELECT * FROM participants p WHERE NOT connect_grant_covered(p.conversation_id,1,p.identity_id)
UNION ALL
SELECT v.id,d.key,json_extract(d.value,'$.member.participant_id'),v.tenant_id,
 json_extract(d.value,'$.member.kind'),json_extract(d.value,'$.member.role'),
 json_extract(d.value,'$.member.membership_epoch'),json_extract(d.value,'$.member.active'),
 json_extract(d.value,'$.joined'),json_extract(d.value,'$.removed'),json_extract(d.value,'$.member.removal_reason')
 FROM conversations v CROSS JOIN json_each(connect_grant_changes(v.id,1)) d;
PRAGMA user_version=161;
