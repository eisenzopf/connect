CREATE TEMP VIEW IF NOT EXISTS participants AS
SELECT * FROM main.connect_current_participants_v161;

CREATE TEMP VIEW IF NOT EXISTS membership_invitations AS
SELECT * FROM main.membership_invitations x WHERE NOT connect_grant_covered(x.conversation_id,2,x.id)
UNION ALL
SELECT json_extract(d.value,'$.sequence'),d.key,v.id,v.tenant_id,json_extract(d.value,'$.identity'),
 json_extract(d.value,'$.inviter'),json_extract(d.value,'$.kind'),json_extract(d.value,'$.role'),
 json_extract(d.value,'$.state'),json_extract(d.value,'$.expires'),json_extract(d.value,'$.created'),json_extract(d.value,'$.joined')
 FROM main.conversations v CROSS JOIN json_each(connect_grant_changes(v.id,2)) d;

CREATE TEMP VIEW IF NOT EXISTS history_shares AS
SELECT * FROM main.history_shares s WHERE NOT connect_grant_covered(s.conversation_id,3,s.id)
UNION ALL
SELECT d.key,v.id,json_extract(d.value,'$.owner'),json_extract(d.value,'$.provenance'),
 json_extract(d.value,'$.revoked') IS NULL,json_extract(d.value,'$.created'),json_extract(d.value,'$.revoked')
 FROM main.conversations v CROSS JOIN json_each(connect_grant_changes(v.id,3)) d;

CREATE TEMP VIEW IF NOT EXISTS history_share_items AS
SELECT * FROM main.history_share_items x WHERE NOT connect_grant_covered(x.conversation_id,3,x.sharing_id)
UNION ALL
SELECT d.key,v.id,json_extract(s.value,'$.kind'),json_extract(s.value,'$.id'),
 json_extract(t.value,'$.participant'),json_extract(t.value,'$.epoch')
 FROM main.conversations v CROSS JOIN json_each(connect_grant_changes(v.id,3)) d
 CROSS JOIN json_each(d.value,'$.sources') s CROSS JOIN json_each(d.value,'$.targets') t;

CREATE TEMP VIEW IF NOT EXISTS content_audiences AS
SELECT * FROM main.original_content_audiences
UNION SELECT x.kind,x.source_id,x.conversation_id,x.participant_id,x.membership_epoch
FROM temp.history_share_items x JOIN temp.history_shares s ON s.id=x.sharing_id
 AND s.conversation_id=x.conversation_id WHERE s.active=1;
