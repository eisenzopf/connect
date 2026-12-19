-- Historical readers and mixed installations can still resolve a signed
-- opening. No conversation or participant is copied into a shadow table.
-- Hot paths select an individual entry from the Rust directory instead.
CREATE TEMP VIEW IF NOT EXISTS conversations(
 conversation_k,id,closed,tenant_id,revision,policy,closed_at,opened_at,
 idle_close_secs,metadata_json,reason_code,reason,creator_identity,rowid
) AS
SELECT conversation_k,id,coalesce(connect_room_column_v1(id,8),closed),tenant_id,
       coalesce(connect_room_column_v1(id,9),revision),policy,coalesce(connect_room_column_v1(id,10),closed_at),
       opened_at,idle_close_secs,metadata_json,coalesce(connect_room_column_v1(id,11),reason_code),
       coalesce(connect_room_column_v1(id,12),reason),creator_identity,conversation_k AS rowid
  FROM main.conversations
UNION ALL
SELECT connect_room_column_v1(r.value,1),r.value,connect_room_column_v1(r.value,8),
       connect_room_column_v1(r.value,2),connect_room_column_v1(r.value,9),connect_room_column_v1(r.value,3),
       connect_room_column_v1(r.value,10),connect_room_column_v1(r.value,4),connect_room_column_v1(r.value,5),
       connect_room_column_v1(r.value,6),connect_room_column_v1(r.value,11),connect_room_column_v1(r.value,12),
       connect_room_column_v1(r.value,7),connect_room_column_v1(r.value,1)
  FROM json_each(connect_openings_v1()) AS r;

CREATE TEMP VIEW IF NOT EXISTS participants AS
SELECT * FROM main.connect_current_participants_v161;

CREATE TEMP VIEW IF NOT EXISTS membership_invitations AS
SELECT * FROM main.membership_invitations x WHERE NOT connect_grant_covered(x.conversation_id,2,x.id)
UNION ALL
SELECT json_extract(d.value,'$.sequence'),d.key,v.id,v.tenant_id,json_extract(d.value,'$.identity'),
 json_extract(d.value,'$.inviter'),json_extract(d.value,'$.kind'),json_extract(d.value,'$.role'),
 json_extract(d.value,'$.state'),json_extract(d.value,'$.expires'),json_extract(d.value,'$.created'),json_extract(d.value,'$.joined')
 FROM temp.conversations v CROSS JOIN json_each(connect_grant_changes(v.id,2)) d;

CREATE TEMP VIEW IF NOT EXISTS history_shares AS
SELECT * FROM main.history_shares s WHERE NOT connect_grant_covered(s.conversation_id,3,s.id)
UNION ALL
SELECT d.key,v.id,json_extract(d.value,'$.owner'),json_extract(d.value,'$.provenance'),
 json_extract(d.value,'$.revoked') IS NULL,json_extract(d.value,'$.created'),json_extract(d.value,'$.revoked')
 FROM temp.conversations v CROSS JOIN json_each(connect_grant_changes(v.id,3)) d;

CREATE TEMP VIEW IF NOT EXISTS history_share_items AS
SELECT * FROM main.history_share_items x WHERE NOT connect_grant_covered(x.conversation_id,3,x.sharing_id)
UNION ALL
SELECT d.key,v.id,json_extract(s.value,'$.kind'),json_extract(s.value,'$.id'),
 json_extract(t.value,'$.participant'),json_extract(t.value,'$.epoch')
 FROM temp.conversations v CROSS JOIN json_each(connect_grant_changes(v.id,3)) d
 CROSS JOIN json_each(d.value,'$.sources') s CROSS JOIN json_each(d.value,'$.targets') t;

CREATE TEMP VIEW IF NOT EXISTS content_audiences AS
SELECT * FROM main.original_content_audiences
UNION SELECT x.kind,x.source_id,x.conversation_id,x.participant_id,x.membership_epoch
FROM temp.history_share_items x JOIN temp.history_shares s ON s.id=x.sharing_id
 AND s.conversation_id=x.conversation_id WHERE s.active=1;
