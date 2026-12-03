CREATE TEMP TABLE unrelated(n INTEGER PRIMARY KEY);
WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10000)
INSERT INTO unrelated SELECT i FROM n;
INSERT INTO journal(id,recipient,conversation_id,kind,recipient_participant_id,recipient_epoch,operation_record_id,data_json)
 SELECT 'event-'||n,'user','room','event','member',1,'other-record-'||n,json_object('operation_id','other-op-'||n) FROM unrelated;
INSERT INTO operation_observations(id,operation_record_id,source,source_event_id,digest,data_json,observed_at)
 SELECT 'observation-'||n,'other-record-'||n,'test','other-'||n,hex(zeroblob(32)),'{}',n FROM unrelated;
INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state,observed_runtime_id)
 SELECT 'unrelated-'||n,'other-session-'||n,'member',1,'user','tnt_default','endpoint',1,'ready','runtime' FROM unrelated;
INSERT INTO native_connection_lifetimes(operation_record_id,connection_id,runtime_epoch,generation)
 SELECT 'unrelated-offer-'||n,'unrelated-'||n,'runtime',1 FROM unrelated;
