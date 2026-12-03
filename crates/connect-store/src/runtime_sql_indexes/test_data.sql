-- Disposable read-plan fixture using the production table, index and visibility
-- definitions. These synthetic rows exercise read plans, not command admission.
INSERT INTO identities(id,alias,capabilities) VALUES ('user','user','[]'),('other','other','[]');
INSERT INTO participants(conversation_id,identity_id,participant_id) VALUES ('room','user','member'),('room','other','other-member');
INSERT INTO journal(id,recipient,conversation_id,kind,recipient_participant_id,recipient_epoch,operation_record_id,data_json) VALUES
 ('direct','user','room','event','member',1,'original','{}'),
 ('multiple-references','user','room','event','member',1,'original','{"decision_record_id":"original","operation_id":"logical"}'),
 ('related-decision','user','room','event','member',1,NULL,'{"decision_record_id":"original"}'),
 ('logical-alias','user','room','event','member',1,NULL,'{"operation_id":"logical"}'),
 ('hidden-epoch','user','room','event','member',2,'original','{}'),
 ('hidden-receipt','user','room','event','member',1,'original','{"receipt":{"state":"read"}}'),
 ('other-recipient','other','room','event','other-member',1,'original','{}');
INSERT INTO operation_observations(id,operation_record_id,source,source_event_id,digest,data_json,observed_at)
 VALUES ('observation-b','original','test','b',hex(zeroblob(32)),'{}',3),
        ('observation-a','original','test','a',hex(zeroblob(32)),'{}',3);
WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<6)
INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state,observed_runtime_id)
 SELECT 'route-'||i,'session','member',1,'user','tnt_default','endpoint',1,
        CASE WHEN i=4 THEN 'held' WHEN i=2 THEN 'active' ELSE 'ready' END,'runtime' FROM n;
INSERT INTO native_connection_lifetimes(operation_record_id,connection_id,runtime_epoch,generation,retired)
 SELECT 'offer-'||id,id,'runtime',CASE WHEN id='route-6' THEN 2 ELSE 1 END,id='route-5' FROM connections;
