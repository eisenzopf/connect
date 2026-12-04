-- The public connection generation advances when SIP retires. A native return
-- may project its already-confirmed cut after this happens. The retired phone's
-- immutable lifetime records the generation that actually carried the call.
DROP TRIGGER connection_lineage_generation;
CREATE TRIGGER connection_lineage_generation BEFORE INSERT ON connections
 WHEN NEW.replaces IS NOT NULL
 AND NOT EXISTS (
   SELECT 1 FROM connections old WHERE old.id=NEW.replaces AND
   COALESCE((SELECT min(n.generation) FROM native_admission_sources n
             WHERE n.connection_id=old.id AND n.state='completed'),old.generation)<NEW.generation
 )
 AND NOT EXISTS (
   SELECT 1 FROM native_replacements n
   JOIN operations o ON o.record_id=n.operation_record_id
   JOIN native_replacement_steps s ON s.operation_record_id=o.record_id AND s.phase='commit'
   JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=o.record_id
   JOIN connections old ON old.id=o.connection_id
   JOIN telephone_connection_lifetimes t ON t.connection_id=old.id
   WHERE n.candidate_connection_id=NEW.id AND o.command_type='connection.replace'
     AND o.state IN ('preparing','unknown') AND old.id=NEW.replaces
     AND old.session_id=NEW.session_id AND old.participant_id=NEW.participant_id
     AND old.membership_epoch=NEW.membership_epoch AND old.identity_id=NEW.identity_id
     AND old.state='retired' AND old.observed_runtime_id IS NULL AND old.readiness_json IS NULL
     AND old.generation=NEW.generation AND t.generation+1=NEW.generation AND t.retired=1
     AND n.generation=NEW.generation AND t.runtime_epoch=n.runtime_epoch
     AND json_extract(n.selection_json,'$.source.kind')='telephone'
     AND json_extract(n.selection_json,'$.source.operation_record_id')=t.operation_record_id
     AND json_extract(n.selection_json,'$.source.snapshot.generation')=t.generation
     AND s.started=1 AND e.provider='native-replacement-commit' AND e.state='confirmed'
     AND json_extract(s.observation_json,'$.movement')=e.observation_json
     AND json_extract(e.observation_json,'$.source')=json_extract(n.selection_json,'$.source.snapshot.runtime_connection_id')
     AND json_extract(e.observation_json,'$.candidate')=n.candidate_runtime_id
     AND json_extract(e.observation_json,'$.generation')=NEW.generation
     AND json_extract(e.observation_json,'$.endpoint')=NEW.endpoint_id
 )
 BEGIN SELECT RAISE(ABORT,'invalid connection lineage generation'); END;
PRAGMA user_version=136;
