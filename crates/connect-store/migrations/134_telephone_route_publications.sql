-- The exact captured cut can be projected before its programme route is usable.
CREATE TABLE telephone_route_publications (
 operation_record_id TEXT PRIMARY KEY REFERENCES telephone_replacement_commits(operation_record_id),
 result_json TEXT NOT NULL CHECK(json_valid(result_json) AND length(result_json)<=32768)
);
CREATE TRIGGER telephone_route_publication_binding BEFORE INSERT ON telephone_route_publications
 WHEN NOT EXISTS (
   SELECT 1 FROM telephone_replacement_commits t
   JOIN native_replacements n ON n.operation_record_id=t.operation_record_id AND n.runtime_epoch=t.runtime_epoch
   JOIN operations o ON o.record_id=t.operation_record_id AND o.command_type='connection.replace'
   JOIN operation_effects e ON e.id=t.effect_id AND e.operation_record_id=o.record_id
   JOIN native_replacement_steps s ON s.operation_record_id=o.record_id AND s.phase='commit' AND s.started=1
   WHERE o.record_id=NEW.operation_record_id AND o.state IN ('committing','unknown') AND o.result_json IS NULL
     AND e.state='confirmed' AND s.attempt_id=t.attempt_id AND s.effect_id=t.effect_id
     AND t.observation_json=s.observation_json AND t.audience_json IS NOT NULL
     AND json_extract(NEW.result_json,'$.connection_id')=n.candidate_connection_id
     AND json_extract(NEW.result_json,'$.generation')=n.generation
     AND json_extract(NEW.result_json,'$.replaces')=o.connection_id)
 BEGIN SELECT RAISE(ABORT,'telephone publication does not match the confirmed original cut'); END;
CREATE TRIGGER telephone_route_publication_immutable BEFORE UPDATE ON telephone_route_publications
 BEGIN SELECT RAISE(ABORT,'telephone route result is immutable'); END;
CREATE TRIGGER telephone_route_publication_retained BEFORE DELETE ON telephone_route_publications
 BEGIN SELECT RAISE(ABORT,'telephone route result remains reserved'); END;
DROP TRIGGER telephone_connection_lifetime_binding;
CREATE TRIGGER telephone_connection_lifetime_binding BEFORE INSERT ON telephone_connection_lifetimes
 WHEN NOT EXISTS(SELECT 1 FROM telephone_replacement_commits t JOIN native_replacements n ON n.operation_record_id=t.operation_record_id
 JOIN operations o ON o.record_id=n.operation_record_id JOIN operation_effects e ON e.id=t.effect_id
 JOIN connections c ON c.id=n.candidate_connection_id
 WHERE t.operation_record_id=NEW.operation_record_id AND t.runtime_epoch=NEW.runtime_epoch AND NEW.runtime_epoch=n.runtime_epoch
 AND e.state='confirmed' AND t.observation_json IS NOT NULL AND t.audience_json IS NOT NULL AND (o.state='completed' OR (o.state IN ('committing','unknown') AND EXISTS(SELECT 1 FROM telephone_route_publications p WHERE p.operation_record_id=t.operation_record_id)))
 AND c.id=NEW.connection_id AND c.generation=NEW.generation AND c.generation=n.generation AND c.observed_runtime_id=NEW.runtime_epoch
 AND c.state='ready' AND NEW.retired=0)
 BEGIN SELECT RAISE(ABORT,'telephone lifetime binding mismatch'); END;
PRAGMA user_version=134;
