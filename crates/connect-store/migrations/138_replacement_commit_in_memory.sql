-- A replacement's commit step is held in memory with its setup (phase 1 of
-- write normalization). The switch-over writes the allocation, start and
-- commit steps once, already confirmed, and completes the operation in one
-- update. A commit whose result was lost is written once, unknown, with the
-- allocation and start it followed. Fresh schemas only.
DROP TRIGGER native_replacement_step_binding;
CREATE TRIGGER native_replacement_step_binding BEFORE INSERT ON native_replacement_steps
 WHEN NOT EXISTS(SELECT 1 FROM native_replacements n JOIN operations o ON o.record_id=n.operation_record_id
 JOIN operation_effects e ON e.operation_record_id=o.record_id AND e.id=NEW.effect_id
 WHERE n.operation_record_id=NEW.operation_record_id AND e.provider='native-replacement-'||NEW.phase
 AND ((o.state='preparing' AND e.state='prepared' AND e.attempt=0)
  OR (NEW.phase IN ('allocate','start','commit') AND o.state IN ('preparing','unknown')
   AND NEW.started=1 AND NEW.observation_json IS NOT NULL AND e.state='confirmed'
   AND e.attempt=1 AND e.submission_generation=1)
  OR (NEW.phase='commit' AND o.state='preparing' AND NEW.started=1
   AND NEW.observation_json IS NULL AND e.state='unknown'
   AND e.attempt=1 AND e.submission_generation=1)))
 BEGIN SELECT RAISE(ABORT,'native replacement step mismatch'); END;
DROP TRIGGER operation_state_edges;
CREATE TRIGGER operation_state_edges BEFORE UPDATE OF state ON operations
 WHEN OLD.ledger_version=1 AND NEW.state!=OLD.state AND NOT(
 (OLD.state='accepted' AND NEW.state IN ('preparing','cancelled','failed','interrupted')) OR
 (OLD.state='preparing' AND NEW.state IN ('ready','committing','cancelled','failed','interrupted','unknown')) OR
 (OLD.state='preparing' AND NEW.state='completed' AND OLD.command_type='connection.replace') OR
 (OLD.state='ready' AND NEW.state IN ('committing','cancelled','failed','interrupted')) OR
 (OLD.state='committing' AND NEW.state IN ('completed','failed','interrupted','unknown')) OR
 (OLD.state='interrupted' AND NEW.state IN ('preparing','completed','cancelled','failed','unknown')) OR
 (OLD.state='unknown' AND NEW.state IN ('completed','cancelled','failed')))
 BEGIN SELECT RAISE(ABORT,'illegal operation state transition'); END;
PRAGMA user_version=138;
