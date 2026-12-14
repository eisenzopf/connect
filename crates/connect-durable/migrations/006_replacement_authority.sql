-- Original scope for authorization of a replacement read or replay.
-- The owner and source connection are already stored in owner_k and
-- connection_id. No backfill can infer a historical membership epoch.
ALTER TABLE durable_operations ADD COLUMN actor_participant_id TEXT;
ALTER TABLE durable_operations ADD COLUMN actor_epoch INTEGER;
ALTER TABLE durable_operations ADD COLUMN initiator_identity TEXT;
ALTER TABLE durable_operations ADD COLUMN retained_identity TEXT;
ALTER TABLE durable_operations ADD COLUMN retained_connection_id TEXT;
ALTER TABLE durable_operations ADD COLUMN candidate_connection_id TEXT;

-- Recovery walks only live rows, already ordered by operation key. Avoid
-- rebuilding an IN set for every indexed write or sorting on restart.
DROP INDEX durable_operations_open;
CREATE INDEX durable_operations_open ON durable_operations(op_k)
    WHERE state<=2 OR state=6;
