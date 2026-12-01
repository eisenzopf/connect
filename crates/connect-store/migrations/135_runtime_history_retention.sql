-- Bound the selection work for each runtime history sweep.
CREATE INDEX journal_retention_age ON journal(observed_at,sequence);
CREATE INDEX task_initiating_event ON tasks(initiating_event_id)
 WHERE initiating_event_id IS NOT NULL;
CREATE INDEX transition_result_retention_age ON operations(updated_at,record_id)
 WHERE ledger_version=1 AND tombstoned=0 AND state IN ('completed','cancelled','failed');

PRAGMA user_version=135;
