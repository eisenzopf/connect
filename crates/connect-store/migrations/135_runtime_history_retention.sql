-- Bound the selection work for each runtime history sweep.
CREATE INDEX journal_retention_age ON journal(observed_at,sequence);
CREATE INDEX task_initiating_event ON tasks(initiating_event_id)
 WHERE initiating_event_id IS NOT NULL;
CREATE INDEX transition_result_retention_age ON operations(updated_at,record_id)
 WHERE ledger_version=1 AND tombstoned=0 AND state IN ('completed','cancelled','failed');

CREATE INDEX artifact_payload_retention_age ON artifacts(expires_at,id)
 WHERE expires_at IS NOT NULL AND length(content)>0;

PRAGMA user_version=135;
