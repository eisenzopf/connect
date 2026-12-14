-- Selected by the verified destination before accept, never by SDP.
-- Existing records stay unattributed. Rebuild the existing ordered
-- partial index once. A recovered Unknown probes the equality branch
-- first. Neither the set of open states nor the key ordering changes.
ALTER TABLE durable_operations ADD COLUMN replacement_transport INTEGER;
DROP INDEX durable_operations_open;
CREATE INDEX durable_operations_open ON durable_operations(op_k)
    WHERE state=6 OR state<=2;
