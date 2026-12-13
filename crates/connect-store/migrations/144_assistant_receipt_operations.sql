-- D6 commands C1/C2: an owner-path assistant receipt row names its logical
-- operation, so the service can overlay the connect-durable operation's
-- receipt on the listing. NULL for every other context delivery. One row per
-- (owner, operation) is enforced in Rust by record_assistant_receipt, which
-- looks the pair up under the conversation writer before it inserts.
ALTER TABLE context_deliveries ADD COLUMN operation_id TEXT;
CREATE INDEX context_delivery_operation ON context_deliveries(owner_id,operation_id) WHERE operation_id IS NOT NULL;
PRAGMA user_version=144;
