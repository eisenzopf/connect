-- schema.rs verifies both ledgers are empty in this transaction.
-- Counts alone cannot restore the scoped identity of a retired operation.
DROP TABLE durable_operation_purges;
DROP TABLE durable_tenant_purges;
