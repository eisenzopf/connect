-- SHA-256 of the private installation material. The key itself remains
-- outside SQLite. A detached or foreign installation must never silently
-- reinterpret existing operation IDs or provider idempotency keys.
ALTER TABLE durable_schema ADD COLUMN installation_fingerprint BLOB;
