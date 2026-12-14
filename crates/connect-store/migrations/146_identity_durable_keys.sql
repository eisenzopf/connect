-- connect-durable keys of an identity and its tenant (integrator ruling 1,
-- replace switch). Provisioning assigns them once through connect-durable
-- (durable_tenants, durable_principals) and records them here, so credential
-- admission reads them with the facts it already reads and the runtime's
-- credential binding carries them. No command looks them up or provisions
-- them on accept. NULL until provisioned; both or neither.
ALTER TABLE identities ADD COLUMN durable_tenant_k INTEGER CHECK(durable_tenant_k IS NULL OR durable_tenant_k>0);
ALTER TABLE identities ADD COLUMN durable_principal_k INTEGER CHECK(durable_principal_k IS NULL OR durable_principal_k>0);
PRAGMA user_version=146;
