CREATE TEMP VIEW IF NOT EXISTS identities AS
SELECT id,alias,capabilities,tenant_id,kind,display_name,
       revoked OR connect_withdrawn_v1(id,NULL) AS revoked,
       revision + (revoked=0 AND connect_withdrawn_v1(id,NULL)) AS revision,
       durable_tenant_k,durable_principal_k
FROM main.identities;

CREATE TEMP VIEW IF NOT EXISTS credentials AS
SELECT id,identity_id,verifier,COALESCE(connect_bootstrap_operations_v1(identity_id,id),operations) AS operations,recipients,expires_at,
       revoked OR connect_withdrawn_v1(identity_id,id) AS revoked,issued_at
FROM main.credentials;
