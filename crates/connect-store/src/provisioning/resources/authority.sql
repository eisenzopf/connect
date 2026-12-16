CREATE TEMP VIEW IF NOT EXISTS identities AS
SELECT value AS id,
       connect_identity_column_v1(value,1) AS alias,
       connect_identity_column_v1(value,2) AS capabilities,
       connect_identity_column_v1(value,3) AS tenant_id,
       connect_identity_column_v1(value,4) AS kind,
       connect_identity_column_v1(value,5) AS display_name,
       connect_identity_column_v1(value,6) AS revoked,
       connect_identity_column_v1(value,7) AS revision,
       connect_identity_column_v1(value,8) AS durable_tenant_k,
       connect_identity_column_v1(value,9) AS durable_principal_k
FROM json_each(connect_identity_names_v1())
UNION ALL
SELECT id,alias,capabilities,tenant_id,kind,display_name,revoked,revision,
       durable_tenant_k,durable_principal_k
FROM main.identities WHERE NOT (SELECT connect_identity_ready_v1());

CREATE TEMP VIEW IF NOT EXISTS credentials AS
SELECT id,identity_id,verifier,COALESCE(connect_bootstrap_operations_v1(identity_id,id),operations) AS operations,recipients,expires_at,
       revoked OR connect_withdrawn_v1(identity_id,id) AS revoked,issued_at
FROM main.credentials;
