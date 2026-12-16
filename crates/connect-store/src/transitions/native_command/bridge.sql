CREATE TEMP VIEW current_native_operations AS
SELECT record_id, tenant_id, owner_id, operation_id, command_type, conversation_id, session_id, connection_id, digest, intent_json, ledger_version, tombstoned, worker_generation, lease_owner, lease_expires_at, worker_runtime, expected_revision, state, revision, expires_at, created_at, updated_at, cancel_requested, result_json, problem_json, worker_cleanup, rowid FROM main.operations
UNION ALL
SELECT i.value,
       connect_native_field_v1(i.value,'tenant'),
       connect_native_field_v1(i.value,'owner'),
       connect_native_field_v1(i.value,'operation'),
       connect_native_field_v1(i.value,'command'),
       connect_native_field_v1(i.value,'conversation'),
       connect_native_field_v1(i.value,'session'),
       connect_native_field_v1(i.value,'connection'),
       connect_native_field_v1(i.value,'digest'),
       connect_native_field_v1(i.value,'intent'),
       1,
       0,
       connect_native_field_v1(i.value,'worker_generation'),
       connect_native_field_v1(i.value,'worker'),
       connect_native_field_v1(i.value,'until'),
       connect_native_field_v1(i.value,'worker_runtime'),
       connect_native_field_v1(i.value,'expected'),
       connect_native_field_v1(i.value,'state'),
       connect_native_field_v1(i.value,'revision'),
       connect_native_field_v1(i.value,'expires'),
       connect_native_field_v1(i.value,'created'),
       connect_native_field_v1(i.value,'updated'),
       connect_native_field_v1(i.value,'cancelled'),
       connect_native_field_v1(i.value,'result'),
       connect_native_field_v1(i.value,'problem'),
       0,
       connect_native_field_v1(i.value,'first')
  FROM json_each(connect_native_ids_v1('all')) i;

CREATE TEMP VIEW current_native_members AS
SELECT operation_record_id, participant_id, identity_id, membership_epoch FROM main.operation_members
UNION ALL
SELECT i.value,
       connect_native_field_v1(i.value,'participant'),
       connect_native_field_v1(i.value,'owner'),
       connect_native_field_v1(i.value,'epoch')
  FROM json_each(connect_native_ids_v1('all')) i;

CREATE TEMP VIEW current_native_effects AS
SELECT id, operation_record_id, provider, correlation_key, idempotency_mode, state, attempt, provider_ref, observation_json, submission_generation, compensates_effect_id FROM main.operation_effects
UNION ALL
SELECT connect_native_field_v1(i.value,'effect'),
       i.value,
       connect_native_field_v1(i.value,'provider'),
       i.value,
       'none',
       connect_native_field_v1(i.value,'effect_state'),
       1,
       NULL,
       NULL,
       1,
       NULL
  FROM json_each(connect_native_ids_v1('effect')) i;

CREATE TEMP VIEW current_native_admissions AS
SELECT operation_record_id, preparation_record_id, credential_id, key_id, device_id, endpoint_id, participant_id, membership_epoch, generation, resources_json, source_expires_at, terminal_reserve, effect_started, effect_id, attempt_id, attempt_runtime FROM main.native_offer_operations
UNION ALL
SELECT i.value,
       connect_native_field_v1(i.value,'source'),
       connect_native_field_v1(i.value,'credential'),
       connect_native_field_v1(i.value,'key'),
       connect_native_field_v1(i.value,'device'),
       connect_native_field_v1(i.value,'endpoint'),
       connect_native_field_v1(i.value,'participant'),
       connect_native_field_v1(i.value,'epoch'),
       connect_native_field_v1(i.value,'generation'),
       connect_native_field_v1(i.value,'resources'),
       connect_native_field_v1(i.value,'expiry'),
       connect_native_field_v1(i.value,'reserve'),
       connect_native_field_v1(i.value,'started'),
       connect_native_field_v1(i.value,'effect'),
       connect_native_field_v1(i.value,'attempt'),
       connect_native_field_v1(i.value,'attempt_runtime')
  FROM json_each(connect_native_ids_v1('offer')) i;

CREATE TEMP VIEW current_native_stream_ops AS
SELECT operation_record_id, parent_record_id, credential_id, key_id, device_id, participant_id, membership_epoch, generation, resources_json, source_expires_at, closed, effect_started, effect_id, attempt_id, attempt_runtime FROM main.native_stream_operations
UNION ALL
SELECT i.value,
       connect_native_field_v1(i.value,'source'),
       connect_native_field_v1(i.value,'credential'),
       connect_native_field_v1(i.value,'key'),
       connect_native_field_v1(i.value,'device'),
       connect_native_field_v1(i.value,'participant'),
       connect_native_field_v1(i.value,'epoch'),
       connect_native_field_v1(i.value,'generation'),
       connect_native_field_v1(i.value,'resources'),
       connect_native_field_v1(i.value,'expiry'),
       connect_native_field_v1(i.value,'closed'),
       connect_native_field_v1(i.value,'started'),
       connect_native_field_v1(i.value,'effect'),
       connect_native_field_v1(i.value,'attempt'),
       connect_native_field_v1(i.value,'attempt_runtime')
  FROM json_each(connect_native_ids_v1('stream')) i;

CREATE TEMP VIEW current_native_lifetimes AS
SELECT operation_record_id, connection_id, runtime_epoch, generation, retired FROM main.native_connection_lifetimes
UNION ALL
SELECT i.value,
       connect_native_field_v1(i.value,'connection'),
       connect_native_field_v1(i.value,'runtime'),
       connect_native_field_v1(i.value,'generation'),
       connect_native_field_v1(i.value,'retired')
  FROM json_each(connect_native_ids_v1('life')) i;

CREATE TEMP VIEW current_native_epochs AS
SELECT operation_record_id, runtime_epoch FROM main.native_offer_runtime_admissions
UNION ALL
SELECT i.value,
       connect_native_field_v1(i.value,'runtime')
  FROM json_each(connect_native_ids_v1('offer')) i;

CREATE TEMP VIEW current_native_original_sources AS
 SELECT n.operation_record_id,n.preparation_record_id,n.credential_id,n.key_id,n.device_id,n.endpoint_id,n.participant_id,n.membership_epoch,n.generation,n.resources_json,n.source_expires_at,n.terminal_reserve,n.attempt_id,n.attempt_runtime,n.effect_id,n.effect_started,o.record_id,o.operation_id,o.owner_id,o.tenant_id,o.conversation_id,o.session_id,o.connection_id,o.expected_revision,o.state
 FROM current_native_admissions n JOIN current_native_operations o ON o.record_id=n.operation_record_id
 UNION ALL SELECT * FROM main.native_original_admission_sources WHERE preparation_record_id IS NULL;

CREATE TEMP VIEW current_native_rotations AS
 SELECT * FROM main.native_media_credential_bindings
 UNION ALL SELECT value->>'$.id',
        value->>'$.parent_record_id',
        value->>'$.refresh_id',
        value->>'$.runtime_epoch',
        value->>'$.epoch',
        value->>'$.previous_credential_id',
        value->>'$.credential_id',
        value->>'$.key_id',
        value->>'$.device_id',
        value->>'$.source_expires_at',
        value->>'$.stream_revision',
        value->>'$.snapshot_json',
        value->>'$.started',
        value->>'$.state',
        CASE WHEN value->>'$.state'='applied' THEN (value->>'$.epoch')+1 END,
        value->>'$.created_at',
        value->>'$.observed_at'
 FROM json_each(connect_native_rotations_v1());

CREATE TEMP VIEW current_native_sources AS
 SELECT n.operation_record_id,n.preparation_record_id,COALESCE(b.credential_id,n.credential_id) credential_id,
 COALESCE(b.key_id,n.key_id) key_id,COALESCE(b.device_id,n.device_id) device_id,
 n.endpoint_id,n.participant_id,n.membership_epoch,n.generation,n.resources_json,
 COALESCE(b.source_expires_at,n.source_expires_at) source_expires_at,
 n.terminal_reserve,n.attempt_id,n.attempt_runtime,n.effect_id,n.effect_started,n.record_id,n.operation_id,
 n.owner_id,n.tenant_id,n.conversation_id,n.session_id,n.connection_id,n.expected_revision,n.state
 FROM current_native_original_sources n LEFT JOIN current_native_rotations b
 ON b.parent_record_id=n.operation_record_id AND b.runtime_epoch=n.attempt_runtime AND b.state='applied'
 AND b.epoch=(SELECT max(epoch) FROM current_native_rotations latest WHERE latest.parent_record_id=n.operation_record_id AND latest.runtime_epoch=n.attempt_runtime AND latest.state='applied');

CREATE TEMP VIEW current_native_offers AS
 SELECT connection_id,runtime_connection_id,operation_id,credential_id,offer_json,created_at FROM main.connection_offers
 UNION ALL SELECT * FROM prepared_native_offers;
CREATE TEMP VIEW current_native_connections AS
 SELECT id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,
       COALESCE(connect_native_field_v1(id,'media.generation'),generation) AS generation,
       replaces,COALESCE(connect_native_field_v1(id,'media.state'),state) AS state,
       COALESCE(connect_native_field_v1(id,'media.revision'),revision) AS revision,
       CASE WHEN connect_native_field_v1(id,'media.state') IS NULL THEN observed_runtime_id ELSE connect_native_field_v1(id,'media.runtime') END AS observed_runtime_id,
       CASE WHEN connect_native_field_v1(id,'media.state') IS NULL THEN observed_at ELSE connect_native_field_v1(id,'media.at') END AS observed_at,
       CASE WHEN connect_native_field_v1(id,'media.state') IS NULL THEN readiness_json ELSE connect_native_field_v1(id,'media.readiness') END AS readiness_json
 FROM (SELECT * FROM main.connections UNION ALL SELECT * FROM prepared_native_connections UNION ALL SELECT * FROM issued_sip_connections);

CREATE TEMP VIEW current_native_data_messages AS
SELECT operation_record_id, message_id, source_stream_revision FROM main.native_data_messages
UNION ALL
SELECT i.value, connect_native_field_v1(i.value,'data.message'), connect_native_field_v1(i.value,'data.revision')
  FROM json_each(connect_native_ids_v1('data')) i;

CREATE TEMP VIEW current_native_data_recipients AS
SELECT operation_record_id, participant_id, identity_id, membership_epoch, member_json FROM main.native_data_recipients
UNION ALL
SELECT i.value, json_extract(m.value,'$.participant_id'), json_extract(m.value,'$.identity_id'),
       json_extract(m.value,'$.membership_epoch'), m.value
  FROM json_each(connect_native_ids_v1('data')) i, json_each(connect_native_field_v1(i.value,'data.members')) m;
