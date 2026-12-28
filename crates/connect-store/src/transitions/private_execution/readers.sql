-- Keep the admitted parent as the stable reference. Only the installed
-- journal supplies live progress and worker custody for a private attempt.
-- Callers add signed event offsets once when projecting the public revision.
-- Adapter predicates consume the immutable parent held by the runtime.
-- Candidate and status lookups do not create, update or load an SQL parent.
CREATE TEMP VIEW private_execution_roots AS
 SELECT record_id,tenant_id,owner_id,operation_id,digest,command_type,conversation_id,session_id,
        connection_id,expected_revision,intent_json,state,revision,result_json,problem_json,tombstoned,
        worker_generation,lease_owner,lease_expires_at,created_at,updated_at,expires_at,ledger_version,
        worker_runtime,worker_cleanup,cancel_requested
 FROM current_native_operations
 UNION ALL SELECT * FROM issued_sip_child_operations
 UNION ALL
 SELECT i.value,connect_handoff_basis_v1(i.value,'tenant'),connect_handoff_basis_v1(i.value,'issuer'),
        connect_handoff_basis_v1(i.value,'operation'),connect_handoff_basis_v1(i.value,'digest'),
        connect_handoff_basis_v1(i.value,'command'),connect_handoff_basis_v1(i.value,'conversation'),
        connect_handoff_basis_v1(i.value,'session'),connect_handoff_basis_v1(i.value,'connection'),
        connect_handoff_basis_v1(i.value,'expected'),connect_handoff_basis_v1(i.value,'intent'),
        connect_handoff_basis_v1(i.value,'state'),connect_handoff_basis_v1(i.value,'revision'),
        NULL,connect_handoff_basis_v1(i.value,'problem'),0,0,NULL,NULL,
        connect_handoff_basis_v1(i.value,'created'),connect_handoff_basis_v1(i.value,'updated'),
        connect_handoff_basis_v1(i.value,'expires'),1,NULL,0,connect_handoff_basis_v1(i.value,'cancelled')
 FROM json_each(connect_handoff_records_v1()) i
 WHERE connect_handoff_basis_v1(i.value,'command') IN ('session.consult','session.consult.return');
CREATE TEMP VIEW private_execution_operations AS
 SELECT record_id,tenant_id,owner_id,operation_id,digest,command_type,
        conversation_id,session_id,connection_id,expected_revision,intent_json,
        CASE WHEN command_type IN ('session.consult','session.consult.return') AND state IN ('accepted','preparing')
             THEN COALESCE(connect_private_execution_v1(record_id,'state'),state) ELSE state END AS state,
        revision,result_json,
        CASE WHEN command_type IN ('session.consult','session.consult.return')
             THEN COALESCE(problem_json,connect_private_execution_v1(record_id,'problem')) ELSE problem_json END AS problem_json,
        tombstoned,
        min(9007199254740991,worker_generation + CASE WHEN command_type IN ('session.consult','session.consult.return')
             THEN (connect_private_execution_v1(record_id,'attempt_id') IS NOT NULL) ELSE 0 END) AS worker_generation,
        CASE WHEN command_type IN ('session.consult','session.consult.return') AND state IN ('accepted','preparing')
             THEN COALESCE(connect_private_execution_v1(record_id,'attempt_id'),lease_owner) ELSE lease_owner END AS lease_owner,
        CASE WHEN command_type IN ('session.consult','session.consult.return') AND state IN ('accepted','preparing')
             AND worker_runtime IS NOT 'fenced'
             THEN COALESCE(connect_private_execution_v1(record_id,'until'),lease_expires_at) ELSE lease_expires_at END AS lease_expires_at,
        created_at,
        CASE WHEN command_type IN ('session.consult','session.consult.return')
             THEN max(updated_at,COALESCE(connect_private_execution_v1(record_id,'at'),updated_at)) ELSE updated_at END AS updated_at,
        expires_at,ledger_version,
        CASE WHEN command_type IN ('session.consult','session.consult.return') AND state IN ('accepted','preparing')
             AND worker_runtime IS NOT 'fenced'
             THEN COALESCE(connect_private_execution_v1(record_id,'worker'),worker_runtime) ELSE worker_runtime END AS worker_runtime,
        worker_cleanup,cancel_requested
 FROM private_execution_roots;
CREATE TEMP VIEW issued_native_consultations AS
 SELECT * FROM main.native_consultation_attempts
 UNION ALL
 SELECT record_id,
        connect_private_execution_v1(record_id,'attempt_id'),
        connect_private_execution_v1(record_id,'runtime_epoch'),
        connect_private_execution_v1(record_id,'credential_id'),
        connect_private_execution_v1(record_id,'effect_id'),
        connect_private_execution_v1(record_id,'source_expires_at'),
        connect_private_execution_v1(record_id,'selection_json'),
        connect_private_execution_v1(record_id,'plan_json'),
        connect_private_execution_v1(record_id,'plan_digest'),
        connect_private_execution_v1(record_id,'started'),
        connect_private_execution_v1(record_id,'applied_json'),
        connect_private_execution_v1(record_id,'decoded_audio_observed'),
        connect_private_execution_v1(record_id,'media_failure')
 FROM private_execution_roots WHERE command_type='session.consult'
 AND connect_private_execution_v1(record_id,'version') IS NOT NULL;
CREATE TEMP VIEW issued_native_returns AS
 SELECT * FROM main.native_consultation_returns
 UNION ALL
 SELECT record_id,
        connect_private_execution_v1(record_id,'consultation_record_id'),
        connect_private_execution_v1(record_id,'credential_id'),
        connect_private_execution_v1(record_id,'runtime_epoch'),
        connect_private_execution_v1(record_id,'original_digest'),
        connect_private_execution_v1(record_id,'context_selection_json'),
        connect_private_execution_v1(record_id,'audience_json'),
        connect_private_execution_v1(record_id,'attempt_id'),
        connect_private_execution_v1(record_id,'effect_id'),
        connect_private_execution_v1(record_id,'plan_json'),
        connect_private_execution_v1(record_id,'selection_json'),
        connect_private_execution_v1(record_id,'plan_digest'),
        connect_private_execution_v1(record_id,'started'),
        connect_private_execution_v1(record_id,'applied_json')
 FROM private_execution_roots WHERE command_type='session.consult.return'
 AND connect_private_execution_v1(record_id,'version') IS NOT NULL;
CREATE TEMP VIEW issued_consultation_effects AS
 SELECT * FROM current_native_effects
 UNION ALL
 SELECT connect_private_execution_v1(record_id,'effect_id'),record_id,
        CASE command_type WHEN 'session.consult' THEN 'native-consultation' ELSE 'native-consultation-return' END,
        record_id,'none',
        CASE WHEN connect_private_execution_v1(record_id,'applied_json') IS NOT NULL THEN 'confirmed'
             WHEN connect_private_execution_v1(record_id,'started')=0 THEN
                   -- An abandoned preparation can have an independent live
                   -- provider. The parent remains unknown until that provider
                   -- closes, but this never-started effect is already over.
                   CASE WHEN state IN ('cancelled','failed','unknown') THEN 'cancelled' ELSE 'prepared' END
             WHEN state IN ('unknown','interrupted') THEN 'unknown'
             ELSE 'submitting' END,
        connect_private_execution_v1(record_id,'started'),NULL,NULL,
        connect_private_execution_v1(record_id,'started'),NULL
 FROM private_execution_operations WHERE command_type IN ('session.consult','session.consult.return')
 AND connect_private_execution_v1(record_id,'effect_id') IS NOT NULL;
-- The one answer to "is this private talk over, and the call public again":
-- somebody's confirmed return, or the server's own recorded end.
CREATE TEMP VIEW restored_consultations AS
 SELECT r.consultation_record_id AS operation_record_id,r.runtime_epoch,o.updated_at AS restored_at
 FROM issued_native_returns r
 JOIN issued_consultation_effects e ON e.id=r.effect_id AND e.state='confirmed'
 JOIN private_execution_operations o ON o.record_id=r.operation_record_id
 WHERE r.applied_json IS NOT NULL
 UNION ALL
 SELECT record_id,connect_private_execution_v1(record_id,'runtime_epoch'),
        connect_private_execution_v1(record_id,'ended_at')
 FROM private_execution_roots WHERE command_type='session.consult'
 AND connect_private_execution_v1(record_id,'ended_at') IS NOT NULL;
CREATE TEMP VIEW unsettled_transition_operations AS
 SELECT operation_record_id FROM main.unsettled_transition_operations
 UNION ALL SELECT record_id FROM private_execution_roots
 WHERE command_type IN ('session.consult','session.consult.return')
 AND connect_private_execution_v1(record_id,'started')=1;
CREATE TEMP VIEW native_private_content_floors AS
 SELECT connection_id,primary_connection_id AS partner_connection_id,operation_record_id,audience_json,1 AS is_candidate FROM consultation_candidate_bindings
 UNION ALL
 SELECT l.primary_connection_id,l.connection_id,l.operation_record_id,l.audience_json,0
 FROM consultation_candidate_bindings l JOIN issued_native_consultations n ON n.operation_record_id=l.operation_record_id
 JOIN private_execution_operations o ON o.record_id=l.operation_record_id JOIN issued_consultation_effects e ON e.id=n.effect_id
 WHERE o.state IN ('preparing','ready','committing','completed','unknown','interrupted')
 AND e.state IN ('prepared','submitting','confirmed','unknown')
 AND NOT EXISTS(SELECT 1 FROM restored_consultations r WHERE r.operation_record_id=l.operation_record_id)
 AND NOT EXISTS(SELECT 1 FROM native_private_lifetimes v WHERE v.operation_record_id=l.operation_record_id AND v.restored_at IS NOT NULL);
