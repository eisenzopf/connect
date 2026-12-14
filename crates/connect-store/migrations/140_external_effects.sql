-- Fresh schema initialization only: older stores are refused, never upgraded.
-- Effects that leave the process (assistant-provider voice create/cleanup/
-- observation and the first SIP INVITE with its local cleanup) move to one
-- table. One INSERT before submission, one UPDATE when the provider answers.
-- A row is never resubmitted: restart reconciles 'submitting' to 'unknown'
-- or to a status-query answer. Live tables that name these rows are rebuilt.
CREATE TABLE external_effects (
 id TEXT PRIMARY KEY,
 operation_record_id TEXT NOT NULL,
 provider TEXT NOT NULL,
 idempotency_key TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('submitting','confirmed','failed','unknown')),
 provider_ref TEXT,
 observation_json TEXT CHECK(observation_json IS NULL OR json_valid(observation_json)),
 created_at INTEGER NOT NULL,
 updated_at INTEGER NOT NULL,
 UNIQUE(provider, idempotency_key)
);
CREATE INDEX external_effects_operation ON external_effects(operation_record_id,id);
-- No trigger re-checks this table: external_effects::begin/settle are its
-- only writer and refuse identity changes, re-entry to submitting and
-- changes to terminal evidence.
DROP TABLE provider_session_voice;
CREATE TABLE provider_session_voice (
 id TEXT PRIMARY KEY,
 invitation_record_id TEXT NOT NULL,
 caller_credential_id TEXT NOT NULL REFERENCES credentials(id),
 target_participant_id TEXT NOT NULL REFERENCES participants(participant_id),
 endpoint_id TEXT NOT NULL REFERENCES endpoints(id),
 source_json TEXT NOT NULL CHECK(json_valid(source_json) AND length(source_json)<=65536),
 policy_json TEXT NOT NULL CHECK(json_valid(policy_json) AND length(policy_json)<=8192),
 projection_json TEXT NOT NULL CHECK(json_valid(projection_json) AND length(projection_json)<=1048576),
 revision INTEGER NOT NULL DEFAULT 1 CHECK(revision BETWEEN 1 AND 9007199254740991),
 expires_at INTEGER NOT NULL,
 create_started INTEGER NOT NULL DEFAULT 0 CHECK(create_started IN (0,1)),
 create_effect_id TEXT UNIQUE REFERENCES external_effects(id),
 end_started INTEGER NOT NULL DEFAULT 0 CHECK(end_started IN (0,1)),
 end_effect_id TEXT UNIQUE REFERENCES external_effects(id),
 attempt_runtime TEXT,
 end_runtime TEXT,
 provider_id TEXT,
 control_url TEXT CHECK(control_url IS NULL OR length(control_url)<=4096),
 ended_reason TEXT CHECK(ended_reason IS NULL OR length(ended_reason)<=256),
 quarantine_json TEXT CHECK(quarantine_json IS NULL OR (json_valid(quarantine_json) AND length(quarantine_json)<=16384)),
 quarantined_at INTEGER,
 observed_at INTEGER,
 closed_at INTEGER, refusal_code TEXT CHECK(refusal_code IS NULL OR length(refusal_code) BETWEEN 1 AND 128), direction TEXT NOT NULL DEFAULT 'outbound' CHECK(direction IN ('inbound','outbound')), ingress_id TEXT REFERENCES provider_voice_ingress(id),
 CHECK((quarantine_json IS NULL)=(quarantined_at IS NULL)),
 CHECK((create_started=0 AND create_effect_id IS NULL AND attempt_runtime IS NULL)
 OR (create_started=1 AND create_effect_id IS NOT NULL AND attempt_runtime IS NOT NULL)),
 CHECK((end_started=0 AND end_effect_id IS NULL AND end_runtime IS NULL)
 OR (end_started=1 AND end_effect_id IS NOT NULL AND end_runtime IS NOT NULL AND provider_id IS NOT NULL AND create_started=1)),
 UNIQUE(invitation_record_id,target_participant_id)
);
CREATE UNIQUE INDEX provider_voice_resource_once ON provider_session_voice(
 json_extract(policy_json,'$.provider'),json_extract(policy_json,'$.route_reference'),
 json_extract(source_json,'$.route_owner_id'),provider_id) WHERE provider_id IS NOT NULL;
CREATE INDEX provider_voice_conversation ON provider_session_voice(json_extract(source_json,'$.request.conversation_id'),id);
CREATE TRIGGER provider_voice_source_binding BEFORE INSERT ON provider_session_voice
 -- The committed invitation id and frozen audience are checked by
 -- runtime_membership::invitation before this projection can be created.
 WHEN NOT EXISTS(SELECT 1 FROM credentials k
 JOIN participants a ON a.identity_id=k.identity_id AND a.active=1
 JOIN endpoints e ON e.id=NEW.endpoint_id JOIN participants p ON p.participant_id=NEW.target_participant_id AND p.identity_id=e.identity_id
 WHERE k.id=NEW.caller_credential_id AND a.participant_id=json_extract(NEW.source_json,'$.caller.participant_id')
 AND a.membership_epoch=json_extract(NEW.source_json,'$.caller.membership_epoch')
 AND a.conversation_id=p.conversation_id AND p.conversation_id=json_extract(NEW.source_json,'$.request.conversation_id')
 AND p.active=1 AND p.membership_epoch=json_extract(NEW.source_json,'$.target.membership_epoch')
 AND NEW.invitation_record_id=json_extract(NEW.source_json,'$.invitation_record_id')
 AND NEW.target_participant_id=json_extract(NEW.source_json,'$.target.participant_id')
 AND NEW.endpoint_id=json_extract(NEW.source_json,'$.endpoint_id') AND NEW.create_started=0 AND NEW.end_started=0)
 BEGIN SELECT RAISE(ABORT,'provider voice Session binding mismatch'); END;
CREATE TRIGGER provider_voice_binding_immutable BEFORE UPDATE ON provider_session_voice
 WHEN NEW.id!=OLD.id OR NEW.invitation_record_id!=OLD.invitation_record_id
 OR NEW.caller_credential_id!=OLD.caller_credential_id OR NEW.target_participant_id!=OLD.target_participant_id
 OR NEW.endpoint_id!=OLD.endpoint_id OR NEW.source_json!=OLD.source_json OR NEW.policy_json!=OLD.policy_json
 OR NEW.revision<OLD.revision
 OR NEW.expires_at!=OLD.expires_at OR NEW.create_started<OLD.create_started OR NEW.end_started<OLD.end_started
 OR (OLD.create_effect_id IS NOT NULL AND NEW.create_effect_id IS NOT OLD.create_effect_id)
 OR (OLD.end_effect_id IS NOT NULL AND NEW.end_effect_id IS NOT OLD.end_effect_id)
 OR (OLD.attempt_runtime IS NOT NULL AND NEW.attempt_runtime IS NOT OLD.attempt_runtime)
 OR (OLD.end_runtime IS NOT NULL AND NEW.end_runtime IS NOT OLD.end_runtime)
 OR (OLD.provider_id IS NOT NULL AND NEW.provider_id IS NOT OLD.provider_id)
 OR (OLD.quarantine_json IS NOT NULL AND NEW.quarantine_json IS NOT OLD.quarantine_json)
 OR (OLD.quarantined_at IS NOT NULL AND NEW.quarantined_at IS NOT OLD.quarantined_at)
 OR (OLD.closed_at IS NOT NULL AND NEW.closed_at IS NOT OLD.closed_at)
 BEGIN SELECT RAISE(ABORT,'provider voice binding is immutable'); END;
CREATE TRIGGER provider_voice_create_effect_binding BEFORE UPDATE OF create_effect_id ON provider_session_voice
 WHEN NEW.create_effect_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM external_effects e
 WHERE e.id=NEW.create_effect_id AND e.operation_record_id=NEW.invitation_record_id
 AND e.provider=json_extract(NEW.policy_json,'$.provider') AND e.idempotency_key=NEW.id)
 BEGIN SELECT RAISE(ABORT,'provider voice create effect mismatch'); END;
CREATE TRIGGER provider_voice_end_effect_binding BEFORE UPDATE OF end_effect_id ON provider_session_voice
 WHEN NEW.end_effect_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM external_effects e
 JOIN external_effects original ON original.id=NEW.create_effect_id AND original.provider=e.provider
 WHERE e.id=NEW.end_effect_id AND e.operation_record_id=NEW.invitation_record_id
 AND e.idempotency_key='cleanup_'||NEW.id)
 BEGIN SELECT RAISE(ABORT,'provider voice cleanup effect mismatch'); END;
CREATE TRIGGER provider_voice_retained BEFORE DELETE ON provider_session_voice
 BEGIN SELECT RAISE(ABORT,'provider voice identity remains reserved'); END;
CREATE TRIGGER provider_voice_assistant_binding BEFORE INSERT ON provider_session_voice
 WHEN NOT EXISTS(SELECT 1 FROM endpoints e JOIN identities i ON i.id=e.identity_id AND i.kind='ai' AND i.revoked=0
 JOIN devices d ON d.id=e.device_id AND d.identity_id=i.id AND d.revoked=0
 JOIN credentials k ON k.id=json_extract(NEW.policy_json,'$.assistant_credential_id') AND k.identity_id=i.id
 JOIN credentials parent ON parent.id=NEW.caller_credential_id AND parent.identity_id=i.id
 WHERE e.id=json_extract(NEW.policy_json,'$.assistant_endpoint_id') AND e.transport='vapi-voice'
 AND e.verification_state='verified' AND e.address=json_extract(NEW.policy_json,'$.assistant_id')
 AND e.secret_ref=json_extract(NEW.policy_json,'$.route_reference')
 AND e.route_owner_id=json_extract(NEW.source_json,'$.route_owner_id')
 AND e.revision=json_extract(NEW.source_json,'$.assistant_endpoint_revision')
 AND e.device_id=json_extract(NEW.source_json,'$.assistant_device_id'))
 BEGIN SELECT RAISE(ABORT,'provider assistant is not the owning AI Participant'); END;
CREATE TRIGGER provider_voice_direction_immutable BEFORE UPDATE OF direction,ingress_id ON provider_session_voice
 WHEN NEW.direction!=OLD.direction OR NEW.ingress_id IS NOT OLD.ingress_id
 BEGIN SELECT RAISE(ABORT,'provider call direction remains immutable'); END;
CREATE TRIGGER provider_voice_inbound_binding BEFORE INSERT ON provider_session_voice
 WHEN (NEW.direction='inbound')!=(NEW.ingress_id IS NOT NULL)
 OR (NEW.ingress_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM provider_voice_ingress i
 WHERE i.id=NEW.ingress_id AND i.policy_json=NEW.policy_json AND i.conversation_id=json_extract(NEW.source_json,'$.request.conversation_id')))
 BEGIN SELECT RAISE(ABORT,'provider incoming call ingress mismatch'); END;
CREATE TRIGGER provider_voice_quarantine_no_implicit_binding BEFORE UPDATE OF provider_id ON provider_session_voice
 WHEN OLD.provider_id IS NULL AND NEW.provider_id IS NOT NULL AND NEW.quarantine_json IS NOT NULL
 AND NOT EXISTS(SELECT 1 FROM provider_voice_quarantine_resolutions r WHERE r.call_id=NEW.id
 AND r.provider_id=NEW.provider_id AND r.quarantine_json=NEW.quarantine_json)
 BEGIN SELECT RAISE(ABORT,'provider quarantine requires explicit resolution'); END;
CREATE TRIGGER provider_voice_no_second_host BEFORE INSERT ON provider_session_voice
 WHEN EXISTS(SELECT 1 FROM initial_telephone_operations i
 WHERE i.parent_kind='invitation' AND i.parent_record_id=NEW.invitation_record_id
 AND i.target_participant_id=NEW.target_participant_id)
 BEGIN SELECT RAISE(ABORT,'Session target already has a telephone host'); END;
DROP TRIGGER provider_voice_resolution_binding;
CREATE TRIGGER provider_voice_resolution_binding BEFORE INSERT ON provider_voice_quarantine_resolutions
 WHEN NOT EXISTS(SELECT 1 FROM provider_session_voice p JOIN external_effects e ON e.id=p.create_effect_id
 WHERE p.id=NEW.call_id AND p.direction='outbound' AND p.provider_id IS NULL
 AND p.quarantine_json=NEW.quarantine_json AND p.closed_at IS NULL AND e.state='unknown'
 AND NEW.provider_id=json_extract(NEW.proof_json,'$.provider_id')
 AND NEW.provider_id=json_extract(NEW.proof_json,'$.observation.external_id')
 AND p.id=json_extract(NEW.proof_json,'$.observation.mutation_id')
 AND json_extract(NEW.proof_json,'$.observation.verification')='Reconciliation'
 AND json_extract(NEW.proof_json,'$.observation.state.Voice') IN ('Starting','Active','Ended','Failed','Uncertain')
 AND NOT EXISTS(SELECT 1 FROM provider_session_voice other WHERE other.id!=p.id
 AND other.provider_id=NEW.provider_id
 AND json_extract(other.policy_json,'$.provider')=json_extract(p.policy_json,'$.provider')
 AND json_extract(other.policy_json,'$.route_reference')=json_extract(p.policy_json,'$.route_reference')
 AND json_extract(other.source_json,'$.route_owner_id')=json_extract(p.source_json,'$.route_owner_id')))
 BEGIN SELECT RAISE(ABORT,'provider quarantine resolution lacks original correlated proof'); END;
DROP TABLE initial_telephone_operations;
CREATE TABLE initial_telephone_operations (
 operation_record_id TEXT PRIMARY KEY REFERENCES operations(record_id),
 -- A public invitation is recorded in the Session journal. The runtime
 -- checks its exact receipt and original target before admitting this row.
 parent_record_id TEXT NOT NULL CHECK(length(parent_record_id)>0),
 parent_kind TEXT NOT NULL CHECK(parent_kind IN ('invitation','consultation')),
 caller_credential_id TEXT NOT NULL REFERENCES credentials(id),
 target_participant_id TEXT NOT NULL REFERENCES participants(participant_id),
 endpoint_id TEXT NOT NULL REFERENCES endpoints(id),
 source_json TEXT NOT NULL CHECK(json_valid(source_json)),
 policy_json TEXT NOT NULL CHECK(json_valid(policy_json)),
 allocation_started INTEGER NOT NULL DEFAULT 0 CHECK(allocation_started IN (0,1)),
 attempt_id TEXT UNIQUE,
 attempt_runtime TEXT,
 runtime_connection_id TEXT UNIQUE,
 sip_call_id TEXT UNIQUE,
 signaling_started INTEGER NOT NULL DEFAULT 0 CHECK(signaling_started IN (0,1)),
 effect_id TEXT UNIQUE REFERENCES external_effects(id),
 CHECK((allocation_started=0 AND attempt_id IS NULL AND attempt_runtime IS NULL)
    OR (allocation_started=1 AND attempt_id IS NOT NULL AND attempt_runtime IS NOT NULL)),
 CHECK((runtime_connection_id IS NULL)=(sip_call_id IS NULL)),
 CHECK(runtime_connection_id IS NULL OR allocation_started=1),
 CHECK((signaling_started=0 AND effect_id IS NULL)
    OR (signaling_started=1 AND effect_id IS NOT NULL AND runtime_connection_id IS NOT NULL)),
 UNIQUE(parent_record_id,target_participant_id)
);
CREATE TRIGGER initial_telephone_binding BEFORE INSERT ON initial_telephone_operations
 WHEN NOT EXISTS(SELECT 1 FROM operations child
 LEFT JOIN operations parent ON NEW.parent_kind='consultation' AND parent.record_id=NEW.parent_record_id
 JOIN credentials caller ON caller.id=NEW.caller_credential_id AND caller.identity_id=child.owner_id AND caller.revoked=0
 JOIN connections conn ON conn.id=child.connection_id AND conn.session_id=child.session_id
 WHERE child.record_id=NEW.operation_record_id AND child.command_type='connection.offer'
 AND child.owner_id=json_extract(NEW.source_json,'$.caller.identity_id')
 AND child.conversation_id=json_extract(NEW.source_json,'$.conversation_id')
 AND child.session_id=json_extract(NEW.source_json,'$.session_id')
 AND json_extract(NEW.source_json,'$.parent.kind')=NEW.parent_kind AND json_extract(NEW.source_json,'$.parent.record_id')=NEW.parent_record_id
 AND ((NEW.parent_kind='invitation'
 AND json_extract(NEW.source_json,'$.parent.request.conversation_id')=child.conversation_id
 AND json_extract(NEW.source_json,'$.parent.request.session_id')=child.session_id
 AND json_extract(NEW.source_json,'$.target.participant_id')=NEW.target_participant_id
 AND json_extract(NEW.source_json,'$.target.identity_id')=conn.identity_id
 AND json_extract(NEW.source_json,'$.target.membership_epoch')=conn.membership_epoch
 AND json_extract(NEW.source_json,'$.endpoint_id')=NEW.endpoint_id)
 OR (NEW.parent_kind='consultation' AND child.owner_id=parent.owner_id AND child.tenant_id=parent.tenant_id
 AND child.conversation_id=parent.conversation_id AND child.session_id=parent.session_id AND parent.command_type='session.consult' AND parent.state='accepted' AND parent.lease_owner IS NULL AND parent.cancel_requested=0 AND NOT EXISTS(SELECT 1 FROM operation_effects f WHERE f.operation_record_id=parent.record_id) AND EXISTS(
 SELECT 1 FROM sip_consultation_reservations r WHERE r.operation_record_id=parent.record_id AND r.connection_id=child.connection_id AND r.credential_id=NEW.caller_credential_id AND r.original_digest=parent.digest
 AND r.policy_json=NEW.policy_json AND r.endpoint_id=NEW.endpoint_id AND r.participant_id=NEW.target_participant_id
 AND json_extract(NEW.source_json,'$.conversation_id')=parent.conversation_id AND json_extract(NEW.source_json,'$.session_id')=parent.session_id
 AND json_extract(NEW.source_json,'$.caller.identity_id')=parent.owner_id
 AND json_extract(NEW.source_json,'$.target.participant_id')=r.participant_id AND json_extract(NEW.source_json,'$.target.membership_epoch')=r.membership_epoch
 AND json_extract(NEW.source_json,'$.endpoint_id')=r.endpoint_id AND json_extract(NEW.source_json,'$.endpoint_revision')=r.endpoint_revision AND json_extract(NEW.source_json,'$.device_id')=r.device_id
 AND json_array_length(NEW.source_json,'$.audience')=2
 AND NOT EXISTS(SELECT 1 FROM json_each(NEW.source_json,'$.audience') a WHERE NOT EXISTS(
 SELECT 1 FROM json_each(r.audience_json) b WHERE json_extract(a.value,'$.identity_id')=json_extract(b.value,'$[0]') AND json_extract(a.value,'$.participant_id')=json_extract(b.value,'$[1]') AND json_extract(a.value,'$.membership_epoch')=json_extract(b.value,'$[2]')))
 AND (SELECT count(DISTINCT json_extract(a.value,'$.participant_id')) FROM json_each(NEW.source_json,'$.audience') a)=2
 AND json_extract(NEW.source_json,'$.parent.kind')='consultation' AND json_extract(NEW.source_json,'$.parent.record_id')=parent.record_id AND json_extract(NEW.source_json,'$.parent.connection_id')=child.connection_id)))
 AND conn.participant_id=NEW.target_participant_id AND conn.endpoint_id=NEW.endpoint_id
 AND conn.generation=1 AND conn.state='preparing' AND NEW.allocation_started=0)
 BEGIN SELECT RAISE(ABORT,'initial telephone source binding mismatch'); END;
CREATE TRIGGER initial_telephone_immutable BEFORE UPDATE ON initial_telephone_operations
 WHEN NEW.operation_record_id!=OLD.operation_record_id
 OR NEW.parent_record_id!=OLD.parent_record_id OR NEW.parent_kind!=OLD.parent_kind
 OR NEW.caller_credential_id!=OLD.caller_credential_id
 OR NEW.target_participant_id!=OLD.target_participant_id OR NEW.endpoint_id!=OLD.endpoint_id
 OR NEW.source_json!=OLD.source_json OR NEW.policy_json!=OLD.policy_json
 OR NEW.allocation_started<OLD.allocation_started OR NEW.signaling_started<OLD.signaling_started
 OR (OLD.attempt_id IS NOT NULL AND NEW.attempt_id IS NOT OLD.attempt_id)
 OR (OLD.attempt_runtime IS NOT NULL AND NEW.attempt_runtime IS NOT OLD.attempt_runtime)
 OR (OLD.runtime_connection_id IS NOT NULL AND NEW.runtime_connection_id IS NOT OLD.runtime_connection_id)
 OR (OLD.sip_call_id IS NOT NULL AND NEW.sip_call_id IS NOT OLD.sip_call_id)
 OR (OLD.effect_id IS NOT NULL AND NEW.effect_id IS NOT OLD.effect_id)
 BEGIN SELECT RAISE(ABORT,'initial telephone identity is immutable'); END;
CREATE TRIGGER initial_telephone_retained BEFORE DELETE ON initial_telephone_operations
 BEGIN SELECT RAISE(ABORT,'initial telephone attempt remains reserved'); END;
CREATE TRIGGER initial_telephone_no_second_host BEFORE INSERT ON initial_telephone_operations
 WHEN NEW.parent_kind='invitation' AND EXISTS(SELECT 1 FROM provider_session_voice p
 WHERE p.invitation_record_id=NEW.parent_record_id
 AND p.target_participant_id=NEW.target_participant_id)
 BEGIN SELECT RAISE(ABORT,'Session target already has a provider host'); END;
DROP TRIGGER initial_telephone_answer_binding;
CREATE TRIGGER initial_telephone_answer_binding BEFORE INSERT ON initial_telephone_answers
 WHEN NOT EXISTS(SELECT 1 FROM initial_telephone_operations n JOIN external_effects e ON e.id=n.effect_id
 WHERE n.operation_record_id=NEW.operation_record_id AND n.signaling_started=1
 AND e.state IN ('submitting','unknown','confirmed')
 AND n.runtime_connection_id=json_extract(NEW.observation_json,'$.runtime_connection_id')
 AND n.sip_call_id=json_extract(NEW.observation_json,'$.call_id')
 AND NEW.codec=json_extract(NEW.observation_json,'$.codec'))
 BEGIN SELECT RAISE(ABORT,'initial answer has no matching submitted dialog'); END;
DROP TRIGGER native_private_lifetime_binding;
CREATE TRIGGER native_private_lifetime_binding BEFORE INSERT ON native_private_lifetimes
 WHEN NEW.restored_at IS NOT NULL OR NOT EXISTS(
 SELECT 1 FROM native_consultation_attempts n
 JOIN consultation_candidate_bindings l ON l.operation_record_id=n.operation_record_id
 JOIN operations o ON o.record_id=n.operation_record_id
 JOIN operation_effects e ON e.id=n.effect_id
 WHERE n.operation_record_id=NEW.operation_record_id AND n.runtime_epoch=NEW.runtime_epoch
 AND l.runtime_epoch=n.runtime_epoch AND l.original_digest=o.digest
 AND l.primary_connection_id=o.connection_id
 AND n.selection_json=NEW.selection_json AND l.audience_json=NEW.audience_json
 AND n.started=1 AND n.applied_json IS NOT NULL AND n.decoded_audio_observed=1
 AND n.media_failure IS NULL AND e.state='confirmed'
 AND o.state IN ('committing','unknown')
 AND (l.candidate_kind='native' OR (l.candidate_kind='sip'
   AND json_array_length(NEW.selection_json,'$.private')=2
   AND EXISTS(SELECT 1 FROM json_each(NEW.selection_json,'$.private') selected
     JOIN initial_telephone_operations child ON child.operation_record_id=json_extract(selected.value,'$.record_id')
     JOIN operations call ON call.record_id=child.operation_record_id AND call.state='completed'
     JOIN initial_telephone_answers a ON a.operation_record_id=child.operation_record_id
     JOIN initial_telephone_private_acceptances own ON own.operation_record_id=child.operation_record_id
     JOIN external_effects observed ON observed.id=child.effect_id AND observed.state='confirmed'
     WHERE json_extract(selected.value,'$.source_kind')='private-initial-sip'
     AND json_extract(selected.value,'$.consultation_record_id')=l.operation_record_id
     AND json_extract(selected.value,'$.connection_id')=l.connection_id
     AND json_extract(selected.value,'$.generation')=1
     AND child.parent_kind='consultation' AND child.parent_record_id=l.operation_record_id
     AND child.attempt_runtime=n.runtime_epoch AND child.signaling_started=1
     AND call.connection_id=l.connection_id
     AND json_extract(selected.value,'$.runtime_connection_id')=child.runtime_connection_id
     AND json_extract(selected.value,'$.sip_call_id')=child.sip_call_id
     AND own.consultation_record_id=l.operation_record_id AND own.endpoint_id=l.endpoint_id
     AND own.endpoint_revision=l.endpoint_revision
     AND json_extract(selected.value,'$.endpoint_id')=own.endpoint_id
     AND json_extract(selected.value,'$.endpoint_revision')=own.endpoint_revision
     AND json_extract(selected.value,'$.endpoint_credential_id')=own.endpoint_credential_id
     AND json_extract(selected.value,'$.participant_id')=own.participant_id
     AND json_extract(selected.value,'$.membership_epoch')=own.membership_epoch
     AND a.accepted=1 AND a.acceptance_kind='private-connection' AND a.acceptance_record_id=child.operation_record_id
     AND a.connected_at IS NOT NULL AND a.retired_at IS NULL
     AND json_extract(a.connected_json,'$.private_audio')=1
     AND json_extract(a.connected_json,'$.private_consultation_record_id')=l.operation_record_id
     AND json_extract(a.connected_json,'$.connection_id')=l.connection_id
     AND json_extract(a.connected_json,'$.runtime_connection_id')=child.runtime_connection_id
     AND json_extract(a.connected_json,'$.call_id')=child.sip_call_id
     AND json_extract(a.connected_json,'$.stream_revision')=2)
   AND EXISTS(SELECT 1 FROM json_each(NEW.selection_json,'$.private') selected
     WHERE json_extract(selected.value,'$.connection_id')=l.primary_connection_id
     AND json_extract(selected.value,'$.source_kind') IS NULL))))
 BEGIN SELECT RAISE(ABORT,'private lifetime requires actual decoded typed application'); END;
-- The transition ledger's view of an external effect. Correlation, mode,
-- attempt and compensation are derived from the owning live rows, so the
-- operation record keeps one effect list across both tables.
CREATE VIEW external_operation_effects AS
 SELECT x.id, x.operation_record_id, x.provider, x.idempotency_key AS correlation_key,
 COALESCE(json_extract(x.observation_json,'$.idempotency'),'none') AS idempotency_mode,
 x.state, COALESCE(json_extract(x.observation_json,'$.attempt'),1) AS attempt,
 COALESCE(
  (SELECT p.create_effect_id FROM provider_session_voice p WHERE p.end_effect_id=x.id),
  (SELECT i.effect_id FROM initial_telephone_operations i WHERE x.provider='sip-initial'
   AND i.operation_record_id=x.operation_record_id AND x.id=x.operation_record_id||'-cleanup'),
  json_extract(x.observation_json,'$.compensates')) AS compensates_effect_id,
 1 AS submission_generation, x.provider_ref, x.observation_json
 FROM external_effects x;
DROP VIEW unsettled_transition_operations;
CREATE VIEW unsettled_transition_operations AS
 SELECT p.operation_record_id FROM private_provider_contexts p WHERE p.started=1 AND p.closed_at IS NULL
 UNION ALL
 SELECT e.operation_record_id FROM operation_effects e
 WHERE e.state IN ('submitting','unknown') OR (e.state='confirmed' AND e.compensates_effect_id IS NULL AND NOT EXISTS(
 SELECT 1 FROM operation_effects cleanup WHERE cleanup.compensates_effect_id=e.id AND cleanup.state='confirmed')) UNION ALL
 SELECT e.operation_record_id FROM external_operation_effects e
 WHERE e.state IN ('submitting','unknown') OR (e.state='confirmed' AND e.compensates_effect_id IS NULL AND NOT EXISTS(
 SELECT 1 FROM external_operation_effects cleanup WHERE cleanup.compensates_effect_id=e.id AND cleanup.state='confirmed'))
 UNION ALL
 SELECT n.parent_record_id FROM initial_telephone_operations n JOIN operations child ON child.record_id=n.operation_record_id
 JOIN connections conn ON conn.id=child.connection_id
 WHERE n.parent_kind='consultation' AND n.allocation_started=1 AND conn.state NOT IN ('retired','failed');
PRAGMA user_version=140;
