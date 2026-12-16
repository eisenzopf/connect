-- The effective receiver revision belongs to the confirmed handoff generation.
-- Keep the original connection and lifetime predicates intact.
DROP TRIGGER native_dtmf_source_binding;
CREATE TRIGGER native_dtmf_source_binding BEFORE INSERT ON native_dtmf_sources
 WHEN NOT EXISTS(SELECT 1 FROM operations o JOIN native_stream_operations n ON n.operation_record_id=o.record_id
 JOIN operation_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
 JOIN connections c ON c.id=o.connection_id JOIN native_connection_lifetimes l ON l.operation_record_id=n.parent_record_id
 JOIN peer_signing_keys signing ON signing.key_id=n.key_id
 WHERE o.record_id=NEW.operation_record_id AND o.command_type='dtmf.send' AND o.state='preparing'
 AND o.cancel_requested=0 AND n.closed=0 AND n.effect_started=1 AND e.state='submitting'
 AND n.attempt_runtime=NEW.runtime_epoch AND o.worker_runtime=n.attempt_runtime AND o.lease_owner=n.attempt_id
 AND l.runtime_epoch=n.attempt_runtime AND l.generation=n.generation AND l.retired=0
 AND c.generation=n.generation AND c.observed_runtime_id=n.attempt_runtime AND c.state IN ('ready','active')
 AND json_type(NEW.observation_json,'$.envelope_id')='text' AND length(json_extract(NEW.observation_json,'$.envelope_id')) BETWEEN 1 AND 128
 AND json_extract(NEW.observation_json,'$.stream_revision')=connect_observed_stream_v1(c.id,c.generation,c.observed_runtime_id,json_extract(c.readiness_json,'$.stream_revision'))
 AND json_type(NEW.observation_json,'$.credential_revision')='integer' AND json_extract(NEW.observation_json,'$.credential_revision') BETWEEN 1 AND 9007199254740991
 AND json_extract(NEW.observation_json,'$.signing_key_id')=n.key_id
 AND json_extract(NEW.observation_json,'$.signing_algorithm')=signing.algorithm
 AND unixepoch(json_extract(NEW.observation_json,'$.received_at')) BETWEEN o.created_at AND o.expires_at
 AND NEW.sealed=0)
 BEGIN SELECT RAISE(ABORT,'native DTMF source binding mismatch'); END;
DROP TRIGGER native_media_credential_binding_insert;
CREATE TRIGGER native_media_credential_binding_insert BEFORE INSERT ON native_media_credential_bindings
 WHEN NEW.started!=0 OR NEW.state!='prepared' OR NEW.observed_at IS NOT NULL OR NOT EXISTS(
 SELECT 1 FROM native_connection_lifetimes life
 JOIN connections c ON c.id=life.connection_id
 JOIN native_original_admission_sources n ON n.operation_record_id=life.operation_record_id
 JOIN credentials old ON old.id=NEW.previous_credential_id
 JOIN credentials next ON next.id=NEW.credential_id AND next.identity_id=old.identity_id
 JOIN peer_signing_keys key ON key.key_id=NEW.key_id AND key.identity_id=next.identity_id AND key.device_id=NEW.device_id
 JOIN credential_signing_keys first ON first.credential_id=old.id AND first.key_id=key.key_id
 JOIN credential_signing_keys last ON last.credential_id=next.id AND last.key_id=key.key_id
 WHERE life.operation_record_id=NEW.parent_record_id AND life.runtime_epoch=NEW.runtime_epoch AND life.retired=0
 AND c.generation=life.generation AND c.observed_runtime_id=life.runtime_epoch AND c.identity_id=next.identity_id
 AND n.state='completed' AND n.attempt_runtime=NEW.runtime_epoch AND n.key_id=NEW.key_id AND n.device_id=NEW.device_id
 AND NEW.previous_credential_id=COALESCE((SELECT credential_id FROM native_media_credential_bindings prior WHERE prior.parent_record_id=NEW.parent_record_id AND prior.state='applied' ORDER BY epoch DESC LIMIT 1),n.credential_id)
 AND c.state IN ('ready','active') AND connect_observed_stream_v1(c.id,c.generation,c.observed_runtime_id,json_extract(c.readiness_json,'$.stream_revision'))=NEW.stream_revision
 AND old.revoked=0 AND old.expires_at>NEW.created_at AND next.revoked=0 AND next.expires_at>=NEW.source_expires_at
 AND key.revoked=0 AND key.not_before<=NEW.created_at AND key.expires_at>=NEW.source_expires_at
 AND NEW.source_expires_at>NEW.created_at
 AND NEW.epoch=COALESCE((SELECT max(epoch) FROM native_media_credential_bindings b WHERE b.parent_record_id=NEW.parent_record_id AND b.state='applied'),0)+1)
 BEGIN SELECT RAISE(ABORT,'native credential rotation binding mismatch'); END;
PRAGMA user_version=160;
