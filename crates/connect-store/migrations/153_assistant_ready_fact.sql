-- Only an original journal delivery addressed to the physical peer proves
-- this destination. The context owner may be another authorized participant.
-- The live native lease and the route are checked by the reservation writer.
CREATE TRIGGER native_assistant_provider_binding BEFORE INSERT ON native_assistant_providers
 WHEN NOT EXISTS (
  SELECT 1 FROM journal j
  JOIN context_deliveries d ON d.id=NEW.delivery_id AND d.conversation_id=j.conversation_id
  JOIN sessions s ON s.id=d.session_id AND s.conversation_id=d.conversation_id
  JOIN credentials k ON k.id=NEW.context_credential_id AND k.identity_id=d.owner_id
  JOIN endpoints e ON e.id=NEW.endpoint_id AND e.identity_id=j.recipient
  JOIN participants p ON p.conversation_id=j.conversation_id AND p.identity_id=j.recipient
    AND p.participant_id=j.recipient_participant_id AND p.membership_epoch=j.recipient_epoch
  JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id
  WHERE j.sequence=NEW.ready_sequence AND j.kind='connection_ready'
    AND d.owner_id=NEW.owner_id AND d.provider='vapi' AND d.state='pending'
    AND e.transport='vapi-voice' AND e.verification_state='verified'
    AND p.active=1 AND i.revoked=0 AND p.kind='ai' AND i.kind='ai'
    AND json_extract(j.source_json,'$.kind')='connect-native-runtime'
    AND json_extract(j.source_json,'$.correlation_id')=NEW.connection_id
    AND json_extract(j.data_json,'$.source_kind')='session'
    AND json_extract(j.data_json,'$.source_id')=s.id
    AND json_extract(j.data_json,'$.identity_id')=p.identity_id
    AND json_extract(j.data_json,'$.participant_id')=p.participant_id
    AND json_extract(j.data_json,'$.connection.session_id')=s.id
    AND json_extract(j.data_json,'$.connection.connection_id')=NEW.connection_id
    AND json_extract(j.data_json,'$.connection.participant_id')=p.participant_id
    AND json_extract(j.data_json,'$.connection.membership_epoch')=p.membership_epoch
    AND json_extract(j.data_json,'$.connection.generation')=NEW.generation
    AND json_extract(j.data_json,'$.connection.state')='ready'
    AND json_extract(j.data_json,'$.connection.revision')=j.resource_revision
 )
 BEGIN SELECT RAISE(ABORT,'assistant provider requires original native binding'); END;
PRAGMA user_version=153;
