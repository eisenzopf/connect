-- Native peer media records retain their actual verified transport. Both
-- canonical native adapters obey the same current source/receipt constraints.
DROP TRIGGER consultation_join_binding;
CREATE TRIGGER consultation_join_binding BEFORE INSERT ON native_consultation_joins
 WHEN NOT EXISTS(SELECT 1 FROM operations o
 JOIN operation_members m ON m.operation_record_id=o.record_id AND m.participant_id=NEW.participant_id AND m.membership_epoch=NEW.membership_epoch
 JOIN credentials k ON k.id=NEW.delegate_credential_id AND k.identity_id=m.identity_id AND k.revoked=0
 JOIN endpoints e ON e.id=NEW.endpoint_id AND e.identity_id=m.identity_id AND e.revision=NEW.endpoint_revision AND e.transport IN ('quic','webtransport') AND e.verification_state='verified'
 WHERE o.record_id=NEW.operation_record_id AND o.command_type='session.consult' AND o.state='accepted' AND o.digest=NEW.original_digest AND o.expected_revision=NEW.base_revision
 AND NEW.invite_operation_id GLOB 'pvj_*_invite'
 AND NEW.accept_operation_id=substr(NEW.invite_operation_id,1,length(NEW.invite_operation_id)-6)||'accept')
 BEGIN SELECT RAISE(ABORT,'consultation join requires original source and both receipts'); END;
PRAGMA user_version=111;
