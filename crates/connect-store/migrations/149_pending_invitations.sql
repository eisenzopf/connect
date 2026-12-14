-- Fresh state only. Derive pending ownership from the last immutable target
-- in this exact presence. Never compare UUIDs, wall time or mutable receipts.
CREATE INDEX session_invitation_latest ON session_invitation_targets(
 session_id,participant_id,membership_epoch,invitation_k DESC
);
-- The primary key also contains every former epoch. Cancellation only
-- visits outstanding invitations, even after a long sequence of departures.
CREATE INDEX session_pending_presence ON session_participants(
 session_id,participant_id,membership_epoch
) WHERE state='invited';
CREATE VIEW pending_session_invitations AS
 SELECT p.session_id,p.participant_id,p.membership_epoch,t.source_id
 FROM session_participants p
 JOIN session_invitation_targets t ON t.invitation_k=(
   SELECT newest.invitation_k FROM session_invitation_targets newest
   WHERE newest.session_id=p.session_id AND newest.participant_id=p.participant_id
     AND newest.membership_epoch=p.membership_epoch
   ORDER BY newest.invitation_k DESC LIMIT 1
 )
 WHERE p.state='invited';

CREATE TRIGGER session_invitation_cancellation_binding BEFORE INSERT ON session_invitation_cancellations
 WHEN NOT EXISTS(
   SELECT 1 FROM session_invitation_sources s JOIN pending_session_invitations p
     ON p.session_id=s.session_id AND p.source_id=s.id
   WHERE s.id=NEW.source_id AND p.participant_id=NEW.participant_id AND p.membership_epoch=NEW.membership_epoch
 )
 BEGIN SELECT RAISE(ABORT,'cancellation requires the latest pending target'); END;
PRAGMA user_version=149;
