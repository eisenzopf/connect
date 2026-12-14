-- Session topology advances independently of Conversation membership.
-- NULL means the Session has not issued a typed invitation.
ALTER TABLE durable_sessions ADD COLUMN invitation_revision INTEGER;
ALTER TABLE durable_sessions ADD COLUMN invitation_terminal_op_k INTEGER;

-- An issuer and each invited appearance are captured once at issue. A reply
-- or cancellation may fill resolved_op_k once. The next invitation, even to
-- the same principal and epoch, has its own immutable issuing operation.
CREATE TABLE durable_session_invitees (
 issue_op_k INTEGER NOT NULL,
 principal_k INTEGER NOT NULL,
 session_k INTEGER NOT NULL,
 participant_id TEXT NOT NULL,
 epoch INTEGER NOT NULL,
 issued_revision INTEGER NOT NULL,
 invitation_id TEXT,
 resolved_op_k INTEGER,
 PRIMARY KEY(issue_op_k,principal_k)
) WITHOUT ROWID;
-- Exactly one issuer per invocation. Only the initial issuer is a new
-- appearance. A later issuer may have its own unresolved invitation.
CREATE UNIQUE INDEX durable_invitation_name ON durable_session_invitees(invitation_id) WHERE invitation_id IS NOT NULL;
CREATE UNIQUE INDEX durable_session_first_invite ON durable_session_invitees(session_k)
 WHERE invitation_id IS NOT NULL AND issued_revision=0;
CREATE INDEX durable_session_latest ON durable_session_invitees(session_k,principal_k,issue_op_k DESC)
 WHERE invitation_id IS NULL OR issued_revision=0;
CREATE INDEX durable_session_resolved ON durable_session_invitees(resolved_op_k) WHERE resolved_op_k IS NOT NULL;
