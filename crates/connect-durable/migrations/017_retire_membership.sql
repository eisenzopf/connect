-- The migrator checks that all five tables are empty in this transaction.
-- New writes use the authenticated directory and invitation journal subjects.
DROP TABLE durable_session_invitees;
DROP TABLE durable_sessions;
DROP TABLE durable_invitations;
DROP TABLE durable_members;
DROP TABLE durable_conversations;
