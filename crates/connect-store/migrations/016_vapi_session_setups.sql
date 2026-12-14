-- A callback listener is ephemeral; its original task binding is not.
-- NULL marks an older task-created session whose private setup cannot be
-- reconstructed from the database. Require a new leg, never guess its intent.
CREATE TABLE vapi_session_setups (
 session_id TEXT PRIMARY KEY,
 nonce TEXT UNIQUE,
 binding_json TEXT
);
PRAGMA user_version=16;
