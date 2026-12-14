-- Fresh-schema boundary. Prior state requires an explicit backup/new state path.
CREATE TABLE session_control (
 session_id TEXT PRIMARY KEY,
 conversation_id TEXT NOT NULL,
 creator_participant_id TEXT NOT NULL,
 creator_membership_epoch INTEGER NOT NULL,
 intent TEXT NOT NULL CHECK(length(intent) BETWEEN 1 AND 128),
 capabilities_json TEXT NOT NULL CHECK(json_valid(capabilities_json)),
 codec_preferences_json TEXT CHECK(codec_preferences_json IS NULL OR json_valid(codec_preferences_json))
);
CREATE TABLE session_presence_capabilities (
 session_id TEXT NOT NULL,
 participant_id TEXT NOT NULL,
 membership_epoch INTEGER NOT NULL,
 capabilities_json TEXT NOT NULL CHECK(json_valid(capabilities_json)),
 PRIMARY KEY(session_id,participant_id,membership_epoch)
);
CREATE TABLE main_sessions (
 conversation_id TEXT PRIMARY KEY REFERENCES conversations(id),
 session_id TEXT NOT NULL UNIQUE
);
PRAGMA user_version=35;
