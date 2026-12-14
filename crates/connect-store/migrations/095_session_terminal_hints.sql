-- Fresh installations capture original audience epochs on the terminal
-- fact itself. No additional per-recipient table or trigger write.
ALTER TABLE session_terminal_facts ADD COLUMN audience_json TEXT NOT NULL
 CHECK(json_valid(audience_json) AND json_type(audience_json)='array');
PRAGMA user_version=95;
