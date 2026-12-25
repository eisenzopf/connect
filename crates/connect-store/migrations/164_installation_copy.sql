-- One random name for this copy of the installation. Every backup and restore
-- writes a new one, so a queued effect can tell the installation that queued it
-- from a copy, even where the copy has the original's file number.
ALTER TABLE installation ADD COLUMN copy_id TEXT NOT NULL DEFAULT '';
UPDATE installation SET copy_id=lower(hex(randomblob(16)));
PRAGMA user_version=164;
