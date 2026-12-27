-- Which copy takes the incoming calls of the shared provider and carrier
-- accounts, and since when. Only creating an installation and the operator's
-- takeover write it. Every backup and restore clears it in the copy.
ALTER TABLE installation ADD COLUMN provider_account_copy TEXT NOT NULL DEFAULT '';
ALTER TABLE installation ADD COLUMN provider_account_at INTEGER NOT NULL DEFAULT 0;
PRAGMA user_version=165;
