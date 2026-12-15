-- Session seq counts immutable facts. Add the ordinary allocation prefix
-- at this append, including gaps and retired rows. Never infer this order
-- from timestamps. A pre-upgrade snapshot must be replaced before catch-up.
ALTER TABLE durable_journal_facts ADD COLUMN ordinary_anchor INTEGER NOT NULL DEFAULT 0;
-- Resolve an installation cursor to the last Session prefix in one seek.
CREATE UNIQUE INDEX journal_position ON durable_journal_facts(seq + ordinary_anchor);
-- The integer primary key is the implicit tie-breaker for each prefix.
CREATE INDEX journal_prefix ON durable_journal_facts(ordinary_anchor);
