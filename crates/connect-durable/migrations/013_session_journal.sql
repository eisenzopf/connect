-- One ordered writer owns the facts and each exact delivery.
-- An original carries mutation_id and digest exactly once. Later phases
-- point to it via original_seq. An immediate result is its own original.
CREATE TABLE durable_journal_facts (
    seq              INTEGER PRIMARY KEY,
    tenant_k         INTEGER NOT NULL,
    conversation_k   INTEGER,
    session_k        INTEGER,
    subject_kind     INTEGER NOT NULL,
    subject_k        INTEGER NOT NULL,
    revision         INTEGER,
    kind             INTEGER NOT NULL,
    format_version   INTEGER NOT NULL,
    occurred_ms      INTEGER NOT NULL,
    actor_k          INTEGER NOT NULL,
    mutation_id      TEXT,
    digest           BLOB,
    original_seq     INTEGER NOT NULL,
    attempt_seq      INTEGER,
    terminal         INTEGER NOT NULL,
    body             BLOB NOT NULL
) STRICT;
-- The tenant and original owner select the mutation namespace. The ID is
-- shared across verbs. A changed verb or digest under that ID conflicts.
CREATE UNIQUE INDEX journal_original ON durable_journal_facts(tenant_k, actor_k, mutation_id)
    WHERE mutation_id IS NOT NULL;
CREATE UNIQUE INDEX journal_terminal ON durable_journal_facts(original_seq)
    WHERE terminal=1;
CREATE INDEX journal_phases ON durable_journal_facts(original_seq, seq);
CREATE INDEX journal_conversation ON durable_journal_facts(tenant_k, conversation_k, seq)
    WHERE conversation_k IS NOT NULL;
CREATE INDEX journal_subject ON durable_journal_facts(tenant_k, subject_kind, subject_k, seq);
-- Kind 4 is a committed attempt and 5 is its definitive settlement.
-- Indeterminate observations use kind 6 and do not release the attempt.
CREATE UNIQUE INDEX journal_settled ON durable_journal_facts(attempt_seq)
    WHERE kind=5 AND attempt_seq IS NOT NULL;

-- One row per exact recipient of a public or private projection. A principal
-- appears once per fact. Only a credential-scoped event has a NULL epoch.
CREATE TABLE durable_journal_deliveries (
    seq              INTEGER NOT NULL,
    recipient_k      INTEGER NOT NULL,
    membership_epoch INTEGER,
    projection       INTEGER NOT NULL,
    PRIMARY KEY (seq, recipient_k)
) WITHOUT ROWID, STRICT;
-- One installation-wide recipient key. Pagination can skip unrelated calls.
CREATE INDEX journal_inbox ON durable_journal_deliveries(recipient_k, seq);
