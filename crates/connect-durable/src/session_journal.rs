//! Append-only Session evidence on the installation's ordered worker.
//! The owner seals the payload, authority and audience before dispatch.
//! A link to durable evidence conveys no live grant or permission to retry.
use crate::check::{self, storage};
use crate::{Error, Reads, Result, Tx};
use rusqlite::{params, params_from_iter, Connection, Params, ToSql};
use std::collections::HashSet;

pub const MAX_FACTS: usize = 256;
pub const MAX_DELIVERIES: usize = 4096;
pub const FORMAT_VERSION: i64 = 1;
const DDL: &str = include_str!("../migrations/013_session_journal.sql");
const ORDER_DDL: &str = include_str!("../migrations/014_installation_order.sql");

/// A batch reference is a zero-based position in this call. It can only
/// point backwards to an Admission in the same scope. Reads always resolve
/// it to an Attempt carrying its durable original sequence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Phase {
    Immediate {
        mutation_id: String,
        digest: [u8; 32],
    },
    Admission {
        mutation_id: String,
        digest: [u8; 32],
    },
    Final {
        original_seq: i64,
    },
    Attempt {
        original_seq: i64,
    },
    BatchAttempt {
        admission: usize,
    },
    Settlement {
        original_seq: i64,
        attempt_seq: i64,
        terminal: bool,
    },
    Unknown {
        original_seq: i64,
        attempt_seq: i64,
    },
    Observation {
        original_seq: i64,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Delivery {
    pub recipient_k: i64,
    /// Absent only for a credential-scoped projection.
    pub membership_epoch: Option<i64>,
    pub projection: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Fact {
    pub tenant_k: i64,
    pub conversation_k: Option<i64>,
    pub session_k: Option<i64>,
    pub subject_kind: i64,
    pub subject_k: i64,
    pub revision: Option<i64>,
    /// The original principal, including on observations by other parties.
    pub actor_k: i64,
    pub occurred_ms: i64,
    pub phase: Phase,
    pub body: Vec<u8>,
    pub deliveries: Vec<Delivery>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub seq: i64,
    pub fact: Fact,
}

pub(crate) fn seed(c: &Connection, keys: &mut crate::keys::Keys) -> Result<()> {
    (keys.session_seq, keys.shared_journal) = c
        .query_row(
            "SELECT coalesce(max(seq),0),
                    EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='journal')
             FROM durable_journal_facts",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(storage)?;
    if keys.session_seq < 0 {
        return Err(Error::Storage);
    }
    Ok(())
}

/// Explicit Conversation close. The subject key is the Conversation, never
/// one of its owned Sessions (7) or a Session lifecycle observation (8).
pub const SUBJECT_CONVERSATION_CLOSE: i64 = 6;

/// Decision evidence keeps the target operation key until a complete
/// current-authority replay can be reconstructed independently.
pub const SUBJECT_DECISION: i64 = 9;
pub(crate) const PINNED_OPERATIONS: &str =
    "SELECT 1 FROM durable_journal_facts WHERE tenant_k=durable_operations.tenant_k
      AND subject_kind=9 AND subject_k=durable_operations.op_k";

/// Private retirement of a legacy result, indexed by its original identity.
pub const SUBJECT_EXPIRY: i64 = 10;

/// Private Session codec reconciliation, linked to the immutable policy.
pub const SUBJECT_CODEC: i64 = 11;

#[derive(Default)]
pub(crate) struct Retention {
    pub high: i64,
    pub count: i64,
    pub tenants: std::collections::HashMap<i64, i64>,
}

// Public mutation IDs forbid control characters. Use a disjoint, canonical
// representation for legacy binary keys in the STRICT TEXT journal column.
// Keep the printable case byte-for-byte for Store and Session collision checks.
pub(crate) fn expiry_key(id: &[u8]) -> Result<String> {
    use std::fmt::Write;
    check::key_bytes(id, "expiry key")?;
    if let Ok(text) = std::str::from_utf8(id) {
        if check::id(text, "expiry key").is_ok() {
            return Ok(text.to_owned());
        }
    }
    let mut encoded = String::from("\x01");
    for byte in id {
        write!(&mut encoded, "{byte:02x}").map_err(|_| Error::Storage)?;
    }
    Ok(encoded)
}

fn expiry_name(tenant: i64, actor: i64, key: &str) -> Result<crate::originals::Name> {
    use crate::originals::Name;
    let Some(hex) = key.strip_prefix('\x01') else {
        mutation(key)?;
        return Ok(Name::new(tenant, actor, key.as_bytes()));
    };
    let invalid = || Error::Invalid("binary expiry key");
    if !hex.is_ascii() || hex.len() % 2 != 0 || hex.len() > 2 * check::MAX_KEY_BYTES {
        return Err(invalid());
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(|_| invalid()))
        .collect::<Result<Vec<_>>>()?;
    if expiry_key(&bytes)? != key {
        return Err(invalid());
    }
    Ok(Name::new(tenant, actor, &bytes))
}

use crate::replacement_expiry::command as expiry_command;

pub fn verify_expiry(fact: &Fact) -> Result<()> {
    if fact.subject_kind != SUBJECT_EXPIRY
        || fact.session_k.is_some()
        || fact.conversation_k.is_some()
        || fact.revision.is_some()
        || !fact.deliveries.is_empty()
        || !matches!(fact.phase, Phase::Immediate { .. })
    {
        return Err(Error::Invalid("expiry scope"));
    }
    expiry_command(&fact.body)?;
    fact.validate()
}

/// Reject ambiguous old installations before allowing a live lookup.
/// No result body or authority is rebuilt from an operation name.
pub(crate) fn restore_names(
    c: &Connection,
    after: i64,
    shared: bool,
    names: &mut crate::originals::Originals,
) -> Result<Retention> {
    use crate::originals::{Name, Owner};
    let mut retained = Retention::default();
    let mut sql=String::from("SELECT b.tenant_k,b.actor_k,b.mutation_id,b.subject_kind,b.subject_k,
        CASE WHEN b.subject_kind=?2 THEN b.body END,b.digest,b.kind,b.format_version,
        CASE WHEN b.subject_kind=?2 THEN b.conversation_k IS NULL AND b.session_k IS NULL AND b.revision IS NULL
        AND b.original_seq=b.seq AND b.attempt_seq IS NULL AND b.terminal=1
        AND NOT EXISTS(SELECT 1 FROM durable_journal_deliveries d WHERE d.seq=b.seq) END,");
    sql.push_str(if shared {
        crate::provisioning::STORE_DISJOINT
    } else {
        "1"
    });
    sql.push_str(" FROM durable_journal_facts b WHERE b.seq>?1 AND b.mutation_id IS NOT NULL");
    let mut query = c.prepare(&sql).map_err(storage)?;
    let mut rows = query
        .query(params![after, SUBJECT_EXPIRY])
        .map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        if !row.get::<_, bool>(10).map_err(storage)? {
            return Err(Error::Conflict("ambiguous Store operation owner"));
        }
        let id = row
            .get_ref(2)
            .map_err(storage)?
            .as_str()
            .map_err(|_| Error::Storage)?;
        let expiry = row.get::<_, i64>(3).map_err(storage)? == SUBJECT_EXPIRY;
        let (tenant, actor) = (row.get(0).map_err(storage)?, row.get(1).map_err(storage)?);
        let name = if expiry {
            expiry_name(tenant, actor, id)?
        } else {
            mutation(id)?;
            Name::new(tenant, actor, id.as_bytes())
        };
        let owner = if expiry {
            let op: i64 = row.get(4).map_err(storage)?;
            if op <= 0
                || row.get::<_, i64>(7).map_err(storage)? != 1
                || row.get::<_, i64>(8).map_err(storage)? != FORMAT_VERSION
                || !row.get::<_, bool>(9).map_err(storage)?
            {
                return Err(Error::Invalid("invalid expiry record"));
            }
            let body = row
                .get_ref(5)
                .map_err(storage)?
                .as_blob()
                .map_err(|_| Error::Storage)?;
            let command = expiry_command(body)?;
            let digest = row.get(6).map_err(storage)?;
            if let Some(witness) = names.retired.verify(name, op, digest, body)? {
                names.retired.restore(name, witness);
            }
            retained.count += 1;
            *retained
                .tenants
                .entry(row.get::<_, i64>(0).map_err(storage)?)
                .or_default() += 1;
            retained.high = retained.high.max(op);
            Owner::Expired(Box::new((command, digest)))
        } else {
            Owner::Journal
        };
        names.restore(name, owner)?;
    }
    Ok(retained)
}

/// Reject missing or modified indexes as well as torn tables. A named
/// non-unique replacement must never silently defeat replay protection.
pub(crate) fn verify_schema(c: &Connection, version: i64) -> Result<()> {
    fn normalized(sql: &str) -> String {
        sql.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace(" ,", ",")
    }
    fn statements(sql: &str) -> String {
        sql.lines()
            .filter(|s| !s.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n")
    }
    let mut ddl = statements(DDL);
    if version >= 14 {
        // SQLite records ADD COLUMN in the existing CREATE TABLE text.
        let order = statements(ORDER_DDL);
        let (alter, indexes) = order.split_once(';').ok_or(Error::Storage)?;
        let column = alter
            .trim()
            .strip_prefix("ALTER TABLE durable_journal_facts ADD COLUMN ")
            .ok_or(Error::Storage)?;
        ddl = ddl.replacen(") STRICT", &format!(", {column}) STRICT"), 1);
        ddl.push_str(indexes);
    }
    let expected: HashSet<_> = ddl
        .split(';')
        .map(normalized)
        .filter(|s| !s.is_empty())
        .collect();
    let actual = c.prepare(
        "SELECT sql FROM sqlite_schema WHERE tbl_name IN ('durable_journal_facts','durable_journal_deliveries') AND sql IS NOT NULL"
    ).map_err(storage)?.query_map([], |row| Ok(normalized(&row.get::<_, String>(0)?)))
        .map_err(storage)?.collect::<rusqlite::Result<HashSet<_>>>().map_err(storage)?;
    if actual != expected {
        return Err(Error::Invalid("incomplete Session journal schema"));
    }
    Ok(())
}

fn mutation(id: &str) -> Result<()> {
    check::id(id, "mutation id")?;
    check::key_bytes(id.as_bytes(), "mutation id")
}

impl Fact {
    fn same_scope(&self, other: &Self) -> bool {
        self.tenant_k == other.tenant_k
            && self.actor_k == other.actor_k
            && self.conversation_k == other.conversation_k
            && self.session_k == other.session_k
    }

    fn validate(&self) -> Result<()> {
        if self.tenant_k <= 0
            || self.actor_k <= 0
            || self.subject_k <= 0
            || self.subject_kind <= 0
            || self.conversation_k.is_some_and(|k| k <= 0)
            || self.session_k.is_some_and(|k| k <= 0)
            || self.revision.is_some_and(|r| r < 0)
            || (self.session_k.is_some() && self.conversation_k.is_none())
        {
            return Err(Error::Invalid("Session journal scope"));
        }
        check::time(self.occurred_ms, "Session fact time")?;
        check::payload(Some(&self.body), check::MAX_BODY, "Session fact body")?;
        if let Phase::Immediate { mutation_id, .. } | Phase::Admission { mutation_id, .. } =
            &self.phase
        {
            if self.subject_kind == SUBJECT_EXPIRY {
                expiry_name(self.tenant_k, self.actor_k, mutation_id)?;
            } else {
                mutation(mutation_id)?;
            }
        }
        if self.deliveries.len() > MAX_DELIVERIES {
            return Err(Error::Invalid("Session audience size"));
        }
        let mut seen = HashSet::with_capacity(self.deliveries.len());
        for delivery in &self.deliveries {
            if delivery.recipient_k <= 0
                || delivery.projection <= 0
                || delivery
                    .membership_epoch
                    .is_some_and(|epoch| epoch <= 0 || self.conversation_k.is_none())
                || !seen.insert(delivery.recipient_k)
            {
                return Err(Error::Invalid("Session delivery"));
            }
        }
        Ok(())
    }
}

struct Encoded<'a> {
    fact: &'a Fact,
    seq: i64,
    original: i64,
    attempt: Option<i64>,
    kind: i64,
    terminal: bool,
    mutation: Option<&'a str>,
    digest: Option<&'a [u8]>,
}

impl<'a> Encoded<'a> {
    fn encode(fact: &'a Fact, seq: i64, high: i64, prior: &[Self]) -> Result<Self> {
        fact.validate()?;
        let mut row = Self {
            fact,
            seq,
            original: seq,
            attempt: None,
            kind: 0,
            terminal: false,
            mutation: None,
            digest: None,
        };
        match &fact.phase {
            Phase::Immediate {
                mutation_id,
                digest,
            }
            | Phase::Admission {
                mutation_id,
                digest,
            } => {
                row.mutation = Some(mutation_id);
                row.digest = Some(digest);
                row.terminal = matches!(fact.phase, Phase::Immediate { .. });
                row.kind = if row.terminal { 1 } else { 2 };
            }
            Phase::BatchAttempt { admission } => {
                let source = prior
                    .get(*admission)
                    .filter(|o| o.kind == 2 && fact.same_scope(o.fact))
                    .ok_or(Error::Invalid(
                        "attempt requires earlier matching admission",
                    ))?;
                row.kind = 4;
                row.original = source.seq;
                row.attempt = Some(seq);
            }
            phase => {
                (row.kind, row.original, row.attempt, row.terminal) = match *phase {
                    Phase::Final { original_seq } => (3, original_seq, None, true),
                    Phase::Attempt { original_seq } => (4, original_seq, Some(seq), false),
                    Phase::Settlement {
                        original_seq,
                        attempt_seq,
                        terminal,
                    } => (5, original_seq, Some(attempt_seq), terminal),
                    Phase::Unknown {
                        original_seq,
                        attempt_seq,
                    } => (6, original_seq, Some(attempt_seq), false),
                    Phase::Observation { original_seq } => (7, original_seq, None, false),
                    _ => return Err(Error::Invalid("Session phase")),
                };
                check::assigned(row.original, high, "missing original admission")?;
                if let Some(attempt) = row.attempt.filter(|_| row.kind != 4) {
                    if attempt <= row.original || attempt > high {
                        return Err(Error::Invalid("attempt sequence"));
                    }
                }
            }
        }
        Ok(row)
    }

    fn fields(&self) -> [&dyn ToSql; 17] {
        let f = self.fact;
        [
            &self.seq,
            &f.tenant_k,
            &f.conversation_k,
            &f.session_k,
            &f.subject_kind,
            &f.subject_k,
            &f.revision,
            &self.kind,
            &FORMAT_VERSION,
            &f.occurred_ms,
            &f.actor_k,
            &self.mutation,
            &self.digest,
            &self.original,
            &self.attempt,
            &self.terminal,
            &f.body,
        ]
    }
}

const COLUMNS: &str = "(seq,tenant_k,conversation_k,session_k,subject_kind,subject_k,
    revision,kind,format_version,occurred_ms,actor_k,mutation_id,digest,original_seq,
    attempt_seq,terminal,body)";

// Fresh commands use plain VALUES. For a follow-up the same INSERT
// verifies the indexed original and the specific attempt in this snapshot.
// Earlier rows of this batch are checked separately in Rust. No terminal
// may abandon an unresolved attempt, including multiple simultaneous ones.
const LINKED: &str = "
b.original_seq > ? OR (
    EXISTS (SELECT 1 FROM durable_journal_facts o
            WHERE o.seq=b.original_seq AND o.original_seq=o.seq AND o.kind=2
              AND o.tenant_k=b.tenant_k AND o.actor_k=b.actor_k
              AND o.conversation_k IS b.conversation_k AND o.session_k IS b.session_k
              AND o.mutation_id IS NOT NULL AND length(o.digest)=32 AND o.format_version=1
              AND o.attempt_seq IS NULL AND o.terminal=0)
    AND NOT EXISTS (SELECT 1 FROM durable_journal_facts t
                    WHERE t.original_seq=b.original_seq AND t.terminal=1)
    AND (b.kind NOT IN (5,6) OR (
        EXISTS (SELECT 1 FROM durable_journal_facts a
                WHERE a.seq=b.attempt_seq AND a.kind=4 AND a.attempt_seq=a.seq
                  AND a.original_seq=b.original_seq AND a.tenant_k=b.tenant_k AND a.actor_k=b.actor_k
                  AND a.format_version=1 AND a.terminal=0 AND a.digest IS NULL AND a.mutation_id IS NULL
                  AND a.subject_kind=b.subject_kind AND a.subject_k=b.subject_k
                  AND a.conversation_k IS b.conversation_k AND a.session_k IS b.session_k)
        AND NOT EXISTS (SELECT 1 FROM durable_journal_facts s
                        WHERE s.attempt_seq=b.attempt_seq AND s.kind=5)))
    AND (b.kind NOT IN (4,6) OR NOT EXISTS (
        SELECT 1 FROM durable_journal_facts u WHERE u.original_seq=b.original_seq AND u.kind=6
          AND (b.kind=4 OR u.attempt_seq=b.attempt_seq)
          AND NOT EXISTS (SELECT 1 FROM durable_journal_facts s WHERE s.attempt_seq=u.attempt_seq AND s.kind=5)))
    AND (b.terminal=0 OR NOT EXISTS (
         SELECT 1 FROM durable_journal_facts a WHERE a.original_seq=b.original_seq AND a.kind=4
           AND NOT EXISTS (SELECT 1 FROM durable_journal_facts s WHERE s.attempt_seq=a.seq AND s.kind=5)
           AND NOT EXISTS (SELECT 1 FROM b s WHERE s.attempt_seq=a.seq AND s.kind=5 AND s.seq<=b.seq)))
 )";

fn execute(c: &Connection, sql: &str, args: impl Params, expected: usize) -> Result<()> {
    let changed = c
        .prepare_cached(sql)
        .map_err(storage)?
        .execute(args)
        .map_err(|e| {
            if check::is_unique_violation(&e) {
                Error::Conflict("duplicate Session fact")
            } else {
                storage(e)
            }
        })?;
    if changed != expected {
        return Err(Error::Conflict("unmatched Session fact"));
    }
    Ok(())
}

impl Tx<'_> {
    /// Append an atomic job in sequence order. Any refusal poisons this job,
    /// even if its closure ignores the error. Publish only after commit.
    pub fn append_session_facts(&mut self, facts: &[Fact]) -> Result<Vec<i64>> {
        if std::mem::replace(&mut self.session_appended, true) {
            return self.poison(Error::Conflict("one Session journal batch per job"));
        }
        if facts.iter().any(|f| f.subject_kind == SUBJECT_EXPIRY) {
            return self.poison(Error::Invalid("reserved expiry subject"));
        }
        match self.append_session_batch(facts) {
            Ok(sequences) => Ok(sequences),
            Err(error) => self.poison(error),
        }
    }

    fn append_session_batch(&mut self, facts: &[Fact]) -> Result<Vec<i64>> {
        if facts.is_empty() || facts.len() > MAX_FACTS {
            return Err(Error::Invalid("Session batch size"));
        }
        for f in facts {
            if let Phase::Immediate { mutation_id, .. } | Phase::Admission { mutation_id, .. } =
                &f.phase
            {
                mutation(mutation_id)?;
                let name =
                    crate::originals::Name::new(f.tenant_k, f.actor_k, mutation_id.as_bytes());
                self.claim_original(name, crate::originals::Owner::Journal)?;
            }
        }
        self.write_batch(facts)
    }

    pub(crate) fn append_expiries(&mut self, facts: &[Fact]) -> Result<()> {
        if std::mem::replace(&mut self.session_appended, true) {
            return self.poison(Error::Conflict("one expiry batch per job"));
        }
        for f in facts {
            verify_expiry(f)?;
            let Phase::Immediate {
                mutation_id,
                digest,
            } = &f.phase
            else {
                return Err(Error::Storage);
            };
            let name = expiry_name(f.tenant_k, f.actor_k, mutation_id)?;
            let witness =
                self.live
                    .originals
                    .retired
                    .verify(name, f.subject_k, *digest, &f.body)?;
            self.expire_original(name, expiry_command(&f.body)?, *digest, witness)?;
        }
        // An explicit maintenance range is one atomic transaction. Keep
        // each immutable INSERT within the fact and SQLite parameter limits.
        for batch in facts.chunks(MAX_FACTS) {
            self.write_batch(batch)?;
        }
        Ok(())
    }

    fn write_batch(&mut self, facts: &[Fact]) -> Result<Vec<i64>> {
        let (sequences, bytes) = append(
            self.sql,
            self.keys.session_seq,
            facts,
            self.keys.shared_operations,
            self.keys.shared_journal,
        )?;
        self.bytes += bytes;
        self.keys.session_seq = *sequences.last().ok_or(Error::Storage)?;
        Ok(sequences)
    }
}

impl crate::Durable {
    /// Only for confirmed physical outcomes sharing a Store transaction.
    /// The caller already holds BEGIN IMMEDIATE on this installation. Never
    /// queue a second writer or publish a movement before commit.
    pub fn append_confirmed_movement(
        &self,
        tx: &rusqlite::Transaction<'_>,
        fact: &Fact,
    ) -> Result<i64> {
        let Some(database) = self.journal_database.as_ref() else {
            return Err(Error::Storage);
        };
        if tx.is_autocommit()
            || tx.path().is_none_or(|path| {
                !path.is_empty() && std::path::Path::new(path) != database.as_path()
            })
            || fact.subject_kind != 7
            || fact.session_k != Some(fact.subject_k)
            || !matches!(&fact.phase,Phase::Immediate{mutation_id,..} if mutation_id.starts_with("topology_"))
        {
            return Err(Error::Invalid("unbound Session movement"));
        }
        let mut keys = crate::keys::Keys::default();
        seed(tx, &mut keys)?;
        self.mark_movement();
        let (seq, _) = append(
            tx,
            keys.session_seq,
            std::slice::from_ref(fact),
            true,
            keys.shared_journal,
        )?;
        seq.into_iter().next().ok_or(Error::Storage)
    }
}

fn append(
    sqlite: &Connection,
    high: i64,
    facts: &[Fact],
    shared_operations: bool,
    shared_journal: bool,
) -> Result<(Vec<i64>, usize)> {
    if facts.is_empty() || facts.len() > MAX_FACTS {
        return Err(Error::Invalid("Session batch size"));
    }
    #[cfg(feature = "test-support")]
    let _journal = crate::statement_probe::JournalScope::enter();

    let mut rows = Vec::with_capacity(facts.len());
    let mut deliveries = 0;
    let mut bytes = 0;
    let mut linked = false;
    for fact in facts {
        let seq = high
            .checked_add(rows.len() as i64 + 1)
            .ok_or(Error::Storage)?;
        let row = Encoded::encode(fact, seq, high, &rows)?;
        deliveries += fact.deliveries.len();
        bytes +=
            fact.body.len() + row.mutation.map_or(0, str::len) + 160 + fact.deliveries.len() * 32;
        if deliveries > MAX_DELIVERIES || bytes > check::MAX_BODY {
            return Err(Error::Invalid("Session batch budget"));
        }
        linked |= row.original <= high;
        for old in &rows {
            if old.original == row.original
                && (old.terminal
                    || (row.terminal && matches!(old.kind, 4 | 6))
                    || (row.kind == 4 && old.kind == 6)
                    || (old.attempt.is_some()
                        && old.attempt == row.attempt
                        && matches!(old.kind, 5 | 6)))
            {
                return Err(Error::Conflict("inconsistent Session batch"));
            }
        }
        rows.push(row);
    }
    let values = vec!["(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"; rows.len()].join(",");
    let check_name = shared_operations && rows.iter().any(|row| row.mutation.is_some());
    let mut sql = format!("INSERT INTO durable_journal_facts {COLUMNS}");
    if shared_journal || linked || check_name {
        // Sample the allocator once inside this INSERT. The same SQLite
        // writer fence orders ordinary events even in a mixed transaction.
        // AUTOINCREMENT retains the prefix after pruning and conflict gaps.
        if shared_journal {
            sql.pop();
            sql.push_str(",ordinary_anchor)");
        }
        let materialize = if linked { "MATERIALIZED " } else { "" };
        sql.push_str(&format!(
            " WITH b{COLUMNS} AS {materialize}(VALUES {values}) SELECT b.*"
        ));
        if shared_journal {
            sql.push_str(
                ",coalesce((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0)",
            );
        }
        sql.push_str(" FROM b");
        if linked {
            sql.push_str(&format!(" WHERE ({LINKED})"));
        }
        if check_name {
            sql.push_str(if linked { " AND (" } else { " WHERE (" });
            sql.push_str(crate::provisioning::STORE_DISJOINT);
            sql.push(')');
        }
    } else {
        sql.push_str(" VALUES ");
        sql.push_str(&values);
    }
    let fields = rows
        .iter()
        .flat_map(Encoded::fields)
        .chain(linked.then_some(&high as &dyn ToSql));
    execute(sqlite, &sql, params_from_iter(fields), rows.len())?;
    if deliveries > 0 {
        let values = vec!["(?,?,?,?)"; deliveries].join(",");
        let sql = format!("INSERT INTO durable_journal_deliveries(seq,recipient_k,membership_epoch,projection) VALUES {values}");
        let fields = rows.iter().flat_map(|row| {
            row.fact.deliveries.iter().flat_map(move |d| {
                [
                    &row.seq as &dyn ToSql,
                    &d.recipient_k,
                    &d.membership_epoch,
                    &d.projection,
                ]
            })
        });
        execute(sqlite, &sql, params_from_iter(fields), deliveries)?;
    }
    Ok((rows.iter().map(|row| row.seq).collect(), bytes))
}
// A page joins only metadata for the original and the addressed attempt.
// Never accept an orphan, a crossed namespace or a phase after its result.
const READ: &str =
    "SELECT f.seq,f.tenant_k,f.conversation_k,f.session_k,f.subject_kind,f.subject_k,
 f.revision,f.kind,f.format_version,f.occurred_ms,f.actor_k,f.mutation_id,f.digest,
 f.original_seq,f.attempt_seq,f.terminal,f.body,
 (o.seq=o.original_seq AND o.kind IN (1,2) AND o.format_version=1 AND o.mutation_id IS NOT NULL
   AND o.attempt_seq IS NULL AND o.terminal=(o.kind=1)
   AND length(o.digest)=32 AND o.tenant_k=f.tenant_k AND o.actor_k=f.actor_k
   AND o.conversation_k IS f.conversation_k AND o.session_k IS f.session_k
   AND (o.seq=f.seq OR o.kind=2)
   AND (f.attempt_seq IS NULL OR (a.kind=4 AND a.seq=a.attempt_seq AND a.original_seq=o.seq
        AND a.tenant_k=o.tenant_k AND a.actor_k=o.actor_k
        AND a.format_version=1 AND a.terminal=0 AND a.digest IS NULL AND a.mutation_id IS NULL
        AND a.subject_kind=f.subject_kind AND a.subject_k=f.subject_k
        AND a.conversation_k IS o.conversation_k AND a.session_k IS o.session_k))
   AND (f.kind=1 OR f.terminal=0 OR NOT EXISTS (
        SELECT 1 FROM durable_journal_facts pending WHERE pending.original_seq=f.original_seq
          AND pending.kind=4 AND pending.seq<f.seq AND NOT EXISTS (
            SELECT 1 FROM durable_journal_facts done WHERE done.kind=5 AND done.attempt_seq=pending.seq
              AND done.seq>pending.seq AND done.seq<=f.seq AND done.original_seq=f.original_seq
              AND done.tenant_k=f.tenant_k AND done.actor_k=f.actor_k AND done.format_version=1
              AND done.subject_kind=pending.subject_kind AND done.subject_k=pending.subject_k
              AND done.conversation_k IS f.conversation_k AND done.session_k IS f.session_k)))
   AND NOT EXISTS (SELECT 1 FROM durable_journal_facts t
                   WHERE t.original_seq=f.original_seq AND t.terminal=1 AND t.seq<f.seq)
   AND NOT EXISTS (SELECT 1 FROM durable_journal_facts s
                   WHERE s.attempt_seq=f.attempt_seq AND s.kind=5 AND s.seq<f.seq))
 FROM durable_journal_facts f
 LEFT JOIN durable_journal_facts o ON o.seq=f.original_seq
 LEFT JOIN durable_journal_facts a ON a.seq=f.attempt_seq ";

fn decode(row: &rusqlite::Row<'_>) -> Result<Entry> {
    let seq: i64 = row.get(0).map_err(storage)?;
    let kind: i64 = row.get(7).map_err(storage)?;
    let version: i64 = row.get(8).map_err(storage)?;
    let id: Option<String> = row.get(11).map_err(storage)?;
    let digest: Option<[u8; 32]> = row.get(12).map_err(storage)?;
    let original_seq: i64 = row.get(13).map_err(storage)?;
    let attempt: Option<i64> = row.get(14).map_err(storage)?;
    let terminal: i64 = row.get(15).map_err(storage)?;
    let valid: Option<i64> = row.get(17).map_err(storage)?;
    if valid != Some(1)
        || version != FORMAT_VERSION
        || original_seq <= 0
        || original_seq > seq
        || (original_seq == seq) != matches!(kind, 1 | 2)
    {
        return Err(Error::Storage);
    }
    let phase = match (kind, id, digest, attempt, terminal) {
        (1, Some(mutation_id), Some(digest), None, 1) => Phase::Immediate {
            mutation_id,
            digest,
        },
        (2, Some(mutation_id), Some(digest), None, 0) => Phase::Admission {
            mutation_id,
            digest,
        },
        (3, None, None, None, 1) => Phase::Final { original_seq },
        (4, None, None, Some(key), 0) if key == seq => Phase::Attempt { original_seq },
        (5, None, None, Some(attempt_seq), 0 | 1)
            if attempt_seq > original_seq && attempt_seq < seq =>
        {
            Phase::Settlement {
                original_seq,
                attempt_seq,
                terminal: terminal == 1,
            }
        }
        (6, None, None, Some(attempt_seq), 0)
            if attempt_seq > original_seq && attempt_seq < seq =>
        {
            Phase::Unknown {
                original_seq,
                attempt_seq,
            }
        }
        (7, None, None, None, 0) => Phase::Observation { original_seq },
        _ => return Err(Error::Storage),
    };
    Ok(Entry {
        seq,
        fact: Fact {
            tenant_k: row.get(1).map_err(storage)?,
            conversation_k: row.get(2).map_err(storage)?,
            session_k: row.get(3).map_err(storage)?,
            subject_kind: row.get(4).map_err(storage)?,
            subject_k: row.get(5).map_err(storage)?,
            revision: row.get(6).map_err(storage)?,
            occurred_ms: row.get(9).map_err(storage)?,
            actor_k: row.get(10).map_err(storage)?,
            phase,
            body: row.get(16).map_err(storage)?,
            deliveries: Vec::new(),
        },
    })
}

fn page(after: i64, limit: usize) -> Result<()> {
    if after < 0 || !(1..=MAX_FACTS).contains(&limit) {
        return Err(Error::Invalid("Session journal page"));
    }
    Ok(())
}

impl Reads<'_> {
    /// The first authenticated operation, with the digest needed to compare
    /// a retry. Reading it is not permission to disclose a receipt.
    pub fn session_original(
        &self,
        tenant_k: i64,
        actor_k: i64,
        mutation_id: &str,
    ) -> Result<Option<Entry>> {
        self.session_lookup(tenant_k, actor_k, mutation_id, false)
    }

    /// The latest fact, or the original admission if nothing follows it.
    /// An observation may follow an unresolved attempt. Recovery must fold
    /// the complete ordered history before making any dispatch decision.
    pub fn session_result(
        &self,
        tenant_k: i64,
        actor_k: i64,
        mutation_id: &str,
    ) -> Result<Option<Entry>> {
        self.session_lookup(tenant_k, actor_k, mutation_id, true)
    }

    fn session_lookup(
        &self,
        tenant_k: i64,
        actor_k: i64,
        id: &str,
        latest: bool,
    ) -> Result<Option<Entry>> {
        mutation(id)?;
        if tenant_k <= 0 || actor_k <= 0 {
            return Err(Error::Invalid("Session mutation namespace"));
        }
        let filter = if latest {
            "WHERE f.seq=(SELECT p.seq FROM durable_journal_facts p
             WHERE p.original_seq=(SELECT seq FROM durable_journal_facts
                WHERE tenant_k=?1 AND actor_k=?2 AND mutation_id=?3)
             ORDER BY p.seq DESC LIMIT 1)"
        } else {
            "WHERE f.tenant_k=?1 AND f.actor_k=?2 AND f.mutation_id=?3"
        };
        let item = self
            .session_page(filter, params![tenant_k, actor_k, id], None)?
            .pop();
        if item
            .as_ref()
            .is_some_and(|e| e.fact.tenant_k != tenant_k || e.fact.actor_k != actor_k)
        {
            return Err(Error::Storage);
        }
        Ok(item)
    }

    /// All facts addressed to one conversation. For internal activation or
    /// authorized history projection, never an unfiltered wire response.
    pub fn session_history(
        &self,
        tenant_k: i64,
        conversation_k: i64,
        after: i64,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        page(after, limit)?;
        if tenant_k <= 0 || conversation_k <= 0 {
            return Err(Error::Invalid("Session history scope"));
        }
        self.session_page(
            "WHERE f.tenant_k=?1 AND f.conversation_k=?2 AND f.seq>?3 ORDER BY f.seq LIMIT ?4",
            params![tenant_k, conversation_k, after, limit],
            None,
        )
    }

    /// Ordered activation of one exact subject within a tenant. This may
    /// include facts outside the caller's visibility. The runtime enforces
    /// current authority before publishing any projection.
    pub fn session_subject(
        &self,
        tenant_k: i64,
        subject_kind: i64,
        subject_k: i64,
        after: i64,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        page(after, limit)?;
        if tenant_k <= 0 || subject_kind <= 0 || subject_k <= 0 {
            return Err(Error::Invalid("Session subject scope"));
        }
        self.session_page(
            "WHERE f.tenant_k=?1 AND f.subject_kind=?2 AND f.subject_k=?3
             AND f.seq>?4 ORDER BY f.seq LIMIT ?5",
            params![tenant_k, subject_kind, subject_k, after, limit],
            None,
        )
    }

    /// Exclusive watermark for ordered startup replay. Process every page
    /// before reopening admission. This never reconstructs a physical lease.
    pub fn session_recovery(&self, after: i64, limit: usize) -> Result<Vec<Entry>> {
        page(after, limit)?;
        self.session_page(
            "WHERE f.seq>?1 ORDER BY f.seq LIMIT ?2",
            params![after, limit],
            None,
        )
    }

    /// Frozen delivery only. The host rechecks live authority and projects
    /// permitted fields from the sealed body before returning anything.
    pub fn session_inbox(
        &self,
        tenant_k: i64,
        recipient_k: i64,
        after: i64,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        page(after, limit)?;
        if tenant_k <= 0 || recipient_k <= 0 {
            return Err(Error::Invalid("Session inbox scope"));
        }
        self.session_page(
            "JOIN durable_journal_deliveries d ON d.seq=f.seq
            WHERE f.tenant_k=?1 AND d.recipient_k=?2 AND d.seq>?3 ORDER BY d.seq LIMIT ?4",
            params![tenant_k, recipient_k, after, limit],
            Some(recipient_k),
        )
    }

    /// A page takes one indexed fact query and one delivery query regardless
    /// of its length. Never multiply the body by the number of recipients.
    fn session_page(
        &self,
        filter: &str,
        args: impl Params,
        recipient: Option<i64>,
    ) -> Result<Vec<Entry>> {
        let mut entries = Vec::new();
        {
            let mut stmt = self
                .sql
                .prepare_cached(&format!("{READ}{filter}"))
                .map_err(storage)?;
            let mut rows = stmt.query(args).map_err(storage)?;
            while let Some(row) = rows.next().map_err(storage)? {
                entries.push(decode(row)?);
            }
        }
        if entries.is_empty() {
            return Ok(entries);
        }
        let ids: Vec<i64> = entries.iter().map(|e| e.seq).collect();
        let values = vec!["?"; ids.len()].join(",");
        let scope = if recipient.is_some() {
            " AND recipient_k=?"
        } else {
            ""
        };
        let sql = format!(
            "SELECT seq,recipient_k,membership_epoch,projection FROM durable_journal_deliveries
           WHERE seq IN ({values}){scope} ORDER BY seq,recipient_k"
        );
        let mut stmt = self.sql.prepare_cached(&sql).map_err(storage)?;
        let mut rows = stmt
            .query(params_from_iter(ids.iter().copied().chain(recipient)))
            .map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            let seq = row.get(0).map_err(storage)?;
            let index = ids.binary_search(&seq).map_err(|_| Error::Storage)?;
            let list = &mut entries[index].fact.deliveries;
            if list.len() >= MAX_DELIVERIES {
                return Err(Error::Storage);
            }
            list.push(Delivery {
                recipient_k: row.get(1).map_err(storage)?,
                membership_epoch: row.get(2).map_err(storage)?,
                projection: row.get(3).map_err(storage)?,
            });
        }
        for entry in &entries {
            entry.fact.validate().map_err(|_| Error::Storage)?;
            if recipient.is_some() && entry.fact.deliveries.len() != 1 {
                return Err(Error::Storage);
            }
        }
        Ok(entries)
    }
}
