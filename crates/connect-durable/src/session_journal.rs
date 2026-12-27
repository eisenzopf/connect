//! Append-only Session evidence on the installation's ordered worker.
//! The owner seals the payload, authority and audience before dispatch.
//! A link to durable evidence conveys no live grant or permission to retry.
use crate::check::{self, storage};
use crate::{Error, Reads, Result, Tx};
use rusqlite::{params, params_from_iter, Connection, Params, ToSql};
use std::collections::HashSet;

pub const MAX_FACTS: usize = 256;
pub const MAX_DELIVERIES: usize = 4096;
pub const MAX_BATCH_BYTES: usize = check::MAX_BODY;
pub const FORMAT_VERSION: i64 = 1;
const DDL: &str = include_str!("../migrations/013_session_journal.sql");
const ORDER_DDL: &str = include_str!("../migrations/014_installation_order.sql");
const RECEIPT_DDL: &str = include_str!("../migrations/016_receipt_indexes.sql");

/// A batch reference is a zero-based position in this call. It can only
/// point backwards to an Admission in the same scope. Reads always resolve
/// it to an Attempt carrying its durable original sequence.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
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

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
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
/// A Session's own membership fact: invite, answer, departure or end.
pub const SUBJECT_SESSION: i64 = 7;
/// A Session lifecycle observation. Replayed alongside completed movements.
pub const SUBJECT_LIFECYCLE: i64 = 8;

/// Decision evidence keeps the target operation key until a complete
/// current-authority replay can be reconstructed independently.
pub const SUBJECT_DECISION: i64 = 9;
/// One replacement operation, its exact attempts and its single owner projection.
pub const SUBJECT_MOVEMENT: i64 = 12;
pub const SUBJECT_DEVICE: i64 = 13;
/// Private checkpoint retiring journal-owned results for one principal.
pub const SUBJECT_RETENTION: i64 = 14;
/// Private signal evidence. Never carries a public tone delivery.
pub const SUBJECT_SIGNAL: i64 = 15;
/// Private standalone operation. Never addressed to a Session inbox.
pub const SUBJECT_RECEIPT: i64 = 16;
/// Private installation directory and addressed library Session invitations.
pub const SUBJECT_DIRECTORY: i64 = 19;
pub const SUBJECT_INVITATION: i64 = 20;
pub const SUBJECT_MESSAGE: i64 = 21;
pub const SUBJECT_RECEIPT_STATE: i64 = 22;
pub const SUBJECT_WORK: i64 = 25;
/// A private delegated effect, its receipt, typed resource links and inbox transitions.
pub const SUBJECT_TASK_EFFECT: i64 = 32;
pub const SUBJECT_PROVIDER_JOB: i64 = 35;
pub const SUBJECT_TASK_REPLY: i64 = 36;

/// A reply waking an active task adds both its state and the inbox event.
/// These private events have no Conversation delivery addresses.
pub fn reply_event_charge(fact: &Fact) -> Result<usize> {
    if fact.subject_kind == SUBJECT_TASK_REPLY {
        return Ok(2);
    }
    if fact.subject_kind != SUBJECT_MESSAGE {
        return Ok(0);
    }
    #[derive(serde::Deserialize)]
    struct Envelope {
        change: Change,
    }
    #[derive(serde::Deserialize)]
    struct Change {
        reply: Option<Reply>,
    }
    #[derive(serde::Deserialize)]
    struct Reply {
        record: Option<serde::de::IgnoredAny>,
    }
    let env: Envelope =
        serde_json::from_slice(&fact.body).map_err(|_| Error::Invalid("message reply charge"))?;
    Ok(if env.change.reply.is_some_and(|r| r.record.is_some()) {
        2
    } else {
        0
    })
}
pub const SUBJECT_PROVISIONING: i64 = 28;
pub const SUBJECT_RECORD: i64 = 29;
pub const SUBJECT_RECORD_OBJECT: i64 = 33;
pub const SUBJECT_TASK_GRANT: i64 = 37;
/// Private native credentials held by the original operation.
pub const SUBJECT_PROTECTED_PARENT: i64 = 38;
pub const SUBJECT_PRIVATE_CONSULTATION: i64 = 39;
/// Private movement custody with one addressed operation progress projection.
pub const SUBJECT_NATIVE_ATTEMPT: i64 = 34;
pub const SUBJECT_NATIVE_CONTROL: i64 = 40;
/// Commands, physical effects and attributed native publication.
pub const SUBJECT_NATIVE_COMMAND: i64 = 41;
pub const SUBJECT_PROVIDER_EFFECT: i64 = 42;
pub const SUBJECT_CREDENTIAL_GRANT: i64 = 43;
pub const SUBJECT_CONNECTION_PREPARATION: i64 = 44;
pub const SUBJECT_RELEASE_CUSTODY: i64 = 45;
pub const SUBJECT_ASSISTANT_LIFECYCLE: i64 = 46;
/// Per-target native data reservation or its single attributed disposition.
pub const SUBJECT_NATIVE_DATA_WRITE: i64 = 47;
/// Encrypted account-scoped capture or decision. Never has a public delivery.
pub const SUBJECT_INCOMING_CONTACT: i64 = 48;
/// Private, sealed address policy. A system-wide update has no room.
pub const SUBJECT_ROUTING: i64 = 49;
/// A telephone command, dispatch checkpoint, observation or ingress cursor.
pub const SUBJECT_TELEPHONE: i64 = 50;
/// Conversation participant grants, invitation and explicit history decisions.
pub const SUBJECT_MEMBERSHIP: i64 = 26;
pub const SUBJECT_HISTORY_SOURCE: i64 = 30;
pub const SUBJECT_ROLE_CHANGE: i64 = 27;
/// Owner-only progress in a confirmed topology append, immediately after its Session fact.
pub const SUBJECT_TOPOLOGY_PROGRESS: i64 = 17;
/// Private references for an original WebRTC peer and its single physical attempt.
pub const SUBJECT_ICE: i64 = 18;
pub const SUBJECT_ARTIFACT: i64 = 23;
pub const SUBJECT_ARTIFACT_RANGE: i64 = 24;

/// Whether a saved fact can take away content that a model was already given,
/// such as a message or record in its context. Live audio to and from the model
/// is rechecked around such a commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GivenContent {
    /// Adds something, or concerns no model context.
    Kept,
    /// Some facts of this kind can. Their own writer announces those.
    Announced,
    /// Always recheck. A kind that is not listed here is one of these.
    MayBeLost,
}

pub fn given_content(subject_kind: i64) -> GivenContent {
    use GivenContent::*;
    match subject_kind {
        // Sessions, their devices and their results.
        7
        | SUBJECT_LIFECYCLE
        | SUBJECT_DECISION
        | SUBJECT_EXPIRY
        | SUBJECT_CODEC
        | SUBJECT_MOVEMENT
        | SUBJECT_DEVICE
        | SUBJECT_RETENTION
        | SUBJECT_SIGNAL
        | SUBJECT_RECEIPT
        | SUBJECT_TOPOLOGY_PROGRESS
        | SUBJECT_ICE
        | SUBJECT_DIRECTORY
        | SUBJECT_INVITATION
        | SUBJECT_NATIVE_ATTEMPT
        | SUBJECT_PROTECTED_PARENT
        | SUBJECT_NATIVE_CONTROL
        | SUBJECT_NATIVE_COMMAND
        | SUBJECT_CONNECTION_PREPARATION
        | SUBJECT_RELEASE_CUSTODY
        | SUBJECT_ASSISTANT_LIFECYCLE
        | SUBJECT_NATIVE_DATA_WRITE
        | SUBJECT_INCOMING_CONTACT
        | SUBJECT_ROUTING
        | SUBJECT_TELEPHONE => Kept,
        // A message is never changed or removed. Tasks add to a context.
        SUBJECT_MESSAGE
        | SUBJECT_RECEIPT_STATE
        | SUBJECT_WORK
        | SUBJECT_TASK_EFFECT
        | SUBJECT_PROVIDER_JOB
        | SUBJECT_TASK_REPLY
        | SUBJECT_TASK_GRANT
        | SUBJECT_ARTIFACT_RANGE => Kept,
        SUBJECT_ARTIFACT
        | SUBJECT_MEMBERSHIP
        | SUBJECT_ROLE_CHANGE
        | SUBJECT_HISTORY_SOURCE
        | SUBJECT_PROVISIONING
        | SUBJECT_CREDENTIAL_GRANT
        | SUBJECT_PRIVATE_CONSULTATION
        | SUBJECT_PROVIDER_EFFECT => Announced,
        // Redacted and deleted records, a new retention policy and a close.
        _ => MayBeLost,
    }
}

pub(crate) const PINNED_OPERATIONS: &str =
    "SELECT 1 FROM durable_journal_facts WHERE tenant_k=durable_operations.tenant_k
      AND subject_kind<>16 AND subject_kind=9 AND subject_k=durable_operations.op_k";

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
    Ok(crate::originals::Name::new(
        tenant,
        actor,
        &receipt_id(key)?,
    ))
}

pub(crate) fn receipt_id(key: &str) -> Result<Vec<u8>> {
    let Some(hex) = key.strip_prefix('\x01') else {
        mutation(key)?;
        return Ok(key.as_bytes().to_owned());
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
    Ok(bytes)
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

/// One ordered pass over immutable facts and the recipient primary key.
/// The fact is first at each sequence (NULL sorts before integer keys).
/// Keep only that one body while collecting its recipients. An unpaired
/// delivery, malformed link or conflicting receipt prevents activation.
pub(crate) fn restore_names(
    c: &Connection,
    initial: crate::keys::Keys,
    names: &mut crate::originals::Originals,
    retained: &mut Retention,
    mut fold: impl FnMut(&Entry, &mut crate::originals::Originals, &mut Retention) -> Result<()>,
) -> Result<()> {
    let disjoint = if initial.shared_operations {
        crate::provisioning::STORE_DISJOINT
    } else {
        "1"
    };
    // With no legacy keys there is no mutable owner to conflict with.
    let collision = if initial.legacy_high > 0 {
        crate::operations::MOVE_KEY_COLLISION
    } else {
        "0"
    };
    let attempt = if initial.effect > 0 {
        crate::external_effects::MOVE_EFFECT_COLLISION
    } else {
        "0"
    };
    // READ projects 18 fields including the same original/attempt checks
    // used by history readers. Each side is already in primary key order.
    const RECIPIENT: usize = 20;
    let padding = vec!["NULL"; RECIPIENT - 1].join(",");
    let sql = format!(
        "SELECT f.*,
           CASE WHEN f.subject_kind IN (?2,?3,?4,20) THEN
             CASE WHEN {collision} THEN 1 WHEN f.kind=4 THEN {attempt} ELSE 0 END
           ELSE 0 END AS reused,
           NULL AS recipient, NULL AS epoch, NULL AS projection
         FROM (
           SELECT b.*, CASE WHEN b.subject_kind IN (?1,19)
               OR (b.subject_kind IN ({SUBJECT_RECORD},{SUBJECT_ROUTING},{SUBJECT_MEMBERSHIP}) AND b.actor_k=0)
               THEN 1 ELSE {disjoint} END AS owns
           FROM ({READ}) b
         ) f
         UNION ALL
         SELECT d.seq,{padding},d.recipient_k,d.membership_epoch,d.projection
         FROM durable_journal_deliveries d
         ORDER BY 1,21"
    );
    let mut statement = c.prepare(&sql).map_err(storage)?;
    let mut rows = statement
        .query(params![
            SUBJECT_RETENTION,
            SUBJECT_MOVEMENT,
            SUBJECT_DEVICE,
            SUBJECT_RECEIPT
        ])
        .map_err(storage)?;
    let mut pending: Option<Entry> = None;
    let mut consume = |entry: Entry| -> Result<()> {
        restore_name(&entry.fact, names, retained)?;
        fold(&entry, names, retained)
    };
    while let Some(row) = rows.next().map_err(storage)? {
        if let Some(recipient_k) = row.get::<_, Option<i64>>(RECIPIENT).map_err(storage)? {
            let seq = row.get::<_, i64>(0).map_err(storage)?;
            let entry = pending
                .as_mut()
                .filter(|e| e.seq == seq)
                .ok_or(Error::Invalid("orphan journal delivery"))?;
            if entry.fact.deliveries.len() >= MAX_DELIVERIES {
                return Err(Error::Invalid("Session audience size"));
            }
            entry.fact.deliveries.push(Delivery {
                recipient_k,
                membership_epoch: row.get(RECIPIENT + 1).map_err(storage)?,
                projection: row.get(RECIPIENT + 2).map_err(storage)?,
            });
            continue;
        }
        if let Some(previous) = pending.take() {
            consume(previous)?;
        }
        if !row.get::<_, bool>(18).map_err(storage)? {
            return Err(Error::Conflict("ambiguous Store operation owner"));
        }
        if row.get::<_, bool>(19).map_err(storage)? {
            return Err(Error::Invalid("reused movement key"));
        }
        pending = Some(decode(row)?);
    }
    if let Some(last) = pending {
        consume(last)?;
    }
    Ok(())
}

fn restore_name(
    fact: &Fact,
    names: &mut crate::originals::Originals,
    retained: &mut Retention,
) -> Result<()> {
    use crate::originals::{Name, Owner};
    if fact.subject_kind == SUBJECT_EXPIRY {
        verify_expiry(fact)?;
    } else {
        fact.validate()?;
    }
    // The ledger verifies its signed, ordered retirement list and
    // updates the original ownerships. It never claims a public name.
    if matches!(fact.subject_kind, SUBJECT_RETENTION | SUBJECT_DIRECTORY) {
        return Ok(());
    }
    let (id, digest) = match &fact.phase {
        Phase::Immediate {
            mutation_id,
            digest,
        }
        | Phase::Admission {
            mutation_id,
            digest,
        } => (mutation_id, *digest),
        _ => return Ok(()),
    };
    let name = if matches!(
        fact.subject_kind,
        SUBJECT_EXPIRY | SUBJECT_RECEIPT | SUBJECT_INVITATION
    ) {
        expiry_name(fact.tenant_k, fact.actor_k, id)?
    } else {
        Name::new(fact.tenant_k, fact.actor_k, id.as_bytes())
    };
    let owner = match fact.subject_kind {
        SUBJECT_EXPIRY => {
            let command = expiry_command(&fact.body)?;
            let op = fact.subject_k;
            if let Some(witness) = names.retired.verify(name, op, digest, &fact.body)? {
                names.retired.restore(name, witness);
            }
            retained.count += 1;
            *retained.tenants.entry(fact.tenant_k).or_default() += 1;
            retained.high = retained.high.max(op);
            Owner::Expired(Box::new((command, digest)))
        }
        SUBJECT_MOVEMENT | SUBJECT_DEVICE | SUBJECT_RECEIPT | SUBJECT_INVITATION => {
            Owner::Operation
        }
        _ => Owner::Journal,
    };
    names.restore(name, owner)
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
    let mut expected: HashSet<_> = ddl
        .split(';')
        .map(normalized)
        .filter(|s| !s.is_empty())
        .collect();
    if version >= 16 {
        // Replay only this index migration on the expected DDL. Older
        // versions must still match their original definitions exactly.
        for change in statements(RECEIPT_DDL).split(';').map(normalized) {
            if let Some(index) = change.strip_prefix("DROP INDEX ") {
                let prefix = format!("CREATE INDEX {index} ON ");
                expected.retain(|s| !s.starts_with(&prefix));
            } else if !change.is_empty() {
                expected.insert(change);
            }
        }
    }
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
    /// Installation policy has no user principal or room. Its reserved
    /// singleton address cannot claim a user's operation or a delivery.
    pub(crate) fn is_system_route(&self) -> bool {
        self.subject_kind == SUBJECT_ROUTING
            && self.actor_k == 0
            && self.conversation_k.is_none()
            && self.session_k.is_none()
            && self.deliveries.is_empty()
    }

    /// The installation owns exactly one expiry address per Conversation.
    /// A user operation can never name this principal, or claim the expiry.
    pub fn is_idle_close(&self) -> bool {
        self.subject_kind == SUBJECT_MEMBERSHIP
            && self.actor_k == 0
            && self.conversation_k == Some(self.subject_k)
            && self.subject_k > 0
            && self.session_k.is_none()
            && self.revision.is_some_and(|v| v > 0)
            && self
                .deliveries
                .iter()
                .all(|d| d.projection == 1 && d.membership_epoch.is_some())
            && matches!(&self.phase,Phase::Immediate{mutation_id,digest}
                if mutation_id==&format!("idle_close_{}",self.subject_k)
                && <[u8;32]>::from(<sha2::Sha256 as sha2::Digest>::digest(&self.body))==*digest)
    }
    pub fn is_record_policy(&self) -> bool {
        self.subject_kind == SUBJECT_RECORD
            && self.tenant_k == i64::MAX
            && self.actor_k == 0
            && self.subject_k == 1
            && self.conversation_k.is_none()
            && self.session_k.is_none()
            && self.deliveries.is_empty()
            && self.revision.is_some_and(|rev| {
                rev > 0
                    && matches!(&self.phase, Phase::Immediate { mutation_id, .. }
                    if mutation_id == &format!("record_policy_{rev}"))
            })
    }

    /// A late cancel of a finished command outside any conversation, such as
    /// provisioning. It keeps its public logical ID and has no inbox.
    pub fn is_private_decision(&self) -> bool {
        self.subject_kind == SUBJECT_NATIVE_CONTROL
            && self.conversation_k.is_none()
            && self.session_k.is_none()
            && self.deliveries.is_empty()
            && self.revision == Some(1)
            && self.body.starts_with(b"{\"finished\":")
    }

    /// An attributed observation is private to the control reducer. It does
    /// not allocate a public decision or send a duplicate terminal event.
    pub(crate) fn is_terminal_evidence(&self) -> bool {
        self.subject_kind == SUBJECT_NATIVE_CONTROL
            && self.conversation_k.is_some()
            && self.session_k.is_none()
            && self.deliveries.is_empty()
            && self.revision == Some(1)
            && matches!(&self.phase,Phase::Immediate{mutation_id,..}
                if mutation_id.starts_with("obs_") &&
                serde_json::from_slice::<serde_json::Value>(&self.body).is_ok_and(|v|
                    v["data"]["change"]["evidence"]["id"].as_str()==Some(mutation_id.as_str())))
    }

    /// Grant revision two closes an existing grant. There is no new user
    /// request ID to reserve, even when the installation is at capacity.
    pub fn is_task_grant_revocation(&self) -> bool {
        self.subject_kind == SUBJECT_TASK_GRANT && self.revision == Some(2)
    }

    pub fn append_bytes(&self) -> usize {
        let name = match &self.phase {
            Phase::Immediate { mutation_id, .. } | Phase::Admission { mutation_id, .. } => {
                mutation_id.len()
            }
            _ => 0,
        };
        self.body.len() + name + 160 + self.deliveries.len() * 32
    }

    fn same_scope(&self, other: &Self) -> bool {
        self.tenant_k == other.tenant_k
            && self.actor_k == other.actor_k
            && self.conversation_k == other.conversation_k
            && self.session_k == other.session_k
    }

    fn validate(&self) -> Result<()> {
        if self.tenant_k <= 0
            || (self.actor_k <= 0
                && !(self.actor_k == 0 && self.subject_kind == SUBJECT_DIRECTORY)
                && !self.is_record_policy()
                && !self.is_idle_close()
                && !self.is_system_route())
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
            if self.subject_kind == SUBJECT_DIRECTORY {
                if self.actor_k != 0
                    || !mutation_id.starts_with('\u{3}')
                    || !matches!(self.phase, Phase::Immediate { .. })
                    || !self.deliveries.is_empty()
                {
                    return Err(Error::Invalid("directory address"));
                }
            } else if self.subject_kind == SUBJECT_RETENTION {
                if mutation_id != &format!("\u{2}{}", self.subject_k)
                    || !matches!(self.phase, Phase::Immediate { .. })
                    || self.revision.is_some()
                    || self.conversation_k.is_some()
                    || self.session_k.is_some()
                    || !self.deliveries.is_empty()
                {
                    return Err(Error::Invalid("retention address"));
                }
            } else if matches!(
                self.subject_kind,
                SUBJECT_EXPIRY | SUBJECT_RECEIPT | SUBJECT_INVITATION
            ) {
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
              AND o.subject_kind NOT IN (12,13,16)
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

fn execute(
    c: &Connection,
    sql: &str,
    args: impl Params,
    expected: usize,
    #[cfg(feature = "test-support")] facts: &[Encoded<'_>],
) -> Result<()> {
    let changed = c
        .prepare_cached(sql)
        .map_err(storage)?
        .execute(args)
        .map_err(|e| {
            // Only an unambiguous failed movement fact may wake the
            // post-publication fixture. Never trace SQL or the sealed body.
            #[cfg(feature = "test-support")]
            if let ([row], rusqlite::Error::SqliteFailure(code, _)) = (facts, &e) {
                if row.fact.subject_kind == SUBJECT_MOVEMENT && row.terminal {
                    if let Some(attempt) = row.attempt {
                        tracing::debug!(
                            target: "connect_durable::movement_terminal_sql",
                            original_seq = row.original,
                            attempt_seq = attempt,
                            sqlite_extended_code = code.extended_code,
                            "Movement terminal append failed"
                        );
                    }
                }
            }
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

mod consultation;
pub use consultation::{
    consultation_child, consultation_children, consultation_children_digest,
    consultation_join_input,
};

/// A Session task and its private receipt are one mutation. This is the
/// only exception to the reserved task subject on the Session worker.
/// Task policy and the installation witness live in the Store reducer.
fn task_session_charge(tx: &Tx<'_>, facts: &[Fact]) -> Result<u64> {
    use sha2::{Digest, Sha256};
    #[derive(serde::Deserialize)]
    struct Parent {
        task_intent: String,
        request: Request,
    }
    #[derive(serde::Deserialize)]
    struct Request {
        operation_id: String,
    }
    #[derive(serde::Deserialize)]
    struct Signed {
        decision: serde_json::Value,
        witness: [u8; 32],
    }
    #[derive(serde::Deserialize)]
    struct Decision {
        intent: String,
        paired: (i64, i64, [u8; 32]),
        original: Original,
        events: Vec<serde::de::IgnoredAny>,
        lifecycle: Vec<serde::de::IgnoredAny>,
    }
    #[derive(serde::Deserialize)]
    struct Original {
        wire_request_id: String,
    }
    let invalid = || Error::Invalid("unmatched Session task receipt");
    let [departures @ .., parent, effect] = facts else {
        return Err(invalid());
    };
    // Explicit End alone may close appearances in front of the signed
    // pair. The Session owner also checks the signed issue against every
    // exact row at restore. No other auxiliary subject can use this path.
    if !departures.is_empty() {
        if !matches!(parent.phase, Phase::Settlement { terminal: true, .. }) {
            return Err(invalid());
        }
        let mut seen = std::collections::HashSet::new();
        for row in departures {
            let event: serde_json::Value =
                serde_json::from_slice(&row.body).map_err(|_| invalid())?;
            let left = &event["data"]["data"];
            let calculated: [u8; 32] = Sha256::digest(&row.body).into();
            let mut name = String::from("life_");
            use std::fmt::Write as _;
            for byte in calculated {
                write!(name, "{byte:02x}").map_err(|_| invalid())?;
            }
            if row.subject_kind != 8
                || row.subject_k != parent.subject_k
                || row.tenant_k != parent.tenant_k
                || row.actor_k != parent.actor_k
                || row.session_k != parent.session_k
                || row.conversation_k != parent.conversation_k
                || row.occurred_ms != parent.occurred_ms
                || row
                    .deliveries
                    .iter()
                    .any(|d| !parent.deliveries.contains(d))
                || event["data"]["kind"] != "session_participant_left"
                || event["terminal"] != false
                || !seen.insert(
                    left["participant_id"]
                        .as_str()
                        .ok_or_else(invalid)?
                        .to_owned(),
                )
                || !matches!(&row.phase, Phase::Immediate { mutation_id, digest }
                    if mutation_id == &name && *digest == calculated)
            {
                return Err(invalid());
            }
        }
    }
    if parent.subject_kind != 7
        || parent.session_k != Some(parent.subject_k)
        || parent.conversation_k.is_none()
        || parent.tenant_k != effect.tenant_k
        || parent.actor_k != effect.actor_k
        || parent.conversation_k != effect.conversation_k
        || effect.session_k.is_some()
        || effect.subject_kind != SUBJECT_TASK_EFFECT
        || effect.revision != Some(1)
        || effect.subject_k != parent.subject_k
        || effect.occurred_ms != parent.occurred_ms
        || !effect.deliveries.is_empty()
        || !matches!(&effect.phase, Phase::Immediate { mutation_id, .. } if mutation_id.starts_with("task_effect_"))
    {
        return Err(invalid());
    }
    let p: Parent = serde_json::from_slice(&parent.body).map_err(|_| invalid())?;
    let signed: Signed = serde_json::from_slice(&effect.body).map_err(|_| invalid())?;
    let mut decision = signed.decision;
    decision.sort_all_objects();
    let canonical =
        serde_json::to_vec(&("delegated-effect/v1", &decision)).map_err(|_| invalid())?;
    let ids = tx.live.moves.ids.as_ref().ok_or(Error::Storage)?;
    if !ids.verify_close_witness(tx.installation, &canonical, &signed.witness) {
        return Err(invalid());
    }
    let d: Decision = serde_json::from_value(decision).map_err(|_| invalid())?;
    let wire = d.original.wire_request_id;
    if !wire.starts_with("task-")
        || p.request.operation_id != wire
        || p.task_intent != d.intent
        || d.paired
            != (
                parent.subject_k,
                parent.occurred_ms,
                Sha256::digest(&parent.body).into(),
            )
        || d.events.len() != 3
        || d.lifecycle.len() > 1
        || match &parent.phase {
            Phase::Immediate { mutation_id, .. } => mutation_id != &wire,
            Phase::Settlement { terminal: true, .. } => false,
            _ => true,
        }
    {
        return Err(invalid());
    }
    Ok((d.events.len() + d.lifecycle.len()) as u64)
}

impl Tx<'_> {
    /// Append the Session and signed task side effect in one fact INSERT,
    /// with at most one additional INSERT for the addressed Session audience.
    pub fn append_task_session(&mut self, facts: &[Fact]) -> Result<Vec<i64>> {
        if std::mem::replace(&mut self.session_appended, true) {
            return self.poison(Error::Conflict("one Session journal batch per job"));
        }
        match consultation::standalone(facts)
            .and_then(|()| task_session_charge(self, facts))
            .and_then(|count| self.charge_task_events(count))
            .and_then(|()| self.append_session_batch(facts))
        {
            Ok(sequences) => Ok(sequences),
            Err(error) => self.poison(error),
        }
    }
}

impl Tx<'_> {
    /// Append an atomic job in sequence order. Any refusal poisons this job,
    /// even if its closure ignores the error. Publish only after commit.
    pub fn append_session_facts(&mut self, facts: &[Fact]) -> Result<Vec<i64>> {
        if std::mem::replace(&mut self.session_appended, true) {
            return self.poison(Error::Conflict("one Session journal batch per job"));
        }
        if facts.iter().any(|f| {
            matches!(
                f.subject_kind,
                SUBJECT_EXPIRY
                    | SUBJECT_DIRECTORY
                    | SUBJECT_INVITATION
                    | SUBJECT_MESSAGE
                    | SUBJECT_RECEIPT_STATE
                    | SUBJECT_ARTIFACT
                    | SUBJECT_ARTIFACT_RANGE
                    | SUBJECT_WORK
                    | SUBJECT_TASK_EFFECT
                    | SUBJECT_PROVIDER_JOB
                    | SUBJECT_TASK_REPLY
                    | SUBJECT_MEMBERSHIP
                    | SUBJECT_HISTORY_SOURCE
                    | SUBJECT_ROLE_CHANGE
                    | SUBJECT_PROVISIONING
                    | SUBJECT_RECORD
                    | SUBJECT_RECORD_OBJECT
                    | SUBJECT_PROTECTED_PARENT
                    | SUBJECT_PRIVATE_CONSULTATION
                    | SUBJECT_TASK_GRANT
                    | SUBJECT_NATIVE_ATTEMPT
                    | SUBJECT_NATIVE_CONTROL
                    | SUBJECT_NATIVE_COMMAND
                    | SUBJECT_NATIVE_DATA_WRITE
                    | SUBJECT_ROUTING
                    | SUBJECT_TELEPHONE
                    | SUBJECT_ASSISTANT_LIFECYCLE
                    | SUBJECT_PROVIDER_EFFECT
                    | SUBJECT_INCOMING_CONTACT
                    | SUBJECT_RELEASE_CUSTODY
                    | SUBJECT_CREDENTIAL_GRANT
                    | SUBJECT_CONNECTION_PREPARATION
                    | SUBJECT_MOVEMENT
                    | SUBJECT_DEVICE
                    | SUBJECT_RECEIPT
                    | SUBJECT_RETENTION
            )
        }) {
            return self.poison(Error::Invalid("reserved journal subject"));
        }
        match consultation::standalone(facts).and_then(|()| self.append_session_batch(facts)) {
            Ok(sequences) => Ok(sequences),
            Err(error) => self.poison(error),
        }
    }

    fn append_session_batch(&mut self, facts: &[Fact]) -> Result<Vec<i64>> {
        if facts.is_empty() || facts.len() > MAX_FACTS {
            return Err(Error::Invalid("Session batch size"));
        }
        for f in facts {
            if let Some(undo) = self.live.moves.observe_retention(f, self.installation)? {
                self.undo.push(undo)
            }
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

    pub(crate) fn write_batch(&mut self, facts: &[Fact]) -> Result<Vec<i64>> {
        // Every Session append, including a deferred movement or device
        // batch, must expose the same pre-COMMIT rollback point to tests.
        #[cfg(feature = "fault-injection")]
        self.arm_commit_fault(facts)?;
        // Large recovery jobs can flush a page inside the job closure,
        // before the worker reaches its final transaction check.
        if self.sql.is_autocommit() {
            return self.poison(Error::Storage);
        }
        let rows = |kinds: &[i64]| -> u64 {
            facts
                .iter()
                .filter(|f| kinds.contains(&f.subject_kind))
                .map(|f| f.deliveries.len() as u64)
                .sum()
        };
        self.record_deliveries(rows(&[
            SUBJECT_MOVEMENT,
            SUBJECT_DEVICE,
            SUBJECT_INVITATION,
        ]))?;
        // No permit paid for a call's own rows, so what was worked out
        // before they arrived no longer holds.
        self.record_session_deliveries(rows(&[SUBJECT_SESSION, SUBJECT_LIFECYCLE]))?;
        if let Some(store) = &self.live.originals.store {
            store.lock().map_err(|_| Error::Storage)?.check(
                facts,
                None,
                &self.live.originals.pending,
            )?;
        }
        let (sequences, bytes) = append(
            self.sql,
            self.keys.session_seq,
            facts,
            self.keys.shared_operations && self.live.originals.store.is_none(),
            self.keys.shared_journal,
            self.keys.ordinary_high,
        )?;
        self.session_run = self.keys.ordinary_high.map(|anchor| (sequences[0], anchor));
        self.bytes += bytes;
        self.keys.session_seq = *sequences.last().ok_or(Error::Storage)?;
        Ok(sequences)
    }
}

pub(crate) fn append(
    sqlite: &Connection,
    high: i64,
    facts: &[Fact],
    shared_operations: bool,
    shared_journal: bool,
    mounted_anchor: Option<i64>,
) -> Result<(Vec<i64>, usize)> {
    if facts.is_empty() || facts.len() > MAX_FACTS {
        return Err(Error::Invalid("Session batch size"));
    }
    #[cfg(feature = "test-support")]
    let _journal = crate::statement_probe::JournalScope::on(sqlite);

    let mut rows = Vec::with_capacity(facts.len());
    let mut deliveries = 0;
    let mut bytes = 0;
    let mut linked = false;
    for fact in facts {
        let seq = high
            .checked_add(rows.len() as i64 + 1)
            .ok_or(Error::Storage)?;
        // Private receipts have already been folded and signed in exact
        // sequence order. An admission and its local result can be in one
        // INSERT, and a provider settlement can follow the operation answer.
        let receipt = fact.subject_kind == SUBJECT_RECEIPT;
        let bound = if receipt { seq - 1 } else { high };
        let row = Encoded::encode(fact, seq, bound, &rows)?;
        deliveries += fact.deliveries.len();
        bytes += fact.append_bytes();
        if deliveries > MAX_DELIVERIES || bytes > check::MAX_BODY {
            return Err(Error::Invalid("Session batch budget"));
        }
        // The movement writer has already folded these reserved subjects
        // against its private state, in exact append order. Other subjects
        // still require SQL validation of their original and attempt links.
        linked |= row.original <= high
            && !matches!(
                fact.subject_kind,
                SUBJECT_MOVEMENT | SUBJECT_DEVICE | SUBJECT_RECEIPT
            );
        if receipt {
            rows.push(row);
            continue;
        }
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
    // A singleton in a standalone file needs no Store anchor or
    // external name fence. SQLite can allocate the next integer key.
    // The signed sequence is authoritative. An unexpected assignment
    // fails the whole job, including any provisional Rust changes.
    let implicit_key = !shared_operations
        && !shared_journal
        && rows.len() == 1
        && rows[0].fact.subject_kind == SUBJECT_RECEIPT;
    let mut sql = String::from("INSERT INTO durable_journal_facts ");
    let values = if implicit_key {
        sql.push('(');
        sql.push_str(COLUMNS.strip_prefix("(seq,").ok_or(Error::Storage)?);
        String::from("(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")
    } else {
        sql.push_str(COLUMNS);
        vec!["(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"; rows.len()].join(",")
    };
    // The private retirement namespace starts with U+0002. Public
    // commands cannot claim it or collide with a retirement checkpoint.
    let check_name = shared_operations
        && rows.iter().any(|row| {
            row.mutation.is_some()
                && !row.fact.is_record_policy()
                && !row.fact.is_idle_close()
                && !row.fact.is_system_route()
                && !matches!(row.fact.subject_kind, SUBJECT_RETENTION | SUBJECT_DIRECTORY)
        });
    if shared_journal || linked || check_name {
        // The installed allocator belongs to the same writer fence, even
        // after ordinary writes in this job. Before mount only, obtain the
        // AUTOINCREMENT prefix in the INSERT itself.
        if shared_journal {
            sql.pop();
            sql.push_str(",ordinary_anchor)");
        }
        let materialize = if linked { "MATERIALIZED " } else { "" };
        sql.push_str(&format!(
            " WITH b{COLUMNS} AS {materialize}(VALUES {values}) SELECT b.*"
        ));
        if mounted_anchor.is_some() {
            sql.push_str(",?");
        } else if shared_journal {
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
        .skip(usize::from(implicit_key))
        .chain(mounted_anchor.as_ref().map(|n| n as &dyn ToSql))
        .chain(linked.then_some(&high as &dyn ToSql));
    execute(
        sqlite,
        &sql,
        params_from_iter(fields),
        rows.len(),
        #[cfg(feature = "test-support")]
        &rows,
    )?;
    if implicit_key && sqlite.last_insert_rowid() != rows[0].seq {
        return Err(Error::Storage);
    }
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
        execute(
            sqlite,
            &sql,
            params_from_iter(fields),
            deliveries,
            #[cfg(feature = "test-support")]
            &[],
        )?;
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
   AND ((o.subject_kind NOT IN (12,13,16) AND f.subject_kind NOT IN (12,13,16))
        OR (o.subject_kind=f.subject_kind AND o.subject_k=f.subject_k))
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
    /// A proven absence on the ordered writer allows retry after a rollback.
    /// Presence alone can never establish the contents of a receipt. A fenced
    /// installation must first be restored from its journal.
    pub fn session_mutation_absent(
        &self,
        tenant_k: i64,
        actor_k: i64,
        mutation_id: &str,
    ) -> Result<bool> {
        mutation(mutation_id)?;
        if tenant_k <= 0 || actor_k <= 0 {
            return Err(Error::Invalid("Session mutation namespace"));
        }
        let originals = self.originals.ok_or(Error::Closed)?;
        Ok(!originals.occupied(crate::originals::Name::new(
            tenant_k,
            actor_k,
            mutation_id.as_bytes(),
        )))
    }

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
        if let Some(entry) = &item {
            let f = &entry.fact;
            if latest
                && f.subject_kind == SUBJECT_RECEIPT
                && self
                    .moves
                    .ok_or(Error::Storage)?
                    .receipt_sequence(tenant_k, crate::OpKey(f.subject_k))
                    .is_none()
            {
                return Ok(None);
            }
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

    /// Cold activation only. Lifecycle rows are keyed by Session but replacement
    /// settlements are keyed by operation. Read both in journal order from the
    /// membership replay snapshot, including settlements since this boot.
    /// A paired SIP Unknown can carry a physical cut. The typed reader
    /// distinguishes that finish from a dial answer or unresolved attempt.
    pub fn session_observations(
        &self,
        tenant_k: i64,
        conversation_k: i64,
        session_k: i64,
        after: i64,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        page(after, limit)?;
        if tenant_k <= 0 || conversation_k <= 0 || session_k <= 0 {
            return Err(Error::Invalid("Session observation scope"));
        }
        self.session_page(
            "WHERE f.tenant_k=?1 AND f.conversation_k=?2 AND f.session_k=?3 AND f.seq>?4
             AND (f.subject_kind=?5 OR (f.subject_kind=?6 AND ((f.kind=5 AND f.terminal=1) OR f.kind=6)))
             ORDER BY f.seq LIMIT ?7",
            params![
                tenant_k,
                conversation_k,
                session_k,
                after,
                SUBJECT_LIFECYCLE,
                SUBJECT_MOVEMENT,
                limit
            ],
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
        if subject_kind == SUBJECT_RECEIPT {
            let Some(original) = self
                .moves
                .ok_or(Error::Storage)?
                .receipt_sequence(tenant_k, crate::OpKey(subject_k))
            else {
                return Ok(Vec::new());
            };
            return self.session_page(
                "WHERE f.original_seq=?1 AND f.tenant_k=?2 AND f.subject_kind=?3 AND f.subject_k=?4
                 AND f.seq>?5 ORDER BY f.seq LIMIT ?6",
                params![original, tenant_k, subject_kind, subject_k, after, limit],
                None,
            );
        }
        self.session_page(
            "WHERE f.tenant_k=?1 AND f.subject_kind<>16 AND f.subject_kind=?2 AND f.subject_k=?3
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
    pub(crate) fn session_page(
        &self,
        filter: &str,
        args: impl Params,
        recipient: Option<i64>,
    ) -> Result<Vec<Entry>> {
        page_in(self.sql, filter, args, recipient)
    }
}

/// Protected file inspection verifies provisioning and private grant
/// decisions in commit order without starting the mounted service.
pub fn credential_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND f.subject_kind IN (?2,?3) ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_PROVISIONING, SUBJECT_CREDENTIAL_GRANT],
        None,
    )
}

/// The identity directory is reconstructed before dependent domains open.
pub fn provisioning_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND f.subject_kind=?2 ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_PROVISIONING],
        None,
    )
}

/// Read a bounded page during installation before the runtime accepts work.
/// Only the typed owner verifies a sealed application payload.
pub fn application_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(sql, "WHERE f.seq>?1 AND f.subject_kind IN (21,22,25,28,29,32,33,35,36,37,43) ORDER BY f.seq LIMIT 64",
        [after], None)
}

/// Only activation can open a private routing or telephone payload.
pub fn routing_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND f.subject_kind=?2 ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_ROUTING],
        None,
    )
}
pub fn telephone_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND f.subject_kind=?2 ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_TELEPHONE],
        None,
    )
}

/// Private instance and update progress. Only safe lifecycle events have addresses.
pub fn assistant_lifecycle_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND f.subject_kind=?2 ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_ASSISTANT_LIFECYCLE],
        None,
    )
}

/// Ordered provider effects, including private observations without delivery.
pub fn provider_effect_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND f.subject_kind IN (?2,?3) ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_PROVIDER_EFFECT, SUBJECT_INCOMING_CONTACT],
        None,
    )
}

/// Recover release custody independently of user command and event quotas.
pub fn release_custody_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND f.subject_kind=?2 ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_RELEASE_CUSTODY],
        None,
    )
}

/// Read the original direct offer up to its confirmed Ready observation.
/// This is a cold custody check, scoped to one indexed parent. The caller
/// replays the signed command and rejects an incomplete or truncated prefix.
pub fn native_offer_origin(
    sql: &Connection,
    tenant: i64,
    parent: i64,
    first: i64,
    ready: i64,
) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.tenant_k=?1 AND f.subject_kind<>16 AND f.subject_kind=?2 AND f.subject_k=?3
         AND f.seq BETWEEN ?4 AND ?5 ORDER BY f.seq LIMIT 8",
        [tenant, SUBJECT_NATIVE_COMMAND, parent, first, ready],
        None,
    )
}

/// Recover signed private preparations and their frozen delivery audience.
pub fn preparation_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND f.subject_kind=?2 ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_CONNECTION_PREPARATION],
        None,
    )
}

/// Inventory reads only the object history visible to this snapshot transaction.
pub fn record_snapshot_page(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND f.subject_kind IN (?2,?3) ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_RECORD_OBJECT, SUBJECT_RECORD],
        None,
    )
}

/// Every physical receiver has one ordered stream revision, including
/// changes that alternate between private consultation and handoff.
/// Read configured Session child candidates too. A truncated private
/// binding must be detectable even if its own fact has disappeared.
pub fn native_attempts(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND (f.subject_kind IN (?2,?3,?4,?5,?6)
            OR (f.subject_kind=7 AND f.mutation_id GLOB 'pvj_*')) ORDER BY f.seq LIMIT 64",
        [
            after,
            SUBJECT_NATIVE_COMMAND,
            SUBJECT_NATIVE_DATA_WRITE,
            SUBJECT_NATIVE_ATTEMPT,
            SUBJECT_NATIVE_CONTROL,
            SUBJECT_PRIVATE_CONSULTATION,
        ],
        None,
    )
}

/// The first membership fact at one conversation address, whichever tenant
/// owns it. Start-up close-outs know only the address in their durable row.
/// A journaled tenant may have no parent row, so seek each one in the index.
pub fn room_opening_at(sql: &Connection, conversation_k: i64) -> Result<Option<Entry>> {
    Ok(page_in(
        sql,
        "WHERE f.tenant_k IN (WITH RECURSIVE owner(k) AS (
            SELECT min(tenant_k) FROM durable_journal_facts
            UNION ALL SELECT (SELECT min(tenant_k) FROM durable_journal_facts WHERE tenant_k>owner.k)
            FROM owner WHERE owner.k IS NOT NULL) SELECT k FROM owner WHERE k IS NOT NULL)
        AND f.conversation_k=?1 AND f.subject_kind=?2 ORDER BY f.seq LIMIT 1",
        [conversation_k, SUBJECT_MEMBERSHIP],
        None,
    )?
    .pop())
}

/// The first membership fact of one room before a journal cut. A room opened
/// by the mounted writer has its signed opening here and no parent row.
pub fn room_opening(
    sql: &Connection,
    tenant_k: i64,
    conversation_k: i64,
    before: i64,
) -> Result<Option<Entry>> {
    Ok(page_in(
        sql,
        "WHERE f.tenant_k=?1 AND f.conversation_k=?2 AND f.seq<?3 AND f.subject_kind=?4
        ORDER BY f.seq LIMIT 1",
        [tenant_k, conversation_k, before, SUBJECT_MEMBERSHIP],
        None,
    )?
    .pop())
}

/// A role transfer is one sealed topology change followed by issuer
/// progress and its two addressed default role notices. Include terminal
/// explicit closures in order so later withdrawals see their real revision.
pub fn membership_recovery(sql: &Connection, after: i64) -> Result<Vec<Entry>> {
    page_in(
        sql,
        "WHERE f.seq>?1 AND (f.subject_kind IN (26,27,28,30)
        OR (f.subject_kind=?2 AND f.kind IN (1,3))
        OR (f.subject_kind=7 AND f.mutation_id GLOB 'topology_*'))
        ORDER BY f.seq LIMIT 64",
        [after, SUBJECT_CONVERSATION_CLOSE],
        None,
    )
}

fn page_in(
    sql: &Connection,
    filter: &str,
    args: impl Params,
    recipient: Option<i64>,
) -> Result<Vec<Entry>> {
    let mut entries = Vec::new();
    {
        let mut stmt = sql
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
    let deliveries_sql = format!(
        "SELECT seq,recipient_k,membership_epoch,projection FROM durable_journal_deliveries
           WHERE seq IN ({values}){scope} ORDER BY seq,recipient_k"
    );
    let mut stmt = sql.prepare_cached(&deliveries_sql).map_err(storage)?;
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

// The shared operation guard composes the bootstrap relation with a
// single journal address seek. Match the partial index predicate explicitly.
macro_rules! assigned_owner {
    ($tenant:literal,$key:literal) => {
        concat!(
            "SELECT json_extract(CAST(i.body AS TEXT),'$.decision.tenant'),i.tenant_k,
                json_extract(CAST(i.body AS TEXT),'$.decision.person.id')
                FROM durable_journal_facts i INDEXED BY journal_subject
              WHERE i.tenant_k=",
            $tenant,
            " AND i.subject_kind<>16 AND i.subject_kind=28 AND i.subject_k=",
            $key,
            " AND i.revision=3"
        )
    };
}
pub(crate) use assigned_owner;

// Seek only the tenant authenticated by the snapshot owner.
pub(crate) const PUBLISHED_MOVEMENTS: &str =
    "SELECT a.seq,a.subject_k FROM durable_journal_facts a INDEXED BY journal_conversation
     JOIN durable_journal_facts z INDEXED BY journal_terminal
       ON z.original_seq=a.seq AND z.terminal=1
     WHERE a.tenant_k=?1 AND a.conversation_k=?2 AND a.session_k=?3
       AND a.subject_kind=?4 AND a.kind=2 AND z.kind=5";

pub(crate) fn movement_page(count: usize, limit: usize) -> String {
    format!(
        "WHERE f.seq IN (SELECT p.seq FROM durable_journal_facts p INDEXED BY journal_phases
          WHERE p.original_seq IN ({}) AND p.seq>? ORDER BY p.seq LIMIT {limit}) ORDER BY f.seq",
        vec!["?"; count].join(",")
    )
}

/// Stream the cold journal order to the rank owner. Keep schema knowledge
/// here so the owner needs no SQL statements for Session facts.
pub(crate) fn visit_order(
    c: &Connection,
    mut visit: impl FnMut(i64, i64) -> Result<()>,
) -> Result<()> {
    let mut q = c
        .prepare("SELECT seq,ordinary_anchor FROM main.durable_journal_facts ORDER BY seq")
        .map_err(storage)?;
    let mut rows = q.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        visit(row.get(0).map_err(storage)?, row.get(1).map_err(storage)?)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/support/order_fixture.rs"]
pub(crate) mod order_fixture;
