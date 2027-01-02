//! Bind the ordered Session journal to sealed Store projections. Device
//! and replacement transitions publish their operation and audience from
//! the original durable facts. Neither path mirrors entries into the
//! ordinary Store journal. The operation marker is internal to projection.
pub(crate) mod device;
pub(crate) mod ends;
pub(crate) mod offer;
use crate::journal_append::{append_new, JournalRow};
use connect_protocol::{Error, Result};
use rusqlite::Connection;

/// Set by this writer only: the event reader projects a marked operation
/// entry from its own data instead of connect-store's `operations` table.
pub(crate) const MARKER: &str = "runtime_operation";

/// The page has already checked the actor, current membership epoch and
/// operation.get. Use the current command and recipient grants here, before
/// projecting any operation data. A missing original scope never grants
/// an audience, even to a wildcard recipient.
pub(crate) fn visible(actor: &crate::Actor, data: &serde_json::Value) -> bool {
    if data[MARKER] != serde_json::Value::Bool(true)
        || data["command_type"] != "connection.replace"
        || !actor.permits("connection.replace")
    {
        return false;
    }
    match &data["replacement_subjects"] {
        serde_json::Value::Array(covered) if covered.len() == 2 => covered.iter().all(|id| {
            id.as_str()
                .is_some_and(|id| !id.is_empty() && actor.permits_recipient(id))
        }),
        _ => false,
    }
}

/// One client-visible entry. Operation entries are checked and marked by
/// the writer. Only a sealed ordinary offer can issue Connection deliveries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeJournalEntry {
    id: String,
    recipient: String,
    conversation_id: String,
    kind: String,
    data_json: String,
    resource_revision: u64,
    membership: Option<(String, u64)>,
    connection_source: Option<String>,
}

impl RuntimeJournalEntry {
    /// Recovery window for resolving names and batching independent facts.
    pub const WRITE_BATCH: usize = crate::events::JOURNAL_WRITE_BATCH;

    /// The operation ID, public record ID and state are required in
    /// `data_json`. Passing a Connection kind cannot produce a Connection.
    pub fn operation(
        id: String,
        recipient: String,
        conversation_id: String,
        kind: String,
        data_json: String,
        resource_revision: u64,
        membership: Option<(String, u64)>,
    ) -> Self {
        Self {
            id,
            recipient,
            conversation_id,
            kind,
            data_json,
            resource_revision,
            membership,
            connection_source: None,
        }
    }

    pub(crate) fn connection(mut self, provenance: String) -> Self {
        self.connection_source = Some(provenance);
        self
    }

    pub fn data_json(&self) -> &str {
        &self.data_json
    }

    /// Payload bound for the durable group's byte cap. Includes fixed
    /// column bindings and the operation marker inserted by the writer.
    pub fn bound_bytes(&self) -> usize {
        96 + self.id.len()
            + self.recipient.len()
            + self.conversation_id.len()
            + self.kind.len()
            + self.data_json.len()
            + self.connection_source.as_ref().map_or(0, String::len)
            + self.membership.as_ref().map_or(0, |m| m.0.len())
    }
}

#[derive(serde::Serialize)]
struct LedgerSource<'a> {
    kind: &'static str,
    correlation_id: &'a str,
}

impl RuntimeJournalEntry {
    /// Only sealed Connection deliveries can enter the unmarked branch.
    fn journal_row(&self) -> Result<JournalRow<'_>> {
        let mut row = JournalRow {
            resource_revision: Some(self.resource_revision),
            recipient_participant_id: self.membership.as_ref().map(|m| m.0.as_str()),
            recipient_epoch: self.membership.as_ref().map(|m| m.1),
            ..JournalRow::new(
                self.id.clone(),
                &self.recipient,
                &self.conversation_id,
                &self.kind,
            )
        };
        if let Some(provenance) = &self.connection_source {
            row.source_json = Some(provenance.clone());
            row.data_json = Some(self.data_json.clone());
            return Ok(row);
        }
        if !self.kind.starts_with("operation_") {
            return Err(Error::new(
                "invalid-request",
                "A runtime journal entry must be an operation entry",
            ));
        }
        let mut data: serde_json::Value =
            serde_json::from_str(&self.data_json).map_err(|_| Error::storage())?;
        let (Some(operation), Some(_), Some(_)) = (
            data["operation_id"].as_str(),
            data["record_id"].as_str(),
            data["state"].as_str(),
        ) else {
            return Err(Error::new(
                "invalid-request",
                "A runtime journal entry must name its operation",
            ));
        };
        // A receipt or another resource kind changes the derived source
        // or revision. Only plain, epoch-bound operations are complete.
        if self.membership.is_some()
            && data["receipt"].is_null()
            && data["source_kind"].is_null()
            && !operation.chars().any(char::is_control)
        {
            row.source_json = Some(
                serde_json::to_string(&LedgerSource {
                    kind: "operation-ledger",
                    correlation_id: operation,
                })
                .map_err(|_| Error::storage())?,
            );
        }
        data[MARKER] = serde_json::Value::Bool(true);
        row.data_json = Some(serde_json::to_string(&data).map_err(|_| Error::storage())?);
        Ok(row)
    }
}

/// Append `entries` on `c`, inside the caller's open transaction, skipping
/// any whose ID is already in the journal (in the same statement). Returns
/// how many were written. Reads no capacity: the runtime reserved room for
/// these terminal facts at admission.
///
/// `c` is either a Store connection or connect-durable's write connection
/// inside a job ([`register_runtime_journal_writer`] ran on it), so the
/// entries commit in the same transaction as the finish or close-out that
/// produced them. The caller holds a [`RuntimeJournalUnit`] around that
/// transaction so this Store's in-process facts see the change.
pub(crate) fn append_runtime_journal_in(
    c: &Connection,
    entries: &[RuntimeJournalEntry],
) -> Result<usize> {
    let _ordered = Ordered::enter();
    append(c, entries)
}

fn append(c: &Connection, entries: &[RuntimeJournalEntry]) -> Result<usize> {
    if entries.is_empty() {
        return Ok(0);
    }
    let rows = entries
        .iter()
        .map(RuntimeJournalEntry::journal_row)
        .collect::<Result<Vec<_>>>()?;
    append_new(c, &rows)
}

/// The conversation's declared primary key survives compaction and cannot
/// be reused when a conversation is deleted. The Session owner reads it
/// once, when the Session opens (boundary entry 3's transition), and a
/// runtime operation's durable record carries it.
pub(crate) fn conversation_key_in(c: &Connection, conversation_id: &str) -> Result<Option<i64>> {
    if let Some(index) = crate::membership::journal::index(c) {
        return crate::membership::journal::address_key(&index, conversation_id);
    }
    c.prepare_cached("SELECT conversation_k FROM conversations WHERE id=?1")
        .and_then(|mut s| {
            rusqlite::OptionalExtension::optional(s.query_row([conversation_id], |r| r.get(0)))
        })
        .map_err(|_| Error::storage())
}

/// The conversation ID a key names (start-up close-outs, which journal from
/// the durable row alone).
pub(crate) fn conversation_id_in(c: &Connection, key: i64) -> Result<Option<String>> {
    if let Some(index) = crate::membership::journal::index(c) {
        return crate::membership::journal::address_id(&index, key);
    }
    let stored = c
        .prepare_cached("SELECT id FROM conversations WHERE conversation_k=?1")
        .and_then(|mut s| rusqlite::OptionalExtension::optional(s.query_row([key], |r| r.get(0))))
        .map_err(|_| Error::storage())?;
    match stored {
        Some(id) => Ok(Some(id)),
        None => crate::membership::journal::opening::id_at(c, key),
    }
}

/// Prepare a connection that is not a Store handle (connect-durable's write
/// connection) for [`append_runtime_journal_in`]: enforce the Store's
/// foreign keys on it, as every Store connection does, and register the two
/// SQL functions the journal's insert guard calls. The writer guard registered
/// here admits only the journal append's own bookkeeping, and only while
/// the append runs on that thread: every other guarded Store write through
/// this connection is refused. False if registration failed.
pub(crate) fn register_runtime_journal_writer(c: &Connection) -> bool {
    use rusqlite::functions::FunctionFlags;
    let guard = c.create_scalar_function(
        crate::authority_writer_boundary::FUNCTION,
        2,
        FunctionFlags::SQLITE_UTF8,
        |context| {
            let kind = context.get::<String>(0)?;
            let id = context.get::<Option<String>>(1)?;
            if kind == "bookkeeping" && id.is_none() && crate::journal_append::appending() {
                Ok(1_i64)
            } else {
                Err(rusqlite::Error::UserFunctionError(Box::new(
                    std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "Only the runtime journal append writes through this connection",
                    ),
                )))
            }
        },
    );
    guard.is_ok()
        && crate::journal_append::register(c).is_ok()
        && c.execute_batch("PRAGMA foreign_keys=ON").is_ok()
        && c.query_row("PRAGMA foreign_keys", [], |r| r.get::<_, i64>(0))
            .is_ok_and(|on| on == 1)
}

thread_local! {
    static ORDERED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Set while the ordered writer appends on this thread, also when it unwinds.
struct Ordered(bool);
impl Ordered {
    fn enter() -> Self {
        Self(ORDERED.replace(true))
    }
}
impl Drop for Ordered {
    fn drop(&mut self) {
        ORDERED.set(self.0);
    }
}

/// Whether the ordered writer is appending on this thread. It charges its
/// rows itself, in `connect_durable::Charges`.
pub(crate) fn ordered() -> bool {
    ORDERED.get()
}

/// For a test that appends to a table of its own, where no budget exists.
#[cfg(test)]
pub(crate) fn as_ordered<T>(body: impl FnOnce() -> T) -> T {
    let _ordered = Ordered::enter();
    body()
}

/// Bind typed journal appends. Session end uses a membership fact. The service
/// cannot use a raw Store writer to bypass the ordered capacity check.
pub fn runtime_transition_journal() -> connect_durable::TransitionJournal {
    connect_durable::TransitionJournal::new(
        register_runtime_journal_writer,
        |c, key| conversation_id_in(c, key).map_err(|_| connect_durable::Error::Storage),
        |c, entries| {
            // A missing admission, wrong operation or lost registration
            // cannot fall through to the ordinary journal.
            for entry in entries {
                if device::project(entry)?.is_some() {
                    return Err(connect_durable::Error::Invalid(
                        "unmatched device projection",
                    ));
                }
            }
            append_runtime_journal_in(c, entries).map_err(|error| {
                if error.code == "invalid-request" {
                    connect_durable::Error::Invalid("runtime journal entry")
                } else {
                    connect_durable::Error::Storage
                }
            })
        },
        RuntimeJournalEntry::bound_bytes,
    )
    .with_movement(|entry: &RuntimeJournalEntry| {
        if entry.connection_source.is_some() || entry.kind != "operation_updated" {
            return Ok(None);
        }
        let row = entry
            .journal_row()
            .map_err(|_| connect_durable::Error::Invalid("movement projection"))?;
        let Some((participant, epoch)) = &entry.membership else {
            return Ok(None);
        };
        Ok(Some(connect_durable::movement_ledger::Projection {
            event_id: entry.id.clone(),
            kind: entry.kind.clone(),
            recipient: entry.recipient.clone(),
            conversation_id: entry.conversation_id.clone(),
            revision: entry.resource_revision,
            participant: participant.clone(),
            epoch: *epoch,
            data_json: row
                .data_json
                .ok_or(connect_durable::Error::Invalid("missing projection"))?,
        }))
    })
    .with_device(device::project)
}

/// Keep the installation alive and bracket admission while the ordered
/// worker writes the shared journal outside of a Store connection.
#[must_use]
pub struct RuntimeJournalUnit {
    change: Option<crate::authority_facts::Change>,
    owner: std::sync::Arc<crate::installation_ownership::InstallationOwnership>,
    growth: Option<u64>,
}

/// The commit or rollback was reported and nothing is held any more, so a
/// reader that is told now can read what was added.
impl Drop for RuntimeJournalUnit {
    fn drop(&mut self) {
        drop(self.change.take());
        self.owner.announce_journal(self.growth);
    }
}

impl crate::Store {
    /// [`conversation_key_in`] on this Store.
    pub fn conversation_key(&self, conversation_id: &str) -> Result<Option<i64>> {
        let c = self.connection()?;
        conversation_key_in(&c, conversation_id)
    }

    /// Resolve a recovery address strictly against the active installation.
    /// Before replay has installed the room directory, even a matching
    /// historical SQL parent cannot authorize a replacement closeout.
    pub fn recovery_conversation(&self, key: i64) -> Result<Option<String>> {
        let owner = self.require_runtime_owner()?;
        let binding = owner
            .session_writer
            .get()
            .filter(|writer| writer.available() && writer.durable.upgrade().is_some())
            .ok_or_else(Error::storage)?;
        crate::membership::journal::address_id(&binding.grants, key)
    }

    /// Bracket a journal transaction on the durable worker.
    pub fn runtime_journal_unit(&self) -> Result<RuntimeJournalUnit> {
        let owner = match self.runtime_ownership.permit(&self.path)? {
            Some(owner) => owner,
            None => crate::installation_ownership::InstallationOwnership::for_store(&self.path)?,
        };
        Ok(RuntimeJournalUnit {
            change: Some(crate::authority_facts::Change::begin(Some(owner.clone()))),
            growth: owner.journal_growth(),
            owner,
        })
    }

    /// Append `entries` in one transaction of this Store, skipping any whose
    /// ID is already in the journal. Returns how many were written.
    pub fn append_runtime_journal(&self, entries: &[RuntimeJournalEntry]) -> Result<usize> {
        if entries.is_empty() {
            return Ok(0);
        }
        if entries
            .iter()
            .any(|entry| entry.connection_source.is_some())
        {
            return Err(Error::new(
                "invalid-request",
                "Connection deliveries require their durable transaction",
            ));
        }
        let mut connection = self.connection_for_local_mutation()?;
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let written = append(&tx, entries)?;
        // This convenience path has no durable reservation. Check the
        // actual insert count inside the transaction so a duplicate at
        // capacity still succeeds without spending another writer's hold.
        if written != 0 && !crate::tasks::budget::journal(&tx, self.limits.journal_events, 0)? {
            return Err(Error::new(
                "capacity-exceeded",
                "Runtime journal capacity exhausted",
            ));
        }
        tx.commit().map_err(|_| Error::storage())?;
        Ok(written)
    }
}

#[cfg(test)]
mod tests;
