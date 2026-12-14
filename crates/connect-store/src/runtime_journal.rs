//! Journal entries of commands owned by the Session runtime (D6), during the
//! transition (boundary entry 6).
//!
//! The journal moves as its own step, its writer and every reader together.
//! Until then a switched command's client-visible entries go through the one
//! journal writer, [`crate::journal_append`], called by the service's durable
//! binding within the same transaction as the durable outcome. So
//! there is one journal and one writer, and no switched command writes
//! `durable_journal`.
//!
//! The operation itself lives in `connect-durable`, not in this crate's
//! `operations` table, so an entry names it in its data (`operation_id`,
//! `record_id`, `state`) and leaves `operation_record_id` empty; this writer
//! marks the entry ([`MARKER`]) and the event reader projects a marked entry
//! from its data. Entry IDs are chosen
//! by the caller and stable across retries: an entry already present is not
//! written again, so retrying a finish whose journal write failed appends each
//! entry once.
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
    /// Maximum number of rows in one ordered Store journal INSERT.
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
pub fn append_runtime_journal_in(c: &Connection, entries: &[RuntimeJournalEntry]) -> Result<usize> {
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
pub fn conversation_key_in(c: &Connection, conversation_id: &str) -> Result<Option<i64>> {
    c.prepare_cached("SELECT conversation_k FROM conversations WHERE id=?1")
        .and_then(|mut s| {
            rusqlite::OptionalExtension::optional(s.query_row([conversation_id], |r| r.get(0)))
        })
        .map_err(|_| Error::storage())
}

/// The conversation ID a key names (start-up close-outs, which journal from
/// the durable row alone).
pub fn conversation_id_in(c: &Connection, key: i64) -> Result<Option<String>> {
    c.prepare_cached("SELECT id FROM conversations WHERE conversation_k=?1")
        .and_then(|mut s| rusqlite::OptionalExtension::optional(s.query_row([key], |r| r.get(0))))
        .map_err(|_| Error::storage())
}

/// Prepare a connection that is not a Store handle (connect-durable's write
/// connection) for [`append_runtime_journal_in`]: enforce the Store's
/// foreign keys on it, as every Store connection does, and register the two
/// SQL functions the journal's insert check calls. The writer guard registered
/// here admits only the journal append's own bookkeeping, and only while
/// the append runs on that thread: every other guarded Store write through
/// this connection is refused. False if registration failed.
pub fn register_runtime_journal_writer(c: &Connection) -> bool {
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

/// Held around a transaction that appends runtime journal entries on a
/// connection that is not a Store handle, from before it begins until it has
/// committed or rolled back. While held, this Store uses no remembered state
/// fact (they are read from SQL); when dropped, it counts a commit, forgets
/// them, and raises its bound on the journal's size by the rows appended, so
/// capacity checks never undercount.
#[must_use]
pub struct RuntimeJournalUnit {
    owner: std::sync::Arc<crate::installation_ownership::InstallationOwnership>,
    rows: u64,
    _change: crate::authority_facts::Change,
}

impl RuntimeJournalUnit {
    /// The rows the transaction appended, when only known after it ran
    /// (start-up close-outs). Counts toward the bound when dropped.
    pub fn appended(&mut self, rows: usize) {
        self.rows = u64::try_from(rows).unwrap_or(u64::MAX);
    }
}

impl Drop for RuntimeJournalUnit {
    fn drop(&mut self) {
        crate::authority_facts::rows_changed(&self.owner, self.rows);
    }
}

impl crate::Store {
    /// [`conversation_key_in`] on this Store.
    pub fn conversation_key(&self, conversation_id: &str) -> Result<Option<i64>> {
        let c = self.connection()?;
        conversation_key_in(&c, conversation_id)
    }

    /// The unit for an append of at most `rows` entries outside this Store's
    /// own connections; see [`RuntimeJournalUnit`].
    pub fn runtime_journal_unit(&self, rows: usize) -> Result<RuntimeJournalUnit> {
        let owner = match self.runtime_ownership.permit(&self.path)? {
            Some(owner) => owner,
            None => crate::installation_ownership::InstallationOwnership::for_store(&self.path)?,
        };
        let change = crate::authority_facts::Change::begin(
            Some(owner.clone()),
            crate::authority_facts::Kind::State,
        );
        Ok(RuntimeJournalUnit {
            owner,
            rows: u64::try_from(rows).unwrap_or(u64::MAX),
            _change: change,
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
        let written = append_runtime_journal_in(&tx, entries)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(written)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::{Scope, Store};
    use connect_protocol::events::{EventQuery, SnapshotQuery};
    use connect_protocol::{Limits, Operation, Outcome};
    use rusqlite::params;

    fn fixture() -> (tempfile::TempDir, Store, String, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
        let owner = store.create_identity("owner").unwrap().id;
        let peer = store.create_identity("peer").unwrap().id;
        let key = store
            .issue(&owner, Scope::operator(), crate::now() + 3600)
            .unwrap()
            .id;
        let Outcome::Conversation(conversation) = store
            .execute(
                &key,
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![peer]),
                },
            )
            .unwrap()
        else {
            panic!("conversation")
        };
        (dir, store, owner, key, conversation.id)
    }

    fn entry(id: &str, owner: &str, cid: &str) -> RuntimeJournalEntry {
        RuntimeJournalEntry {
            id: id.into(),
            recipient: owner.into(),
            conversation_id: cid.into(),
            kind: "operation_updated".into(),
            data_json: serde_json::json!({
                "operation_id": "replace-1",
                "command_type": "connection.replace",
                "replacement_subjects": ["id-initiator", "id-retained"],
                "record_id": "7",
                "state": "completed",
            })
            .to_string(),
            resource_revision: 3,
            membership: None,
            connection_source: None,
        }
    }

    /// The cursor a client holds before the entries are written: the first
    /// read without one answers a snapshot, never events.
    fn cursor(store: &Store, key: &str, cid: &str) -> String {
        store
            .conversation_snapshot(
                key,
                cid,
                SnapshotQuery {
                    page: None,
                    limit: Some(100),
                },
            )
            .unwrap()
            .cursor
    }

    fn operation_events(
        store: &Store,
        key: &str,
        cid: &str,
        after: &str,
    ) -> Vec<serde_json::Value> {
        store
            .conversation_events(
                key,
                cid,
                EventQuery {
                    after: Some(after.to_owned()),
                    limit: Some(100),
                    ..Default::default()
                },
            )
            .unwrap()
            .events
            .iter()
            .filter(|e| e.kind == "operation_updated")
            .map(|e| serde_json::to_value(e).unwrap())
            .collect()
    }

    #[test]
    fn a_runtime_finish_entry_is_appended_once_and_delivered() {
        let (_dir, store, owner, key, cid) = fixture();
        let before = cursor(&store, &key, &cid);
        let entries = [entry("rt-7-1-0", &owner, &cid)];
        assert_eq!(store.append_runtime_journal(&entries).unwrap(), 1);
        // A retried finish names the same entry: nothing is written again.
        assert_eq!(store.append_runtime_journal(&entries).unwrap(), 0);
        let events = operation_events(&store, &key, &cid, &before);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0]["event_id"], "rt-7-1-0");
        assert_eq!(events[0]["operation_id"], "replace-1");
        assert_eq!(events[0]["conversation_id"], cid);
        assert_eq!(events[0]["revision"], 3);
        assert_eq!(
            events[0]["data"],
            serde_json::json!({
                "kind": "operation",
                "data": {"operation_id": "replace-1", "record_id": "7", "state": "completed"}
            })
        );
    }

    /// Replace ruling 3: an entry is read only by its append-time audience.
    #[test]
    fn an_operation_event_rechecks_the_action_and_both_recipient_ceilings() {
        let (_dir, store, owner, key, cid) = fixture();
        let before = cursor(&store, &key, &cid);
        let both = ["id-initiator", "id-retained"];
        let read = |grant: bool, ids: &[&str]| {
            let mut scope = Scope::collaboration(ids.iter().map(|id| id.to_string()).collect());
            if grant {
                scope.operations.push("connection.replace".into());
            }
            let issued = store.issue(&owner, scope, crate::now() + 3600).unwrap();
            operation_events(&store, &issued.id, &cid, &before)
        };
        store
            .append_runtime_journal(&[entry("rt-authority", &owner, &cid)])
            .unwrap();
        assert!(read(false, &both).is_empty());
        assert!(read(true, &both[1..]).is_empty());
        assert!(read(true, &both[..1]).is_empty());
        let allowed = read(true, &both);
        assert_eq!(allowed.len(), 1);
        assert_eq!(allowed[0]["event_id"], "rt-authority");
        for internal in ["replacement_subjects", "id-initiator", "id-retained"] {
            assert!(!allowed[0].to_string().contains(internal));
        }
    }

    #[test]
    fn a_wildcard_grant_does_not_restore_missing_original_subjects() {
        let (_dir, store, owner, key, cid) = fixture();
        let before = cursor(&store, &key, &cid);
        let mut missing = entry("rt-unscoped", &owner, &cid);
        let mut body: serde_json::Value = serde_json::from_str(&missing.data_json).unwrap();
        body.as_object_mut().unwrap().remove("replacement_subjects");
        missing.data_json = body.to_string();
        store
            .append_runtime_journal(&[missing, entry("rt-current", &owner, &cid)])
            .unwrap();
        let found = operation_events(&store, &key, &cid, &before);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0]["event_id"], "rt-current");
    }

    /// A conversation member who is not the recipient never sees it.
    #[test]
    fn a_non_recipient_member_cannot_read_a_runtime_entry() {
        let (_dir, store, owner, key, cid) = fixture();
        let peer = store
            .conversation_snapshot(
                &key,
                &cid,
                SnapshotQuery {
                    page: None,
                    limit: Some(100),
                },
            )
            .map(|_| ())
            .and_then(|()| {
                let c = store.connection()?;
                let peer: String = c
                    .query_row(
                        "SELECT identity_id FROM participants WHERE conversation_id=?1 AND identity_id!=?2 AND active=1",
                        params![cid, owner],
                        |r| r.get(0),
                    )
                    .map_err(|_| Error::storage())?;
                Ok(peer)
            })
            .unwrap();
        let peer_key = store
            .issue(&peer, Scope::operator(), crate::now() + 3600)
            .unwrap()
            .id;
        let before = cursor(&store, &peer_key, &cid);
        let owner_before = cursor(&store, &key, &cid);
        store
            .append_runtime_journal(&[entry("rt-np-0", &owner, &cid)])
            .unwrap();
        assert!(operation_events(&store, &peer_key, &cid, &before).is_empty());
        assert_eq!(operation_events(&store, &key, &cid, &owner_before).len(), 1);
    }

    /// Replace ruling 3: a revoked recipient credential reads nothing, and a
    /// recipient whose membership changed since the append (removed and
    /// re-added: a new membership epoch) does not see the old entry.
    #[test]
    fn a_revoked_or_rejoined_recipient_cannot_read_a_runtime_entry() {
        let (_dir, store, owner, key, cid) = fixture();
        let second = store
            .issue(&owner, Scope::operator(), crate::now() + 3600)
            .unwrap()
            .id;
        let before = cursor(&store, &second, &cid);
        store
            .append_runtime_journal(&[entry("rt-rv-0", &owner, &cid)])
            .unwrap();
        assert_eq!(operation_events(&store, &second, &cid, &before).len(), 1);
        let actor = store.revalidate(&key).unwrap();
        store.revoke(&actor, &second).unwrap();
        let read = store.conversation_events(
            &second,
            &cid,
            EventQuery {
                after: Some(before.clone()),
                limit: Some(100),
                ..Default::default()
            },
        );
        assert_eq!(read.unwrap_err().code, Error::unauthorized().code);
        // The owner's membership epoch moves on (a removal and re-add).
        {
            let scopes = vec![
                crate::AuthorityScope::conversation(&cid, crate::AuthorityMode::Write).unwrap(),
                crate::AuthorityScope::identity(&owner, crate::AuthorityMode::Write).unwrap(),
            ];
            let writer = store.try_acquire_authority(&scopes).unwrap();
            let c = store.connection_with_authority(&writer).unwrap();
            // Removed, then re-added with a new membership epoch.
            c.execute(
                "UPDATE participants SET active=0 WHERE conversation_id=?1 AND identity_id=?2",
                params![cid, owner],
            )
            .unwrap();
            c.execute(
                "UPDATE participants SET active=1,membership_epoch=membership_epoch+1 WHERE conversation_id=?1 AND identity_id=?2",
                params![cid, owner],
            )
            .unwrap();
        }
        let seen = store
            .conversation_events(
                &key,
                &cid,
                EventQuery {
                    after: Some(before),
                    limit: Some(100),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert_eq!(seen.code, "forbidden", "old membership cursor refused");
        let next = cursor(&store, &key, &cid);
        store
            .append_runtime_journal(&[entry("rt-rv-1", &owner, &cid)])
            .unwrap();
        let events = operation_events(&store, &key, &cid, &next);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["event_id"], "rt-rv-1");
    }

    #[test]
    fn a_runtime_entry_must_be_an_operation_entry_that_names_its_operation() {
        let (_dir, store, owner, key, cid) = fixture();
        let before = cursor(&store, &key, &cid);
        let mut wrong_kind = entry("rt-a", &owner, &cid);
        wrong_kind.kind = "message_created".into();
        let mut unnamed = entry("rt-b", &owner, &cid);
        unnamed.data_json = "{}".into();
        for bad in [wrong_kind, unnamed] {
            let error = store.append_runtime_journal(&[bad]).unwrap_err();
            assert_eq!(error.code, "invalid-request");
        }
        assert!(operation_events(&store, &key, &cid, &before).is_empty());
    }

    /// A connection that is not a Store handle (as connect-durable's write
    /// connection is), prepared by the writer's own set-up.
    fn foreign(store: &Store) -> rusqlite::Connection {
        let c = rusqlite::Connection::open(store.path()).unwrap();
        c.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(register_runtime_journal_writer(&c));
        c
    }

    /// Validator 02 finding 1: the entries are appended inside another
    /// writer's transaction (the finish's), commit with it, and roll back
    /// with it. The Store's facts see the change through the unit.
    #[test]
    fn a_runtime_entry_commits_or_rolls_back_with_the_foreign_transaction() {
        let (_dir, store, owner, key, cid) = fixture();
        let before = cursor(&store, &key, &cid);
        let mut c = foreign(&store);
        {
            let _unit = store.runtime_journal_unit(1).unwrap();
            let tx = c.transaction().unwrap();
            assert_eq!(
                append_runtime_journal_in(&tx, &[entry("rt-f-0", &owner, &cid)]).unwrap(),
                1
            );
            tx.rollback().unwrap();
        }
        assert!(operation_events(&store, &key, &cid, &before).is_empty());
        {
            let _unit = store.runtime_journal_unit(1).unwrap();
            let tx = c.transaction().unwrap();
            append_runtime_journal_in(&tx, &[entry("rt-f-0", &owner, &cid)]).unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(operation_events(&store, &key, &cid, &before).len(), 1);
    }

    /// The guard registered on the foreign connection admits only the
    /// journal append: any other guarded Store write through it is refused,
    /// and a journal INSERT that is not the append is refused too.
    #[test]
    fn the_foreign_guard_admits_only_the_journal_append() {
        let (_dir, store, owner, _key, cid) = fixture();
        let c = foreign(&store);
        assert!(
            c.execute(
                "UPDATE conversations SET revision=revision+1 WHERE id=?1",
                [&cid]
            )
            .is_err(),
            "an ordinary Store write is refused"
        );
        assert!(c
            .execute(
                "INSERT INTO journal(id,recipient,conversation_id,kind,observed_at,resource_revision) VALUES('rt-raw',?1,?2,'operation_updated',1,1)",
                params![owner, cid],
            )
            .is_err(), "a raw journal insert is refused");
    }

    /// Coordinator ruling 2: the foreign connection enforces the Store's
    /// foreign keys, so an entry for a missing conversation is refused.
    #[test]
    fn a_foreign_append_to_a_missing_conversation_is_refused() {
        let (_dir, store, owner, _key, _cid) = fixture();
        let c = foreign(&store);
        let on: i64 = c
            .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
            .unwrap();
        assert_eq!(on, 1);
        let refused = append_runtime_journal_in(&c, &[entry("rt-m-0", &owner, "cnv_missing")]);
        assert!(refused.is_err(), "{refused:?}");
        // And for a recipient that is no identity.
        let (_d2, store2, _o, _k, cid2) = fixture();
        let c2 = foreign(&store2);
        assert!(append_runtime_journal_in(&c2, &[entry("rt-m-1", "idn_missing", &cid2)]).is_err());
    }

    /// Coordinator ruling 1: the conversation's integer key is its rowid,
    /// and names the conversation back.
    #[test]
    fn a_conversation_key_names_the_conversation() {
        let (_dir, store, _owner, _key, cid) = fixture();
        let key = store.conversation_key(&cid).unwrap().unwrap();
        let c = foreign(&store);
        assert_eq!(
            conversation_id_in(&c, key).unwrap().as_deref(),
            Some(cid.as_str())
        );
        assert_eq!(store.conversation_key("cnv_missing").unwrap(), None);
        assert_eq!(conversation_id_in(&c, key + 1000).unwrap(), None);
    }

    #[test]
    fn a_journal_address_survives_vacuum_and_is_never_reassigned() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("compact.sqlite");
        let c = Connection::open(&path).unwrap();
        // Isolate the actual conversation table definition so the fixture
        // can delete rows above and below a live reference.
        c.execute_batch(include_str!("../migrations/002_conversations.sql"))
            .unwrap();
        c.execute_batch("INSERT INTO conversations(id) VALUES('before'),('keep'),('after');")
            .unwrap();
        let keep = conversation_key_in(&c, "keep").unwrap().unwrap();
        let deleted = conversation_key_in(&c, "after").unwrap().unwrap();
        c.execute_batch("DELETE FROM conversations WHERE id IN ('before','after'); VACUUM;")
            .unwrap();
        drop(c);
        let c = Connection::open(&path).unwrap();
        c.execute_batch("INSERT INTO conversations(id) VALUES('next'),('last');")
            .unwrap();
        assert_eq!(
            conversation_id_in(&c, keep).unwrap().as_deref(),
            Some("keep")
        );
        assert_eq!(
            conversation_id_in(&c, deleted).unwrap(),
            None,
            "a stale operation cannot be delivered to another conversation"
        );
        assert!(conversation_key_in(&c, "next").unwrap().unwrap() > deleted);
    }
}
