//! Journal entries of commands owned by the Session runtime (D6), during the
//! transition (boundary entry 6).
//!
//! The journal moves as its own step, its writer and every reader together.
//! Until then a switched command's client-visible entries go through the one
//! journal writer, [`crate::journal_append`], called by the service's durable
//! binding when the command's finish has committed in `connect-durable`. So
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
use crate::journal_append::{append_all, JournalRow};
use connect_protocol::{Error, Result};
use rusqlite::{params, OptionalExtension};

/// Set by this writer only: the event reader projects a marked operation
/// entry from its own data instead of connect-store's `operations` table.
pub(crate) const MARKER: &str = "runtime_operation";

/// One client-visible entry, with the values the runtime owner knew.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeJournalEntry {
    /// Stable across retries of the same finish.
    pub id: String,
    pub recipient: String,
    pub conversation_id: String,
    /// An `operation_*` kind.
    pub kind: String,
    /// Carries `operation_id`; see the module notes.
    pub data_json: String,
    /// The durable operation's revision after its finish.
    pub resource_revision: u64,
    /// The recipient's active participant and epoch, when the owner knew
    /// them; otherwise derived by the append.
    pub membership: Option<(String, u64)>,
}

impl crate::Store {
    /// Append `entries` in one transaction, skipping any whose ID is already
    /// in the journal. Returns how many were written. Reads no capacity: the
    /// runtime reserved room for these terminal facts at admission.
    pub fn append_runtime_journal(&self, entries: &[RuntimeJournalEntry]) -> Result<usize> {
        if entries.is_empty() {
            return Ok(0);
        }
        for entry in entries {
            if !entry.kind.starts_with("operation_") {
                return Err(Error::new(
                    "invalid-request",
                    "A runtime journal entry must be an operation entry",
                ));
            }
            let data: serde_json::Value =
                serde_json::from_str(&entry.data_json).map_err(|_| Error::storage())?;
            if data["operation_id"].as_str().is_none()
                || data["record_id"].as_str().is_none()
                || data["state"].as_str().is_none()
            {
                return Err(Error::new(
                    "invalid-request",
                    "A runtime journal entry must name its operation",
                ));
            }
        }
        let mut connection = self.connection_for_local_mutation()?;
        let tx = connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let mut owed = Vec::with_capacity(entries.len());
        {
            let mut present = tx
                .prepare_cached("SELECT 1 FROM journal WHERE id=?1")
                .map_err(|_| Error::storage())?;
            for entry in entries {
                let found: Option<i64> = present
                    .query_row(params![entry.id], |r| r.get(0))
                    .optional()
                    .map_err(|_| Error::storage())?;
                if found.is_none() {
                    owed.push(entry);
                }
            }
        }
        let marked: Vec<String> = owed
            .iter()
            .map(|entry| {
                let mut data: serde_json::Value =
                    serde_json::from_str(&entry.data_json).map_err(|_| Error::storage())?;
                data[MARKER] = serde_json::Value::Bool(true);
                serde_json::to_string(&data).map_err(|_| Error::storage())
            })
            .collect::<Result<_>>()?;
        let rows: Vec<JournalRow<'_>> = owed
            .iter()
            .zip(&marked)
            .map(|(entry, data)| JournalRow {
                data_json: Some(data.clone()),
                resource_revision: Some(entry.resource_revision),
                recipient_participant_id: entry.membership.as_ref().map(|m| m.0.as_str()),
                recipient_epoch: entry.membership.as_ref().map(|m| m.1),
                ..JournalRow::new(
                    entry.id.clone(),
                    &entry.recipient,
                    &entry.conversation_id,
                    &entry.kind,
                )
            })
            .collect();
        append_all(&tx, &rows)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(rows.len())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::{Scope, Store};
    use connect_protocol::events::{EventQuery, SnapshotQuery};
    use connect_protocol::{Limits, Operation, Outcome};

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
                "record_id": "7",
                "state": "completed",
            })
            .to_string(),
            resource_revision: 3,
            membership: None,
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
        let text = events[0].to_string();
        for expected in ["replace-1", "\"7\"", "completed"] {
            assert!(text.contains(expected), "{expected} missing from {text}");
        }
    }

    /// Replace ruling 3: an entry is read only by its append-time audience.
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
        assert!(read.is_err(), "a revoked credential reads nothing");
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
            .map(|page| {
                page.events
                    .iter()
                    .filter(|e| e.kind == "operation_updated")
                    .count()
            })
            // The cursor of the old membership is refused outright; the
            // projection's epoch check is the second guard for any read that
            // reaches the row.
            .unwrap_or(0);
        assert_eq!(seen, 0, "the old membership's entry stays hidden");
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
}
