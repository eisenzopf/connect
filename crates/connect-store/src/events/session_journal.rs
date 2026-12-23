//! Session and Connection facts keep the audience and mutation transaction selected by their caller.
use crate::journal_append::JournalRow;
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use serde_json::{json, Value};

pub(crate) struct SessionJournal<'a> {
    pub conversation: &'a str,
    pub kind: &'a str,
    pub revision: u64,
    pub data: Value,
    pub source: Value,
    pub record: Option<&'a str>,
}

impl SessionJournal<'_> {
    /// The original ID in the public body belongs only to its authorized owner.
    /// An omitted membership binding is frozen by the journal append.
    pub(crate) fn append<'a>(
        &self,
        db: &Connection,
        audience: impl Iterator<Item = (&'a str, Option<(&'a str, u64)>)>,
        operation: Option<(&str, &str)>,
    ) -> Result<()> {
        let common = serde_json::to_string(&self.data).map_err(|_| Error::storage())?;
        let source = serde_json::to_string(&self.source).map_err(|_| Error::storage())?;
        let owner_body = operation
            .map(|(_, id)| {
                let mut value = self.data.clone();
                value["operation_id"] = json!(id);
                serde_json::to_string(&value)
            })
            .transpose()
            .map_err(|_| Error::storage())?;
        let mut rows = Vec::new();
        for (identity, binding) in audience {
            let (participant, epoch) = binding.unzip();
            let owner = operation.is_some_and(|(owner, _)| owner == identity);
            rows.push(JournalRow {
                data_json: Some(match (&owner_body, owner) {
                    (Some(body), true) => body.clone(),
                    _ => common.clone(),
                }),
                resource_revision: Some(self.revision),
                source_json: Some(source.clone()),
                operation_record_id: self.record,
                recipient_participant_id: participant,
                recipient_epoch: epoch,
                ..JournalRow::new(
                    format!("evt_{}", uuid::Uuid::new_v4().simple()),
                    identity,
                    self.conversation,
                    self.kind,
                )
            });
        }
        crate::journal_append::append_all(db, &rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::JOURNAL_WRITE_BATCH;

    #[cfg(feature = "test-support")]
    thread_local! {
        static INSERTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[cfg(feature = "test-support")]
    fn count_inserts(sql: &str) {
        if sql.trim_start().starts_with("INSERT INTO journal(") {
            INSERTS.set(INSERTS.get() + 1);
        }
    }

    #[test]
    fn large_session_facts_preserve_order_original_privacy_epoch_and_source() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE journal(sequence INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL,
                 recipient TEXT NOT NULL, conversation_id TEXT NOT NULL, kind TEXT NOT NULL,
                 message_id TEXT, session_json TEXT, artifact_json TEXT, call_json TEXT,
                 data_json TEXT NOT NULL, resource_revision INTEGER NOT NULL, source_json TEXT NOT NULL,
                 operation_record_id TEXT, recipient_participant_id TEXT, recipient_epoch INTEGER,
                 observed_at INTEGER NOT NULL);
             -- The tables the append reads to derive what the writer omitted.
             CREATE TABLE participants(conversation_id TEXT, identity_id TEXT, participant_id TEXT, membership_epoch INTEGER, active INTEGER);
             CREATE VIEW connect_current_participants_v161 AS SELECT * FROM participants;
             CREATE TABLE message_receipts(message_id TEXT, participant_id TEXT, membership_epoch INTEGER, channel TEXT, delivery_id TEXT);
             CREATE TABLE sessions(id TEXT, state_revision INTEGER);
             CREATE TABLE artifacts(id TEXT, state_revision INTEGER);
             CREATE TABLE voice_calls(id TEXT, state_revision INTEGER);
             CREATE TABLE sip_legs(id TEXT, state_revision INTEGER);
             CREATE TABLE context_deliveries(id TEXT, state_revision INTEGER);
             CREATE TABLE conversations(id TEXT, revision INTEGER, conversation_k INTEGER);
             INSERT INTO conversations VALUES('room',1,1);
             CREATE TABLE identities(id TEXT PRIMARY KEY);
             CREATE TABLE operations(record_id TEXT, owner_id TEXT, operation_id TEXT);
             CREATE TABLE journal_context(singleton INTEGER, actor TEXT, operation_id TEXT);",
        ).unwrap();
        let count = 2 * JOURNAL_WRITE_BATCH + 3;
        let identities: Vec<_> = (0..count)
            .rev()
            .map(|id| format!("identity-{id}"))
            .collect();
        for (i, id) in identities.iter().enumerate() {
            db.execute("INSERT INTO identities VALUES(?1)", [id])
                .unwrap();
            // The append accepts a named member only at an epoch it has.
            if i % 2 == 0 {
                db.execute(
                    "INSERT INTO participants VALUES('room',?1,'member',?2,1)",
                    rusqlite::params![id, i + 1],
                )
                .unwrap();
            }
        }
        crate::membership::journal::register_bindings(&db, &std::sync::Weak::new()).unwrap();
        let owner = identities[JOURNAL_WRITE_BATCH + 2].as_str();
        let event = SessionJournal {
            conversation: "room",
            kind: "session_participant_left",
            revision: 8,
            data: json!({"participant_fact_id": "fact"}),
            record: Some("original-record"),
            source: json!({"kind":"connect-session-lifecycle","correlation_id":"fact"}),
        };
        #[cfg(feature = "test-support")]
        {
            INSERTS.set(0);
            db.trace(Some(count_inserts));
        }
        let tx = db.transaction().unwrap();
        crate::runtime_journal::as_ordered(|| {
            event.append(
                &tx,
                identities.iter().enumerate().map(|(i, identity)| {
                    let binding = if i % 2 == 0 {
                        Some(("member", i as u64 + 1))
                    } else {
                        None
                    };
                    (identity.as_str(), binding)
                }),
                Some((owner, "private-operation")),
            )
        })
        .unwrap();
        tx.commit().unwrap();
        #[cfg(feature = "test-support")]
        assert_eq!(
            INSERTS.get(),
            1,
            "one fact must keep its 259 authorized deliveries together"
        );
        let mut stmt = db.prepare(
            "SELECT recipient,id,recipient_participant_id,recipient_epoch,
                    json_extract(data_json,'$.operation_id'),operation_record_id,json_extract(source_json,'$.correlation_id'),
                    json_extract(data_json,'$.participant_fact_id'),resource_revision,conversation_id,kind
                 FROM journal ORDER BY sequence",
        ).unwrap();
        let mut rows = stmt.query([]).unwrap();
        for (index, expected) in identities.iter().enumerate() {
            let row = rows.next().unwrap().unwrap();
            assert_eq!(row.get::<_, String>(0).unwrap(), *expected);
            let id = row.get::<_, String>(1).unwrap();
            assert_eq!(
                uuid::Uuid::parse_str(id.strip_prefix("evt_").unwrap())
                    .unwrap()
                    .get_version_num(),
                4
            );
            assert_eq!(
                row.get::<_, Option<String>>(2).unwrap().as_deref(),
                (index % 2 == 0).then_some("member")
            );
            assert_eq!(
                row.get::<_, Option<u64>>(3).unwrap(),
                (index % 2 == 0).then_some(index as u64 + 1)
            );
            assert_eq!(
                row.get::<_, Option<String>>(4).unwrap().as_deref(),
                (expected == owner).then_some("private-operation")
            );
            assert_eq!(row.get::<_, String>(5).unwrap(), "original-record");
            assert_eq!(row.get::<_, String>(6).unwrap(), "fact");
            assert_eq!(row.get::<_, String>(7).unwrap(), "fact");
            assert_eq!(row.get::<_, u64>(8).unwrap(), 8);
            assert_eq!(row.get::<_, String>(9).unwrap(), "room");
            assert_eq!(
                row.get::<_, String>(10).unwrap(),
                "session_participant_left"
            );
        }
        assert!(rows.next().unwrap().is_none());
    }
}
