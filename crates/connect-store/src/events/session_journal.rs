//! Session and Connection facts keep the audience and mutation transaction selected by their caller.
use super::JOURNAL_WRITE_BATCH;
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection};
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
    /// An omitted membership binding lets the ordinary journal trigger freeze it.
    pub(crate) fn append<'a>(
        &self,
        db: &Connection,
        mut audience: impl Iterator<Item = (&'a str, Option<(&'a str, u64)>)>,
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
        let mut insert = db
            .prepare_cached(
                "INSERT INTO journal(id,recipient,conversation_id,kind,data_json,resource_revision,
                        source_json,operation_record_id,recipient_participant_id,recipient_epoch)
             SELECT value->>0, value->>1, ?2, ?3,
                    CASE WHEN value->>1=?5 THEN ?6 ELSE ?7 END, ?4, ?8, ?9,
                    value->>2, value->>3 FROM json_each(?1) ORDER BY key",
            )
            .map_err(|_| Error::storage())?;
        loop {
            let rows: Vec<_> = audience
                .by_ref()
                .take(JOURNAL_WRITE_BATCH)
                .map(|(identity, binding)| {
                    let (participant, epoch) = binding.unzip();
                    (
                        format!("evt_{}", uuid::Uuid::new_v4().simple()),
                        identity,
                        participant,
                        epoch,
                    )
                })
                .collect();
            if rows.is_empty() {
                return Ok(());
            }
            let envelope = serde_json::to_string(&rows).map_err(|_| Error::storage())?;
            insert
                .execute(params![
                    envelope,
                    self.conversation,
                    self.kind,
                    self.revision,
                    operation.map(|(owner, _)| owner),
                    owner_body,
                    common,
                    source,
                    self.record
                ])
                .map_err(|_| Error::storage())?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn multi_chunk_session_facts_preserve_order_original_privacy_epoch_and_source() {
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE journal(sequence INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL,
                 recipient TEXT NOT NULL, conversation_id TEXT NOT NULL, kind TEXT NOT NULL,
                 data_json TEXT NOT NULL, resource_revision INTEGER NOT NULL, source_json TEXT NOT NULL,
                 operation_record_id TEXT, recipient_participant_id TEXT, recipient_epoch INTEGER);",
        ).unwrap();
        let count = 2 * JOURNAL_WRITE_BATCH + 3;
        let identities: Vec<_> = (0..count)
            .rev()
            .map(|id| format!("identity-{id}"))
            .collect();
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
        event
            .append(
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
            .unwrap();
        tx.commit().unwrap();
        #[cfg(feature = "test-support")]
        assert_eq!(INSERTS.get(), 3, "259 authorized rows should require three inserts");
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
