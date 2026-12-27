use crate::events::JOURNAL_WRITE_BATCH;
use rusqlite::Connection;

// Exercise the actual shared append and SQLite transaction semantics. Public
// membership and Session tests separately prove admission and recipient choice.
#[test]
fn failed_late_recipient_aborts_the_whole_audience_and_enclosing_mutation() {
    let mut c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE journal(
             sequence INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, recipient TEXT NOT NULL,
             conversation_id TEXT NOT NULL, kind TEXT NOT NULL, data_json TEXT NOT NULL,
             resource_revision INTEGER NOT NULL, operation_record_id TEXT,
             message_id TEXT, session_json TEXT, artifact_json TEXT, call_json TEXT,
             source_json TEXT, recipient_participant_id TEXT, recipient_epoch INTEGER,
             observed_at INTEGER NOT NULL
         );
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
             INSERT INTO conversations VALUES('conv',1,1);
             CREATE TABLE identities(id TEXT PRIMARY KEY);
         CREATE TABLE operations(record_id TEXT, owner_id TEXT, operation_id TEXT);
         CREATE TABLE journal_context(singleton INTEGER, actor TEXT, operation_id TEXT);
         CREATE TABLE mutation(revision INTEGER NOT NULL);
         INSERT INTO mutation VALUES(1);
         CREATE TABLE fault(recipient TEXT PRIMARY KEY);
         CREATE TRIGGER fail_recipient BEFORE INSERT ON journal
             WHEN EXISTS(SELECT 1 FROM fault WHERE recipient=NEW.recipient)
             BEGIN SELECT RAISE(ABORT,'late recipient fixture'); END;",
    )
    .unwrap();
    let recipients: Vec<_> = (0..JOURNAL_WRITE_BATCH * 2 + 3)
        .rev()
        .map(|id| format!("member-{id:04}"))
        .collect();
    for id in &recipients {
        c.execute("INSERT INTO identities VALUES(?1)", [id])
            .unwrap();
    }
    crate::membership::journal::register_bindings(&c, &std::sync::Weak::new()).unwrap();
    c.execute(
        "INSERT INTO fault VALUES(?1)",
        [&recipients[JOURNAL_WRITE_BATCH + 1]],
    )
    .unwrap();
    let data = serde_json::json!({"participant_id":"changed"});
    let append = |db: &Connection| {
        let rows: Vec<_> = recipients
            .iter()
            .map(|recipient| crate::journal_append::JournalRow {
                data_json: Some(data.to_string()),
                resource_revision: Some(2),
                operation_record_id: Some("original"),
                ..crate::journal_append::JournalRow::new(
                    uuid::Uuid::new_v4().to_string(),
                    recipient,
                    "conv",
                    "conversation_participant_updated",
                )
            })
            .collect();
        crate::runtime_journal::as_ordered(|| crate::journal_append::append_all(db, &rows))
    };
    let audience = |db: &Connection| -> Vec<String> {
        db.prepare("SELECT recipient FROM journal ORDER BY sequence")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    {
        let tx = c.transaction().unwrap();
        tx.execute("UPDATE mutation SET revision=2", []).unwrap();
        assert_eq!(append(&tx).unwrap_err().code, "storage-unavailable");
        // ABORT undoes the complete audience before transaction rollback.
        assert!(audience(&tx).is_empty());
        assert_eq!(
            tx.query_row("SELECT revision FROM mutation", [], |r| r.get::<_, u64>(0))
                .unwrap(),
            2
        );
    }
    assert!(audience(&c).is_empty());
    let revision: u64 = c
        .query_row("SELECT revision FROM mutation", [], |r| r.get(0))
        .unwrap();
    assert_eq!(revision, 1);
    c.execute("DELETE FROM fault", []).unwrap();
    let tx = c.transaction().unwrap();
    tx.execute("UPDATE mutation SET revision=2", []).unwrap();
    append(&tx).unwrap();
    tx.commit().unwrap();
    assert_eq!(audience(&c), recipients);
    let original_facts: usize = c.query_row(
        "SELECT count(*) FROM journal WHERE operation_record_id='original' AND resource_revision=2",
        [], |r| r.get(0),
    ).unwrap();
    assert_eq!(original_facts, recipients.len());
}
