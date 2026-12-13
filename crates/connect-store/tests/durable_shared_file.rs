//! connect-durable shares the Store's SQLite file. Its `durable_*` tables
//! must not make the Store refuse the file, and the exemption must not let
//! any other unknown table through.
use connect_protocol::Limits;
use connect_store::Store;

#[tokio::test]
async fn store_opens_a_file_that_also_holds_durable_tables() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize(&path, Limits::default()).unwrap());
    // Fixed test installation ID and secret.
    let config = connect_durable::Config {
        installation_id: [0x11; 16],
        id_secret: [0x42; 32],
        ..connect_durable::Config::default()
    };
    let durable = connect_durable::Durable::open(&path, config).unwrap();
    // Both writers work on the shared file at the same time.
    let store = Store::open(&path, Limits::default()).unwrap();
    store.create_identity("alice").unwrap();
    durable
        .write(|tx| {
            let tenant = tx.provision_tenant("tenant-1")?;
            let conversations = tx.reserve_block(connect_durable::KeyKind::Conversation)?;
            let calls = tx.reserve_block(connect_durable::KeyKind::Call)?;
            let conversation = tx.new_conversation(
                tenant,
                connect_durable::ConversationKey::new(conversations.first()),
            )?;
            tx.call_answered(connect_durable::CallAnswered {
                call: connect_durable::CallKey::new(calls.first()),
                call_id: "call-1",
                tenant,
                conversation,
                session: None,
                operation: None,
                parent: None,
                direction: connect_durable::Direction::Inbound,
                from_uri: "sip:a@example.test",
                to_uri: "sip:b@example.test",
                answered_at: 1_000,
            })
        })
        .await
        .unwrap();
    drop(store);
    durable.close();
    drop(Store::open(&path, Limits::default()).unwrap());
    // No Store guard trigger was generated on a durable table.
    let connection = rusqlite::Connection::open(&path).unwrap();
    let guarded: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='trigger' AND tbl_name LIKE 'durable\\_%' ESCAPE '\\'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(guarded, 0);
}

#[test]
fn store_still_refuses_any_other_unknown_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize(&path, Limits::default()).unwrap());
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE stray(id INTEGER PRIMARY KEY);")
        .unwrap();
    assert!(Store::open(&path, Limits::default()).is_err());
}
