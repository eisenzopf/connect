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

/// A database backup must include operation and period-journal state in
/// its digest even when not a single legacy Store row has changed.
#[tokio::test]
async fn backup_covers_operation_and_period_rows_and_restores_keys_and_counters() {
    use connect_durable as durable;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let copy = dir.path().join("backup.sqlite3");
    let store = Store::initialize(&path, Default::default()).unwrap();
    let identity = store.create_identity("alice").unwrap().id;
    let tenant_id = store.identity_durable_keys(&identity).unwrap().tenant_id;
    let config = durable::Config {
        installation_id: [0x11; 16],
        id_secret: [0x42; 32],
        ..Default::default()
    };
    let engine = durable::Durable::open(&path, config.clone()).unwrap();
    let principal_id = identity.clone();
    let (owner, conversation, session) = engine
        .write(move |tx| {
            let tenant = tx.provision_tenant(&tenant_id)?;
            let owner = tx.provision_principal(tenant, &principal_id)?;
            let conversations = tx.reserve_block(durable::KeyKind::Conversation)?;
            let sessions = tx.reserve_block(durable::KeyKind::Session)?;
            let conversation =
                tx.new_conversation(tenant, durable::ConversationKey::new(conversations.first()))?;
            let session =
                tx.new_session(conversation, durable::SessionKey::new(sessions.first()))?;
            Ok((owner, conversation, session))
        })
        .await
        .unwrap()
        .value;
    let tenant = owner.tenant();
    store
        .record_identity_durable_keys(&identity, tenant.get(), owner.get())
        .unwrap();
    store.verify_durable_bindings().unwrap();
    let initial = Store::inspect_snapshot(&path).unwrap();
    let op = engine
        .write(move |tx| {
            let durable::Accept::New(handle) = tx.accept(durable::AcceptIntent {
                owner,
                operation_id: b"public",
                command: durable::Command::ConnectionReplace,
                digest: &[7; 32],
                session: Some(session),
                terminal_reserve: Some(2),
                expires_at: None,
                journal: None,
            })?
            else {
                panic!("unexpected replay")
            };
            tx.finish(handle, durable::Outcome::Succeeded(Some(b"ok")))
        })
        .await
        .unwrap()
        .value;
    let done = Store::inspect_snapshot(&path).unwrap();
    assert_ne!(initial.digest, done.digest);
    let id = engine.ids().encode(op.op);
    let link = op.link();
    engine
        .write(move |tx| {
            tx.append(&durable::JournalEvent {
                tenant,
                conversation,
                kind: durable::EventKind::OperationCompleted,
                resource: durable::Resource {
                    kind: durable::ResourceKind::Session,
                    key: session.get(),
                },
                resource_revision: 7,
                operation: Some(&link),
                source: None,
                body: Some(b"committed"),
                observed_at: None,
                basis: durable::Basis {
                    resource_revision: 7,
                },
                recipients: &[durable::Recipient {
                    recipient: owner,
                    epoch: Some(2),
                    membership: Some(durable::Membership { epoch: 2 }),
                }],
            })
        })
        .await
        .unwrap();
    let snapshot = store.backup(&copy).unwrap();
    assert_ne!(snapshot.digest, done.digest);
    assert_eq!(snapshot, Store::inspect_snapshot(&path).unwrap());
    let tenant_counts = engine.tenant_counts(tenant).await.unwrap();
    let counts = engine.counters();
    assert_eq!(
        (
            counts.live_operations,
            counts.journal_events,
            counts.journal_deliveries
        ),
        (1, 1, 1)
    );
    drop(store);
    engine.close();

    let restored = Store::open(&copy, Default::default()).unwrap();
    assert_eq!(
        restored.identity_durable_keys(&identity).unwrap().keys,
        Some((tenant.get(), owner.get()))
    );
    let engine = durable::Durable::open(&copy, config).unwrap();
    assert_eq!(engine.counters(), counts);
    assert_eq!(engine.tenant_counts(tenant).await.unwrap(), tenant_counts);
    let actual = engine
        .read(move |r| r.operation(owner, b"public"))
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(engine.ids().encode(actual.op), id);
    assert_eq!(actual, op);
    let events = engine
        .read(move |r| r.journal_after(owner, &[conversation], 0, 10))
        .await
        .unwrap()
        .value;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].body.as_deref(), Some(&b"committed"[..]));
    engine.close();
    // A mismatched stored tenant-principal binding must fail verification.
    rusqlite::Connection::open(&copy)
        .unwrap()
        .execute("UPDATE durable_principals SET tenant_k=tenant_k+1", [])
        .unwrap();
    assert!(restored.verify_durable_bindings().is_err());
    assert!(Store::inspect_snapshot(&copy).is_err());
}

/// The volatile worker shares the live in-memory conversation table and
/// cannot accidentally adopt the marker as a durable file.
#[tokio::test]
async fn a_volatile_journal_joins_only_its_private_store_and_releases_its_exclusive_claim() {
    use connect_durable as durable;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("volatile");
    let platform = Store::acquire_ephemeral_ownership(&path).unwrap();
    let store = Store::initialize_ephemeral(&path, Default::default(), &platform).unwrap();
    let before = std::fs::read(&path).unwrap();
    let cfg = durable::Config {
        installation_id: [1; 16],
        id_secret: [2; 32],
        transition_journal: Some(durable::TransitionJournal::new(
            connect_store::register_runtime_journal_writer,
            |c, k| connect_store::conversation_id_in(c, k).map_err(|_| durable::Error::Storage),
            |c, entries| {
                connect_store::append_runtime_journal_in(c, entries)
                    .map_err(|_| durable::Error::Storage)
            },
            connect_store::RuntimeJournalEntry::bound_bytes,
        )),
        ..Default::default()
    };
    let open = || {
        let lease = store.claim_ephemeral_journal().unwrap();
        let uri = lease.uri().to_owned();
        durable::Durable::open_ephemeral(&uri, cfg.clone(), lease).unwrap()
    };
    let engine = open();
    assert!(matches!(store.claim_ephemeral_journal(), Err(e) if e.code=="installation-busy"));
    let alice = store.create_identity("alice").unwrap().id;
    let copy = alice.clone();
    let owner = engine
        .write(move |tx| {
            let tenant = tx.provision_tenant("tnt_default")?;
            tx.provision_principal(tenant, &copy)
        })
        .await
        .unwrap()
        .value;
    store
        .record_identity_durable_keys(&alice, owner.tenant().get(), owner.get())
        .unwrap();
    store.verify_durable_bindings().unwrap();
    engine.close();
    let engine = open();
    assert_eq!(
        engine
            .read(move |r| r.principal_id(owner))
            .await
            .unwrap()
            .value,
        Some(alice)
    );
    engine.close();
    drop(platform);
    assert!(store.claim_ephemeral_journal().is_err());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    for name in [
        "volatile-wal",
        "volatile-shm",
        "volatile-journal",
        "volatile.durable-installation",
    ] {
        assert!(!dir.path().join(name).exists(), "{name}");
    }
}
