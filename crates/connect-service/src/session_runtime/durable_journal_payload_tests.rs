//! The public operation notification has a stable address and state. Its
//! private result is retained once, behind the authorized operation read.
use super::*;
use crate::session_runtime::{
    durable_keys::provision,
    durable_open::{durable_installation_for_backup, open_for_store, TestStore},
    replace_recovery::recover_unfinished,
};
use connect_store::{Scope, Store};
use std::path::Path;

fn events(
    store: &Store,
    key: &str,
    conversation: &str,
    start: &str,
    record_id: &str,
) -> connect_protocol::Result<Vec<String>> {
    let mut cursor = start.to_owned();
    let mut ids = Vec::new();
    for _ in 0..=RuntimeJournalEntry::WRITE_BATCH {
        let page = store.conversation_events(
            key,
            conversation,
            connect_protocol::events::EventQuery {
                after: Some(cursor),
                limit: Some(32),
                ..Default::default()
            },
        )?;
        assert!(!page.resync_required);
        for event in page.events {
            assert_eq!(event.kind, "operation_updated");
            assert_eq!(event.operation_id.as_deref(), Some("large-result"));
            let public = serde_json::to_value(&event.data).unwrap();
            assert_eq!(
                public,
                serde_json::json!({
                    "kind":"operation",
                    "data":{"operation_id":"large-result", "record_id":record_id, "state":"completed"}
                })
            );
            ids.push(event.event_id);
        }
        if !page.has_more {
            return Ok(ids);
        }
        cursor = page.cursor;
    }
    panic!("journal did not advance")
}

fn copy_binding(source: &Path, destination: &Path) {
    let binding = durable_installation_for_backup(source).unwrap().unwrap();
    let mut path = destination.as_os_str().to_owned();
    path.push(".durable-installation");
    std::fs::copy(binding, Path::new(&path)).unwrap();
    assert!(durable_installation_for_backup(destination)
        .unwrap()
        .is_some());
}

#[test]
fn a_large_result_survives_backup_once_and_every_notification_rechecks_current_authority() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.sqlite3");
    let backup = dir.path().join("backup.sqlite3");
    let restored = dir.path().join("restored.sqlite3");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let world = TestStore::create(&path);
    let durable = Arc::new(open_for_store(&world.store, true).unwrap());
    let keys = runtime
        .block_on(provision(&world.store, &durable, &world.owner))
        .unwrap();
    world.install_history(&durable, &runtime);
    let sink = DurableBinding::new(
        durable.clone(),
        world.store.clone(),
        runtime.handle().clone(),
    );
    let auth = world.replacement_authority("source");
    let issue = |retained: bool| {
        let mut recipients = vec![auth.initiator_identity.clone()];
        if retained {
            recipients.push(auth.retained_identity.clone());
        }
        let mut scope = Scope::collaboration(recipients);
        scope.operations.push("connection.replace".to_owned());
        world
            .store
            .issue(&world.owner, scope, chrono::Utc::now().timestamp() + 3600)
            .unwrap()
            .id
    };
    let current = issue(true);
    let revoked = issue(true);
    let narrow = issue(false);
    // Event cursors carry the issuing scope's operation and recipient
    // ceiling. Capture every starting position before submitting the move.
    let cursor = world.cursor();
    let position = |grant: &str| {
        world
            .store
            .conversation_snapshot(
                grant,
                &world.conversation,
                connect_protocol::events::SnapshotQuery {
                    page: None,
                    limit: Some(100),
                },
            )
            .unwrap()
            .cursor
    };
    let current_start = position(&current);
    let revoked_start = position(&revoked);
    let narrow_start = position(&narrow);
    let intent = AcceptRecord {
        key: OperationKey {
            tenant: world
                .store
                .identity_durable_keys(&world.owner)
                .unwrap()
                .tenant_id,
            owner: world.owner.clone(),
            operation: "large-result".into(),
            keys,
        },
        command_type: "connection.replace",
        digest: DIGEST.into(),
        conversation: world.conversation.clone(),
        conversation_k: world.conversation_k,
        session: "session".into(),
        connection: Some(auth.source_connection_id.clone()),
        expected_revision: Some(7),
        authority: Some(auth),
        terminal_reserve: 1,
        expires_at: None,
    };
    let baseline = dir.path().join("before.sqlite3");
    world.store.backup(&baseline).unwrap();
    let Accept::New(accepted) = sink.accept(&intent).unwrap() else {
        panic!("new operation")
    };
    sink.confirm_native_setup_for_test(runtime.handle(), &accepted, "conn-target", DIGEST);
    sink.begin_external(&accepted, &takeover(&intent.key.operation))
        .unwrap();
    let result = serde_json::json!({"private_result":"x".repeat(60 * 1024)}).to_string();
    let note = JournalNote {
        recipient: world.owner.clone(),
        kind: "operation_updated",
        body_json: result.clone().into(),
        membership: None,
    };
    // A replacement has one delivery to its issuer. A duplicate batch
    // must never leak a prefix, even when only the last item is invalid.
    let duplicates = vec![note.clone(); RuntimeJournalEntry::WRITE_BATCH];
    let notes = [note];
    let outcome = Finish::Completed {
        result_json: result,
    };
    // A valid JSON scalar is not a valid operation result object.
    for malformed in ["{", "1", "null", "[]"] {
        let mut broken = duplicates.clone();
        broken.last_mut().unwrap().body_json = malformed.into();
        assert_eq!(
            sink.finish(&accepted, &outcome, &broken),
            Err(DurableError::Refused)
        );
        assert_eq!(
            sink.stored(&intent.key).unwrap().unwrap().state,
            DurableState::Committing
        );
        assert!(world.operation_events(&cursor).is_empty());
    }
    assert!(sink.finish(&accepted, &outcome, &duplicates).is_err());
    assert_eq!(
        sink.stored(&intent.key).unwrap().unwrap().state,
        DurableState::Committing
    );
    assert!(world.operation_events(&cursor).is_empty());
    let finished = sink.finish(&accepted, &outcome, &notes).unwrap();
    assert_eq!(finished.outcome.as_ref(), Some(&outcome));
    // Reusing the broader grant's cursor cannot stand in for an empty
    // page under a narrower grant. Only the matching cursor proves filtering.
    let crossed = world
        .store
        .conversation_events(
            &narrow,
            &world.conversation,
            connect_protocol::events::EventQuery {
                after: Some(current_start.clone()),
                limit: Some(32),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(crossed.resync_required);
    assert!(crossed.events.is_empty());
    assert!(crossed.lease.is_none());
    let read = |store: &Store, grant: &str, start: &str| {
        events(
            store,
            grant,
            &world.conversation,
            start,
            &accepted.record_id,
        )
    };
    let original = read(&world.store, &current, &current_start).unwrap();
    assert_eq!(original.len(), notes.len());
    assert_eq!(
        original
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        notes.len()
    );
    assert_eq!(
        read(&world.store, &revoked, &revoked_start).unwrap(),
        original
    );
    assert!(read(&world.store, &narrow, &narrow_start)
        .unwrap()
        .is_empty());
    world
        .store
        .revoke(&world.store.revalidate(&world.key).unwrap(), &revoked)
        .unwrap();
    assert_eq!(
        read(&world.store, &revoked, &revoked_start)
            .unwrap_err()
            .code,
        "unauthorized"
    );
    let snapshot = world.store.backup(&backup).unwrap();
    copy_binding(&path, &backup);
    let width = |file: &Path| std::fs::metadata(file).unwrap().len();
    let growth = width(&backup).saturating_sub(width(&baseline));
    eprintln!(
        "large-result backup growth: {growth} bytes for {} entries",
        notes.len()
    );
    assert!(
        growth < 1024 * 1024,
        "a repeated result enlarged the snapshot by {growth}"
    );
    let owner = owner_key(&intent.key);
    let row = runtime
        .block_on(durable.read(move |r| r.operation(owner, b"large-result")))
        .unwrap()
        .value
        .unwrap();
    for entry in entries_of(&row, &finished, &world.conversation, &notes).unwrap() {
        let data: serde_json::Value = serde_json::from_str(entry.data_json()).unwrap();
        assert!(data.get("outcome").is_none());
        assert!(!entry.data_json().contains("private_result"));
    }
    drop(sink);
    world.release_view();
    Arc::try_unwrap(durable).ok().unwrap().close();
    assert_eq!(
        Store::backup_database(&backup, &restored).unwrap(),
        snapshot
    );
    copy_binding(&backup, &restored);
    let store = Arc::new(Store::open(&restored, Default::default()).unwrap());
    store.verify_durable_bindings().unwrap();
    let durable = Arc::new(open_for_store(&store, true).unwrap());
    let restored_world = TestStore {
        session_view: Default::default(),
        offer_directory: Default::default(),
        store: store.clone(),
        owner: world.owner.clone(),
        key: world.key.clone(),
        conversation: world.conversation.clone(),
        conversation_k: world.conversation_k,
    };
    restored_world.install_history(&durable, &runtime);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, store.clone(), 1))
        .unwrap();
    assert!(recovered.closed.is_empty());
    assert_eq!(read(&store, &current, &current_start).unwrap(), original);
    assert!(read(&store, &narrow, &narrow_start).unwrap().is_empty());
    assert_eq!(
        read(&store, &revoked, &revoked_start).unwrap_err().code,
        "unauthorized"
    );
    let sink = DurableBinding::new(durable, store.clone(), runtime.handle().clone());
    assert_eq!(sink.stored(&intent.key).unwrap().as_ref(), Some(&finished));
    assert_eq!(sink.accept(&intent).unwrap(), Accept::Replay(finished));
    assert_eq!(read(&store, &current, &current_start).unwrap(), original);
}

#[test]
fn a_replacement_without_its_original_authority_never_reaches_the_writer() {
    let f = fixture();
    let mut request = record("unscoped", DIGEST);
    request.authority = None;
    let before = f.sink.spent();
    assert_eq!(f.sink.accept(&request), Err(DurableError::Refused));
    assert_eq!(before, f.sink.spent());
    assert!(f.sink.stored(&request.key).unwrap().is_none());
    assert!(f.entries().is_empty());
}

#[test]
fn an_unscoped_open_row_is_neither_replayed_nor_closed_using_todays_membership() {
    use crate::session_runtime::replace_recovery::recover_unfinished;
    // A mounted writer now rejects this before it reserves the original.
    // Plant the incomplete historical row before installing the journal.
    let mut config = crate::session_runtime::durable_open::test_config(1);
    config.transition_journal = None;
    let f = fixture_with_config(config);
    let journal_before = f
        ._runtime
        .block_on(f.durable.read(|r| r.session_recovery(0, 32)))
        .unwrap()
        .value;
    let request = record("damaged", DIGEST);
    let key = request.key;
    let owner = owner_key(&key);
    let address = request.conversation_k;
    let source = durable::OperationSource {
        conversation_id: request.conversation,
        session_id: request.session,
        connection_id: request.connection,
        expected_revision: request.expected_revision,
        authority: None,
    };
    // Simulate a pre-existing row lacking the original actor epoch. This
    // is the raw durable interface, below the service admission check.
    f._runtime
        .block_on(f.durable.write(move |tx| {
            let intent = durable::AcceptIntent {
                owner,
                operation_id: b"damaged",
                command: durable::Command::ConnectionReplace,
                digest: &[1; 32],
                session: None,
                terminal_reserve: Some(1),
                expires_at: None,
                journal: Some(address),
            };
            tx.accept_with_source(intent, Some(&source))
        }))
        .unwrap();
    assert_eq!(f.sink.stored(&key), Err(DurableError::Refused));
    let before = stored(&f, "damaged");
    assert_eq!(
        f._runtime
            .block_on(f.durable.read(|r| r.session_recovery(0, 32)))
            .unwrap()
            .value,
        journal_before
    );
    let Fixture {
        dir,
        _runtime: runtime,
        durable,
        sink,
        journal,
        world,
        start,
    } = f;
    drop(sink);
    // The historical fixture has no installed Session reader. Recovery
    // must fail before deriving any current recipient or emitting a fact.
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = durable::Durable::open(
        &dir.path().join("state.sqlite"),
        crate::session_runtime::durable_open::test_config(2),
    )
    .unwrap();
    assert_eq!(
        runtime
            .block_on(recover_unfinished(&durable, journal, 1))
            .unwrap_err(),
        durable::Error::Invalid("missing original replacement authority")
    );
    let after = crate::session_runtime::durable_open::test_stored(&durable, &runtime, "damaged");
    assert_eq!(before, after);
    assert_eq!(after.state, durable::OperationState::Accepted);
    let journal_after = runtime
        .block_on(durable.read(|r| r.session_recovery(0, 32)))
        .unwrap()
        .value;
    assert_eq!(journal_after, journal_before);
    let durable = Arc::new(durable);
    world.install_history(&durable, &runtime);
    assert!(world.operation_events(&start).is_empty());
}
