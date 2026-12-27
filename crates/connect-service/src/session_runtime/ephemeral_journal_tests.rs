//! The configured path is only a marker. The worker joins the in-memory
//! Store for this activation and its key material stays within this process.
use super::*;
use crate::session_runtime::{
    durable_binding::DurableBinding,
    durable_keys::provision_identity_durable_keys_offline,
    durable_sink::{
        Accept, AcceptRecord, DurableKeys, DurableSink, Finish, JournalNote, OperationKey,
    },
    replace_wiring::open_and_recover,
};
use connect_store::Store;
use std::sync::Arc;

#[test]
fn ephemeral_bootstrap_shares_one_journal_and_restarts_without_any_prior_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("marker.sqlite3");
    let make = || {
        let owner = Store::acquire_ephemeral_ownership(&path).unwrap();
        let store = Store::initialize_ephemeral(&path, Default::default(), &owner).unwrap();
        let world = TestStore::from_store(store);
        provision_identity_durable_keys_offline(&world.store, &world.owner).unwrap();
        (world, owner)
    };
    let (world, owner) = make();
    let marker = std::fs::read(&path).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (journal, recovery) = open_and_recover(&world.store).unwrap();
    assert!(recovery.closed.is_empty());
    let installation = journal.installation_id();
    assert!(matches!(
        open_for_store(&world.store, false),
        Err(durable::Error::Busy)
    ));
    assert_eq!(
        provision_identity_durable_keys_offline(&world.store, &world.owner)
            .unwrap_err()
            .code,
        "installation-busy"
    );
    // Client event reads include Session facts only through an installed
    // Session history reader, as in the durable binding fixture.
    world.install_history(&journal, &runtime);
    let start = world.cursor();
    let keys = world.store.identity_durable_keys(&world.owner).unwrap();
    let (tenant, principal) = keys.keys.unwrap();
    let sink = DurableBinding::new(
        journal.clone(),
        world.store.clone(),
        runtime.handle().clone(),
    );
    let record = AcceptRecord {
        key: OperationKey {
            tenant: keys.tenant_id,
            owner: world.owner.clone(),
            operation: "volatile".into(),
            keys: DurableKeys { tenant, principal },
        },
        command_type: "connection.replace",
        digest: "ephemeral".into(),
        conversation: world.conversation.clone(),
        conversation_k: world.conversation_k,
        session: "ses".into(),
        connection: Some("conn".into()),
        expected_revision: Some(1),
        authority: Some(world.replacement_authority("conn")),
        terminal_reserve: 2,
        expires_at: None,
    };
    let Accept::New(handle) = sink.accept(&record).unwrap() else {
        panic!("new operation")
    };
    let note = JournalNote {
        recipient: world.owner.clone(),
        kind: "operation_updated",
        body_json: "{}".into(),
        membership: None,
    };
    sink.finish(&handle, &Finish::Cancelled, &[note]).unwrap();
    let entries = world.operation_events(&start);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["data"]["data"]["record_id"], handle.record_id);
    assert_eq!(journal.counters().live_operations, 1);
    drop(sink);
    world.release_view();
    Arc::try_unwrap(journal).ok().unwrap().close();

    // A clean owner restart in the same memory database retains its ID.
    let journal = open_for_store(&world.store, false).unwrap();
    assert_eq!(journal.installation_id(), installation);
    assert_eq!(journal.counters().live_operations, 1);
    journal.close();
    drop(owner);
    assert!(world.store.claim_ephemeral_journal().is_err());
    let (next, _owner) = make();
    let (journal, recovery) = open_and_recover(&next.store).unwrap();
    assert!(recovery.closed.is_empty());
    assert_ne!(journal.installation_id(), installation);
    assert_eq!(journal.counters().live_operations, 0);
    assert!(next.store.identity(&world.owner).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), marker);
    for suffix in ["-wal", "-shm", "-journal", ".durable-installation"] {
        assert!(
            !dir.path().join(format!("marker.sqlite3{suffix}")).exists(),
            "{suffix}"
        );
    }
}
