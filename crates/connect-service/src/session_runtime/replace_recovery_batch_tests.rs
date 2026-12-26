//! Stage two batches of Store projections and refuse the second before
//! the worker can publish anything. Measure the actual SQL on retry.
use super::*;
use crate::session_runtime::durable_open::TestStore;
use connect_store::{RuntimeJournalEntry, RuntimeJournalUnit, Store};
use std::sync::Mutex;

struct FailSecond {
    store: Arc<Store>,
    staged: Mutex<Vec<usize>>,
}

impl JournalWriter for FailSecond {
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[RuntimeJournalEntry],
    ) -> durable::Result<()> {
        self.store.append_in(tx, entries)?;
        let mut batches = self.staged.lock().unwrap();
        batches.push(entries.len());
        if batches.len() == 2 {
            return Err(durable::Error::Storage);
        }
        Ok(())
    }
    fn unit(&self) -> Result<Option<RuntimeJournalUnit>, DurableError> {
        self.store.unit()
    }
    fn conversation_in(
        &self,
        tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>> {
        self.store.conversation_in(tx, key)
    }
}

/// Record every Rust conversation-directory lookup in one recovery.
struct CountLookups {
    store: Arc<Store>,
    conversations: Mutex<Vec<i64>>,
}

impl JournalWriter for CountLookups {
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[RuntimeJournalEntry],
    ) -> durable::Result<()> {
        self.store.append_in(tx, entries)
    }
    fn unit(&self) -> Result<Option<RuntimeJournalUnit>, DurableError> {
        self.store.unit()
    }
    fn conversation_in(
        &self,
        tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>> {
        self.conversations.lock().unwrap().push(key);
        self.store.conversation_in(tx, key)
    }
}

fn facts(world: &TestStore, start: &str) -> Vec<(String, String)> {
    let mut cursor = start.to_owned();
    let mut entries = Vec::new();
    loop {
        let page = world
            .store
            .conversation_events(
                &world.key,
                &world.conversation,
                connect_protocol::events::EventQuery {
                    after: Some(cursor),
                    limit: Some(60),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(!page.resync_required);
        for event in page.events {
            assert_eq!(event.kind, "operation_updated");
            let body = serde_json::to_value(event.data).unwrap();
            assert_eq!(body["data"]["state"], "failed");
            entries.push((
                body["data"]["operation_id"].as_str().unwrap().to_owned(),
                body["data"]["record_id"].as_str().unwrap().to_owned(),
            ));
        }
        if !page.has_more {
            return entries;
        }
        assert!(entries.len() <= RuntimeJournalEntry::WRITE_BATCH + 1);
        cursor = page.cursor;
    }
}

#[test]
fn a_late_journal_failure_rolls_back_every_batch_and_recovery_retries_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batch.sqlite");
    let runtime = runtime();
    let world = TestStore::create(&path);
    let start = world.cursor();
    const BATCH: usize = RuntimeJournalEntry::WRITE_BATCH;
    let mut expected = Vec::new();
    {
        let durable = open(&path, 1);
        world.provision_owner(&durable, &runtime);
        world.install_history(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            world.store.clone(),
            runtime.handle().clone(),
        );
        let authority = world.replacement_authority("conn-1");
        for i in 0..=BATCH {
            let operation = format!("batch-{i}");
            let accepted = accept_in(
                &sink,
                &operation,
                None,
                &world.conversation,
                world.conversation_k,
                &world.owner,
                authority.clone(),
            );
            expected.push((operation, accepted.record_id));
        }
    }
    let world = world.reopen();
    let durable = open(&path, 2);
    world.install_history(&durable, &runtime);
    let fault = Arc::new(FailSecond {
        store: world.store.clone(),
        staged: Mutex::new(Vec::new()),
    });
    assert_eq!(
        runtime.block_on(recover_unfinished(&durable, fault.clone(), now_ms())),
        Err(durable::Error::Storage)
    );
    assert_eq!(*fault.staged.lock().unwrap(), [BATCH, 1]);
    assert!(facts(&world, &start).is_empty());
    let pending = runtime
        .block_on(durable.read(|r| r.unfinished_operations()))
        .unwrap()
        .value;
    assert_eq!(pending.len(), BATCH + 1);
    assert!(pending
        .iter()
        .all(|row| row.state == durable::OperationState::Accepted && row.revision == 1));

    let counted = Arc::new(CountLookups {
        store: world.store.clone(),
        conversations: Mutex::new(Vec::new()),
    });
    let (recovered, cost) = runtime
        .block_on(recover_with_cost(
            &durable,
            counted.clone(),
            Default::default(),
            now_ms(),
        ))
        .unwrap();
    assert_eq!(recovered.closed.len(), BATCH + 1);
    assert!(recovered
        .closed
        .iter()
        .all(|row| row.status() == Ok(durable::Status::Interrupted)));
    assert_eq!(facts(&world, &start), expected);
    // The owner already has both collections and both address indexes.
    // Coalesce all 129 facts and their deliveries into one bounded append.
    assert_eq!(
        *counted.conversations.lock().unwrap(),
        [world.conversation_k; 2]
    );
    const { assert!(BATCH < durable::session_journal::MAX_FACTS) };
    assert_eq!(cost.control_statements, 2);
    assert_eq!(cost.data_statements(), 2, "{cost:?}");
    eprintln!("recovery batch ({} close-outs): {cost:?}", BATCH + 1);
    let again = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert!(again.closed.is_empty());
    assert_eq!(facts(&world, &start), expected);
}

/// A close-out journals to its room's current members. Before the Session
/// writer is bound nothing can name them, so recovery refuses and changes
/// nothing; once bound, the same row closes. Startup therefore runs this
/// recovery after `bind_session_writer` (canonical_runtime, step
/// "replace-closeouts").
#[test]
fn a_closeout_refuses_until_the_room_owner_is_bound_then_closes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unbound.sqlite");
    let runtime = runtime();
    let world = TestStore::create(&path);
    let start = world.cursor();
    let expected = {
        let durable = open(&path, 1);
        world.provision_owner(&durable, &runtime);
        world.install_history(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            world.store.clone(),
            runtime.handle().clone(),
        );
        let accepted = accept_in(
            &sink,
            "unbound",
            None,
            &world.conversation,
            world.conversation_k,
            &world.owner,
            world.replacement_authority("conn-1"),
        );
        vec![("unbound".to_owned(), accepted.record_id)]
    };
    let world = world.reopen();
    let durable = open(&path, 2);
    assert_eq!(
        runtime.block_on(recover_unfinished(&durable, world.store.clone(), now_ms())),
        Err(durable::Error::Storage)
    );
    let pending = runtime
        .block_on(durable.read(|r| r.unfinished_operations()))
        .unwrap()
        .value;
    assert_eq!(pending.len(), 1);

    world.install_history(&durable, &runtime);
    // The unbound installation cannot serve a public history read. Check
    // the original cursor after mounting, before retrying the closeout.
    assert!(facts(&world, &start).is_empty());
    let recovered = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), 1);
    assert_eq!(facts(&world, &start), expected);
}
