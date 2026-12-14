//! Observe actual Store inserts and worker statement counts across an
//! ordered batch boundary, including rollback after the second insert.
use super::*;
use crate::session_runtime::durable_open::{test_provision_as, TestStore};
use connect_store::{RuntimeJournalEntry, RuntimeJournalUnit, Store};
use std::sync::Mutex;

struct FailSecond {
    store: Arc<Store>,
    inserted: Mutex<Vec<usize>>,
}

impl JournalWriter for FailSecond {
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[RuntimeJournalEntry],
    ) -> durable::Result<()> {
        self.store.append_in(tx, entries)?;
        let mut batches = self.inserted.lock().unwrap();
        batches.push(entries.len());
        if batches.len() == 2 {
            return Err(durable::Error::Storage);
        }
        Ok(())
    }
    fn unit(&self, rows: usize) -> Result<Option<RuntimeJournalUnit>, DurableError> {
        self.store.unit(rows)
    }
    fn conversation_in(
        &self,
        tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>> {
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
        test_provision_as(&durable, &runtime, &world.owner);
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
    let durable = open(&path, 2);
    let fault = Arc::new(FailSecond {
        store: world.store.clone(),
        inserted: Mutex::new(Vec::new()),
    });
    assert_eq!(
        runtime.block_on(recover_unfinished(&durable, fault.clone(), now_ms())),
        Err(durable::Error::Storage)
    );
    assert_eq!(*fault.inserted.lock().unwrap(), [BATCH, 1]);
    assert!(facts(&world, &start).is_empty());
    let pending = runtime
        .block_on(durable.read(|r| r.unfinished_operations()))
        .unwrap()
        .value;
    assert_eq!(pending.len(), BATCH + 1);
    assert!(pending
        .iter()
        .all(|row| row.state == durable::OperationState::Accepted && row.revision == 1));

    let (recovered, cost) = runtime
        .block_on(recover_with_cost(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), BATCH + 1);
    assert!(recovered
        .closed
        .iter()
        .all(|row| row.status() == Ok(durable::Status::Interrupted)));
    assert_eq!(facts(&world, &start), expected);
    // Two open-row scans. Each batch reads one conversation and principal
    // and issues one journal INSERT. SQLite also traces three Store trigger
    // programs per row, in addition to the conditional close UPDATE.
    assert_eq!(cost.control_statements, 2);
    assert_eq!(
        cost.data_statements(),
        2 + 2 * 3 + 4 * (BATCH as u64 + 1),
        "{cost:?}"
    );
    eprintln!("recovery batch ({} close-outs): {cost:?}", BATCH + 1);
    let again = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert!(again.closed.is_empty());
    assert_eq!(facts(&world, &start), expected);
}
