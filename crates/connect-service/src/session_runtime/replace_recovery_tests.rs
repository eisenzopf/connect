//! Start-up recovery against a real `connect-durable` file: the process that
//! accepted the replaces is gone; the next one closes them and holds their
//! capacity again before admitting anything.
use super::*;
use crate::session_runtime::durable_binding::{DurableBinding, JournalWriter};
use crate::session_runtime::durable_sink::{
    Accept, AcceptRecord, AcceptedRef, DurableError, DurableSink, ExternalAttempt, OperationKey,
};
use connect_session_runtime::capacity::{CapacityLedger, Units};
use std::sync::Arc;

const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000001";

/// For tests about the operation rows only: appends nothing.
struct NoJournal;
impl JournalWriter for NoJournal {
    fn append_in(
        &self,
        _tx: &mut durable::Tx<'_>,
        _entries: &[connect_store::RuntimeJournalEntry],
    ) -> durable::Result<()> {
        Ok(())
    }
    fn unit(
        &self,
        _rows: usize,
    ) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
        Ok(None)
    }
    fn conversation_in(
        &self,
        _tx: &mut durable::Tx<'_>,
        _key: i64,
    ) -> durable::Result<Option<String>> {
        Ok(None)
    }
}

fn open(path: &std::path::Path, epoch: u64) -> Arc<durable::Durable> {
    Arc::new(
        durable::Durable::open(
            path,
            crate::session_runtime::durable_open::test_config(epoch),
        )
        .unwrap(),
    )
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// The durable record's conversation key references the Store's
/// conversations.conversation_key, so the operation names a real one.
fn accept(
    sink: &DurableBinding,
    world: &crate::session_runtime::durable_open::TestStore,
    operation: &str,
    expires_at: Option<i64>,
) -> AcceptedRef {
    accept_in(
        sink,
        operation,
        expires_at,
        &world.conversation,
        world.conversation_k,
    )
}

fn accept_in(
    sink: &DurableBinding,
    operation: &str,
    expires_at: Option<i64>,
    conversation: &str,
    conversation_k: i64,
) -> AcceptedRef {
    let record = AcceptRecord {
        key: OperationKey {
            tenant: "tnt".into(),
            owner: "idn".into(),
            operation: operation.into(),
            keys: crate::session_runtime::durable_open::TEST_KEYS,
        },
        command_type: "connection.replace",
        digest: DIGEST.into(),
        conversation: conversation.into(),
        conversation_k,
        session: "ses".into(),
        terminal_reserve: 3,
        expires_at,
    };
    match sink.accept(&record).unwrap() {
        Accept::New(accepted) => accepted,
        other => panic!("{other:?}"),
    }
}

fn state(
    durable: &durable::Durable,
    runtime: &tokio::runtime::Runtime,
    op: &str,
) -> (durable::OperationState, Option<durable::FailureCode>) {
    let record = crate::session_runtime::durable_open::test_stored(durable, runtime, op);
    (record.state, record.code)
}

#[test]
fn a_restart_closes_unfinished_replaces_and_reholds_their_capacity_first() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let world = crate::session_runtime::durable_open::TestStore::create(&path);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    // The first process: one replace still preparing, one whose takeover was
    // sent, one past its deadline.
    {
        let durable = open(&path, 1);
        crate::session_runtime::durable_open::test_provision(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            Arc::new(NoJournal),
            runtime.handle().clone(),
        );
        accept(&sink, &world, "op-preparing", None);
        let sent = accept(&sink, &world, "op-sent", None);
        sink.begin_external(
            &sent,
            &ExternalAttempt {
                id: "op-sent:takeover:1".into(),
                provider: "device-takeover",
                idempotency_key: "op-sent:1".into(),
            },
        )
        .unwrap();
        accept(&sink, &world, "op-late", Some(1));
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    // The next process recovers before it admits anything.
    let durable = open(&path, 2);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, Arc::new(NoJournal), now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), 3);
    assert_eq!(recovered.effects, 1);
    assert_eq!(recovered.skipped, 0);
    assert_eq!(
        state(&durable, &runtime, "op-preparing"),
        (
            durable::OperationState::Failed,
            Some(durable::FailureCode::Interrupted)
        )
    );
    assert_eq!(
        state(&durable, &runtime, "op-sent"),
        (durable::OperationState::Unknown, None)
    );
    assert_eq!(
        state(&durable, &runtime, "op-late"),
        (
            durable::OperationState::Failed,
            Some(durable::FailureCode::Expired)
        )
    );
    // Only Unknown still owes a finish and is held again, with the reserve
    // its admission took. Interrupted and Expired are finished failures and
    // hold nothing; an interrupted retry is a new admission (D6/D7).
    let mut reheld: Vec<&str> = recovered
        .rehold
        .iter()
        .map(|r| r.original.as_str())
        .collect();
    reheld.sort_unstable();
    assert_eq!(reheld, ["op-sent"]);
    let mut ledger: CapacityLedger<connect_session_runtime::OriginalId> = CapacityLedger::new();
    for entry in &recovered.rehold {
        ledger
            .rehold(entry.original.clone(), entry.tenant.clone(), entry.kind)
            .unwrap();
    }
    // Held under the row's own tenant key: no tenant lookup at recovery.
    let tenant = crate::session_runtime::replace::capacity_tenant(
        crate::session_runtime::durable_open::TEST_KEYS.tenant,
    )
    .unwrap();
    assert_ne!(
        ledger.held(connect_session_runtime::capacity::Scope::Tenant(&tenant)),
        Units::default()
    );
    // A second restart closes nothing more and re-holds the Unknown one.
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = open(&path, 3);
    let again = runtime
        .block_on(recover_unfinished(&durable, Arc::new(NoJournal), now_ms()))
        .unwrap();
    assert!(again.closed.is_empty());
    assert_eq!(again.effects, 0);
    assert_eq!(again.rehold.len(), 1);
    assert_eq!(again.rehold[0].original.as_str(), "op-sent");
}

#[test]
fn recovery_leaves_the_current_process_alone() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let path = dir.path().join("state.sqlite");
    let world = crate::session_runtime::durable_open::TestStore::create(&path);
    let durable = open(&path, 4);
    crate::session_runtime::durable_open::test_provision(&durable, &runtime);
    let sink = DurableBinding::new(
        durable.clone(),
        Arc::new(NoJournal),
        runtime.handle().clone(),
    );
    accept(&sink, &world, "op-live", None);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, Arc::new(NoJournal), now_ms()))
        .unwrap();
    assert!(recovered.closed.is_empty());
    assert!(recovered.rehold.is_empty());
    assert_eq!(
        state(&durable, &runtime, "op-live"),
        (durable::OperationState::Accepted, None)
    );
}

/// connect-store's journal writer whose next job fails after its append
/// ran: the process dying before COMMIT, as the file sees it.
struct DiesBeforeCommit(Arc<connect_store::Store>, std::sync::atomic::AtomicBool);
impl JournalWriter for DiesBeforeCommit {
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[connect_store::RuntimeJournalEntry],
    ) -> durable::Result<()> {
        self.0.append_in(tx, entries)?;
        if self.1.swap(false, std::sync::atomic::Ordering::AcqRel) {
            return Err(durable::Error::Storage);
        }
        Ok(())
    }
    fn unit(&self, rows: usize) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
        self.0.unit(rows)
    }
    fn conversation_in(
        &self,
        tx: &mut durable::Tx<'_>,
        key: i64,
    ) -> durable::Result<Option<String>> {
        self.0.conversation_in(tx, key)
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// Validator 02 finding 1 (replaces the owed-row test): the finish and its
/// journal entry are one transaction. The process dies after the append ran
/// and before COMMIT: neither the finish nor its entry is in the file. The
/// next start-up closes the operation out and journals that close-out in
/// its own transaction, exactly once; a later start-up adds nothing.
#[test]
fn a_kill_before_commit_leaves_neither_and_the_restart_journals_once() {
    use crate::session_runtime::durable_sink::{Finish, JournalNote};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = runtime();
    let world = crate::session_runtime::durable_open::TestStore::create(&path);
    let start = world.cursor();
    {
        let durable = open(&path, 1);
        crate::session_runtime::durable_open::test_provision_as(&durable, &runtime, &world.owner);
        let journal = Arc::new(DiesBeforeCommit(
            world.store.clone(),
            std::sync::atomic::AtomicBool::new(true),
        ));
        let sink = DurableBinding::new(durable.clone(), journal, runtime.handle().clone());
        let accepted = accept_in(
            &sink,
            "op-died",
            None,
            &world.conversation,
            world.conversation_k,
        );
        let note = JournalNote {
            recipient: world.owner.clone(),
            kind: "operation_updated",
            body_json: "{}".into(),
            membership: None,
        };
        assert_eq!(
            sink.finish(&accepted, &Finish::Cancelled, &[note]),
            Err(DurableError::Unknown)
        );
        assert_eq!(
            state(&durable, &runtime, "op-died"),
            (durable::OperationState::Accepted, None),
            "no finish"
        );
        assert!(world.operation_events(&start).is_empty(), "no entry");
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let durable = open(&path, 2);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), 1);
    let entries = world.operation_events(&start);
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(entries[0]["data"]["data"]["state"], "failed", "{entries:?}");
    let raw = crate::session_runtime::durable_open::test_raw_operation_data(&durable, &runtime);
    assert_eq!(raw.len(), 1, "{raw:?}");
    assert_eq!(raw[0]["code"], "interrupted", "{raw:?}");
    assert_ne!(raw[0]["state"], "cancelled", "the lost finish never shows");
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = open(&path, 3);
    let again = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert!(again.closed.is_empty());
    assert_eq!(world.operation_events(&start).len(), 1, "delivered once");
}

/// A restart close-out journals its terminal entry to the owner, in the
/// conversation the accept stored, from the durable row alone, in the
/// close-out's own transaction.
#[test]
fn a_restart_close_out_is_journaled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = runtime();
    let world = crate::session_runtime::durable_open::TestStore::create(&path);
    let start = world.cursor();
    {
        let durable = open(&path, 1);
        crate::session_runtime::durable_open::test_provision_as(&durable, &runtime, &world.owner);
        let sink = DurableBinding::new(
            durable.clone(),
            world.store.clone(),
            runtime.handle().clone(),
        );
        accept_in(
            &sink,
            "op-cut-short",
            None,
            &world.conversation,
            world.conversation_k,
        );
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let durable = open(&path, 2);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), 1);
    let entries = world.operation_events(&start);
    assert_eq!(entries.len(), 1, "{entries:?}");
    let text = entries[0].to_string();
    for expected in ["op-cut-short", "failed"] {
        assert!(text.contains(expected), "{expected} missing from {text}");
    }
    // The stored entry carries the close-out's code; the client projection
    // shows the operation, its record and state.
    let raw = crate::session_runtime::durable_open::test_raw_operation_data(&durable, &runtime);
    assert_eq!(raw.len(), 1, "{raw:?}");
    assert_eq!(raw[0]["code"], "interrupted");
    assert_eq!(raw[0]["operation_id"], "op-cut-short");
}

/// Adversarial review W5, the close-out counterpart of
/// `a_failed_finish_job_leaves_neither_the_finish_nor_the_entry`: a restart
/// close-out whose journal append fails fails the recovery and rolls back,
/// so the operation is never closed without its entry. Counter: the next
/// start-up, with the writer working, closes it and journals it once.
#[test]
fn a_failed_close_out_append_leaves_the_operation_open_and_unjournaled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = runtime();
    let world = crate::session_runtime::durable_open::TestStore::create(&path);
    let start = world.cursor();
    {
        let durable = open(&path, 1);
        crate::session_runtime::durable_open::test_provision_as(&durable, &runtime, &world.owner);
        let sink = DurableBinding::new(
            durable.clone(),
            world.store.clone(),
            runtime.handle().clone(),
        );
        accept_in(
            &sink,
            "op-unjournaled",
            None,
            &world.conversation,
            world.conversation_k,
        );
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let durable = open(&path, 2);
    let failing = Arc::new(DiesBeforeCommit(
        world.store.clone(),
        std::sync::atomic::AtomicBool::new(true),
    ));
    let failed = runtime.block_on(recover_unfinished(&durable, failing, now_ms()));
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(
        state(&durable, &runtime, "op-unjournaled"),
        (durable::OperationState::Accepted, None),
        "not closed without its entry"
    );
    assert!(world.operation_events(&start).is_empty(), "no entry");
    assert!(
        crate::session_runtime::durable_open::test_raw_operation_data(&durable, &runtime)
            .is_empty()
    );
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = open(&path, 3);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, world.store.clone(), now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), 1);
    assert_eq!(world.operation_events(&start).len(), 1);
    assert_eq!(
        state(&durable, &runtime, "op-unjournaled").0,
        durable::OperationState::Failed
    );
}
