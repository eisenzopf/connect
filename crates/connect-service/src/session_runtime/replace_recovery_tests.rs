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

struct NoJournal;
impl JournalWriter for NoJournal {
    fn append(&self, _entries: &[connect_store::RuntimeJournalEntry]) -> Result<(), DurableError> {
        Ok(())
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

fn accept(sink: &DurableBinding, operation: &str, expires_at: Option<i64>) -> AcceptedRef {
    let record = AcceptRecord {
        key: OperationKey {
            tenant: "tnt".into(),
            owner: "idn".into(),
            operation: operation.into(),
            keys: crate::session_runtime::durable_open::TEST_KEYS,
        },
        command_type: "connection.replace",
        digest: DIGEST.into(),
        conversation: "cnv".into(),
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
        accept(&sink, "op-preparing", None);
        let sent = accept(&sink, "op-sent", None);
        sink.begin_external(
            &sent,
            &ExternalAttempt {
                id: "op-sent:takeover:1".into(),
                provider: "device-takeover",
                idempotency_key: "op-sent:1".into(),
            },
        )
        .unwrap();
        accept(&sink, "op-late", Some(1));
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    // The next process recovers before it admits anything.
    let durable = open(&path, 2);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, now_ms()))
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
        .block_on(recover_unfinished(&durable, now_ms()))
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
    let durable = open(&dir.path().join("state.sqlite"), 4);
    crate::session_runtime::durable_open::test_provision(&durable, &runtime);
    let sink = DurableBinding::new(
        durable.clone(),
        Arc::new(NoJournal),
        runtime.handle().clone(),
    );
    accept(&sink, "op-live", None);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, now_ms()))
        .unwrap();
    assert!(recovered.closed.is_empty());
    assert!(recovered.rehold.is_empty());
    assert_eq!(
        state(&durable, &runtime, "op-live"),
        (durable::OperationState::Accepted, None)
    );
}
