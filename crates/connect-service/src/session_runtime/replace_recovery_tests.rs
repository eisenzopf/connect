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

/// Journal writer that records what it appended (skipping present IDs, as
/// connect-store does) and can fail its next append.
#[derive(Default)]
struct Recorded {
    entries: std::sync::Mutex<Vec<connect_store::RuntimeJournalEntry>>,
    fail_next: std::sync::Mutex<bool>,
}
impl JournalWriter for Recorded {
    fn append(&self, entries: &[connect_store::RuntimeJournalEntry]) -> Result<(), DurableError> {
        if std::mem::take(&mut *self.fail_next.lock().unwrap()) {
            return Err(DurableError::Unknown);
        }
        let mut stored = self.entries.lock().unwrap();
        for entry in entries {
            if !stored.iter().any(|e| e.id == entry.id) {
                stored.push(entry.clone());
            }
        }
        Ok(())
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// M3: the process dies after the finish committed and before its journal
/// append. The entries were owed in the finish transaction, so the next
/// start-up delivers them, exactly once, and a later start-up has nothing
/// left to replay.
#[test]
fn an_entry_owed_when_the_process_died_is_delivered_once_after_restart() {
    use crate::session_runtime::durable_sink::{Finish, JournalNote};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = runtime();
    {
        let durable = open(&path, 1);
        crate::session_runtime::durable_open::test_provision(&durable, &runtime);
        let journal = Arc::new(Recorded::default());
        let sink = DurableBinding::new(durable.clone(), journal.clone(), runtime.handle().clone());
        let accepted = accept(&sink, "op-owed", None);
        // The append never happens: the process is gone before it.
        *journal.fail_next.lock().unwrap() = true;
        let note = JournalNote {
            recipient: "idn".into(),
            kind: "operation_updated",
            body_json: "{}".into(),
            membership: None,
        };
        assert_eq!(
            sink.finish(&accepted, &Finish::Cancelled, &[note]),
            Err(DurableError::Unknown)
        );
        assert!(journal.entries.lock().unwrap().is_empty());
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let durable = open(&path, 2);
    let journal = Recorded::default();
    runtime
        .block_on(recover_unfinished(&durable, now_ms()))
        .unwrap();
    let paid = runtime
        .block_on(crate::session_runtime::durable_binding::pay_owed(
            &durable, &journal,
        ))
        .unwrap();
    assert_eq!(paid, 1);
    let entries = journal.entries.lock().unwrap().clone();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].conversation_id, "cnv");
    assert!(entries[0].data_json.contains("\"cancelled\""));
    // Replayed and cleared: nothing is delivered twice.
    let again = runtime
        .block_on(crate::session_runtime::durable_binding::pay_owed(
            &durable, &journal,
        ))
        .unwrap();
    assert_eq!(again, 0);
    assert_eq!(journal.entries.lock().unwrap().len(), 1);
}

/// M3: a restart close-out journals its terminal entry to the owner, in the
/// conversation the accept recorded, with nothing but the durable row.
#[test]
fn a_restart_close_out_is_journaled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = runtime();
    {
        let durable = open(&path, 1);
        crate::session_runtime::durable_open::test_provision(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            Arc::new(NoJournal),
            runtime.handle().clone(),
        );
        accept(&sink, "op-cut-short", None);
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let durable = open(&path, 2);
    let journal = Recorded::default();
    let recovered = runtime
        .block_on(recover_unfinished(&durable, now_ms()))
        .unwrap();
    assert_eq!(recovered.closed.len(), 1);
    runtime
        .block_on(crate::session_runtime::durable_binding::pay_owed(
            &durable, &journal,
        ))
        .unwrap();
    let entries = journal.entries.lock().unwrap().clone();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].recipient, "idn");
    assert_eq!(entries[0].conversation_id, "cnv");
    let data: serde_json::Value = serde_json::from_str(&entries[0].data_json).unwrap();
    assert_eq!(data["operation_id"], "op-cut-short");
    assert_eq!(data["state"], "failed");
    assert_eq!(data["code"], "interrupted");
}

/// D4: a telephone replace whose dial began (Call-ID recorded) and never
/// finished closes Unknown at restart, is held again, and its call comes
/// back as a teardown by that Call-ID. A replace with only a device
/// takeover names no call. Nothing is planned to be sent again.
#[test]
fn a_restart_with_a_begun_dial_closes_unknown_and_tears_down_by_call_id() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    {
        let durable = open(&path, 1);
        crate::session_runtime::durable_open::test_provision(&durable, &runtime);
        let sink = DurableBinding::new(
            durable.clone(),
            Arc::new(NoJournal),
            runtime.handle().clone(),
        );
        let dialed = accept(&sink, "op-dialed", None);
        sink.begin_external(
            &dialed,
            &ExternalAttempt {
                id: "op-dialed:dial:call-9@pbx".into(),
                provider: "sip-invite",
                idempotency_key: "call-9@pbx".into(),
            },
        )
        .unwrap();
        let native = accept(&sink, "op-native", None);
        sink.begin_external(
            &native,
            &ExternalAttempt {
                id: "op-native:takeover:1".into(),
                provider: "device-takeover",
                idempotency_key: "op-native:1".into(),
            },
        )
        .unwrap();
        drop(sink);
        Arc::try_unwrap(durable).ok().unwrap().close();
    }
    let durable = open(&path, 2);
    let recovered = runtime
        .block_on(recover_unfinished(&durable, now_ms()))
        .unwrap();
    assert_eq!(
        state(&durable, &runtime, "op-dialed"),
        (durable::OperationState::Unknown, None)
    );
    assert_eq!(
        recovered.teardown,
        vec![Teardown {
            operation: "op-dialed".into(),
            call_id: "call-9@pbx".into(),
        }]
    );
    assert!(recovered
        .rehold
        .iter()
        .any(|r| r.original.as_str() == "op-dialed"));
    // A second restart before reconciliation hands the same call back again
    // (the teardown is idempotent); it is never a dial.
    Arc::try_unwrap(durable).ok().unwrap().close();
    let durable = open(&path, 3);
    let again = runtime
        .block_on(recover_unfinished(&durable, now_ms()))
        .unwrap();
    assert_eq!(again.teardown, recovered.teardown);
}
