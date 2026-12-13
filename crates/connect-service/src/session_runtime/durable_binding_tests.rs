use super::*;
use crate::session_runtime::durable_sink::DurableSink;
use std::sync::Mutex;

const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000001";
const OTHER: &str = "0000000000000000000000000000000000000000000000000000000000000002";

/// connect-store's journal writer as the binding sees it, with an injected
/// failure.
#[derive(Default)]
pub(super) struct MemoryJournal {
    entries: Mutex<Vec<RuntimeJournalEntry>>,
    fail_next: Mutex<Option<DurableError>>,
}

impl MemoryJournal {
    pub(super) fn entries(&self) -> Vec<RuntimeJournalEntry> {
        self.entries.lock().unwrap().clone()
    }
    pub(super) fn fail_next(&self, error: DurableError) {
        *self.fail_next.lock().unwrap() = Some(error);
    }
}

impl JournalWriter for MemoryJournal {
    fn append(&self, entries: &[RuntimeJournalEntry]) -> Result<(), DurableError> {
        if let Some(error) = self.fail_next.lock().unwrap().take() {
            return Err(error);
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

struct Fixture {
    dir: tempfile::TempDir,
    _runtime: tokio::runtime::Runtime,
    durable: Arc<durable::Durable>,
    journal: Arc<MemoryJournal>,
    sink: DurableBinding,
}

fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let durable = Arc::new(
        durable::Durable::open(
            &dir.path().join("state.sqlite"),
            durable::Config {
                meter: true,
                owner_epoch: "epoch-test".into(),
                busy_timeout: std::time::Duration::from_millis(50),
                ..durable::Config::default()
            },
        )
        .unwrap(),
    );
    let journal = Arc::new(MemoryJournal::default());
    let sink = DurableBinding::new(durable.clone(), journal.clone(), runtime.handle().clone());
    Fixture {
        dir,
        _runtime: runtime,
        durable,
        journal,
        sink,
    }
}

fn record(operation: &str, digest: &str) -> AcceptRecord {
    AcceptRecord {
        key: OperationKey {
            tenant: "tnt".into(),
            owner: "idn".into(),
            operation: operation.into(),
        },
        command_type: "connection.replace",
        digest: digest.into(),
        conversation: "cnv".into(),
        session: "ses".into(),
        intent_json: "{}".into(),
        expires_at: None,
    }
}

fn accept(sink: &DurableBinding, operation: &str) -> AcceptedRef {
    match sink.accept(&record(operation, DIGEST)).unwrap() {
        Accept::New(accepted) => accepted,
        other => panic!("expected a new accept, got {other:?}"),
    }
}

fn note(recipient: &str) -> JournalNote {
    JournalNote {
        recipient: recipient.into(),
        kind: "operation_updated",
        body_json: "{}".into(),
        membership: None,
    }
}

fn takeover(operation: &str) -> ExternalAttempt {
    ExternalAttempt {
        id: format!("{operation}:takeover"),
        provider: "device-takeover",
        idempotency_key: format!("{operation}:1"),
    }
}

fn stored(f: &Fixture, operation: &str) -> durable::OperationRecord {
    let key = durable::OperationKey::new("tnt", "idn", operation);
    f._runtime
        .block_on(f.durable.read(move |r| r.operation(&key)))
        .unwrap()
        .value
        .unwrap()
}

#[test]
fn a_replace_is_accepted_committing_and_finished_with_its_journal_in_few_statements() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-1");
    assert_eq!(stored(&f, "op-1").state, durable::OperationState::Accepted);
    f.sink.begin_external(&accepted, &takeover("op-1")).unwrap();
    // Re-recording the same attempt is idempotent and keeps Committing.
    f.sink.begin_external(&accepted, &takeover("op-1")).unwrap();
    assert_eq!(
        stored(&f, "op-1").state,
        durable::OperationState::Committing
    );
    let before = f.sink.spent();
    let done = Finish::Completed {
        result_json: r#"{"generation":2}"#.into(),
    };
    let record = f
        .sink
        .finish(&accepted, &done, &[note("idn-a"), note("idn-b")])
        .unwrap();
    assert_eq!(record.state, DurableState::Completed);
    assert_eq!(record.outcome, Some(done.clone()));
    let finish = f.sink.spent();
    // One UPDATE in connect-durable; the journal goes to connect-store's
    // writer (boundary entry 6), never durable_journal.
    assert_eq!(
        finish.data_statements() - before.data_statements(),
        1,
        "finish statements"
    );
    // Finishing again with the same outcome answers from the record.
    assert_eq!(
        f.sink.finish(&accepted, &done, &[]).unwrap().state,
        DurableState::Completed
    );
    assert_eq!(
        f.sink.finish(&accepted, &Finish::Cancelled, &[]),
        Err(DurableError::NotOpen)
    );
    assert_eq!(
        f.sink.begin_external(&accepted, &takeover("op-1")),
        Err(DurableError::NotOpen)
    );
    let durable_journal = f
        ._runtime
        .block_on(f.durable.read(|r| r.journal_after("idn-a", 0, 10)))
        .unwrap()
        .value;
    assert!(durable_journal.is_empty(), "durable_journal stays unused");
    let journal = f.journal.entries();
    assert_eq!(journal.len(), 2);
    assert_eq!(journal[0].recipient, "idn-a");
    assert_eq!(journal[0].kind, "operation_updated");
    assert_eq!(journal[0].conversation_id, "cnv");
    let data: serde_json::Value = serde_json::from_str(&journal[0].data_json).unwrap();
    assert_eq!(data["operation_id"], "op-1");
    assert_eq!(data["state"], "completed");
    assert_eq!(data["record_id"], accepted.record_id);
}

#[test]
fn a_replay_answers_from_the_record_and_another_digest_conflicts() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-2");
    match f.sink.accept(&record("op-2", DIGEST)).unwrap() {
        Accept::Replay(replay) => {
            assert_eq!(replay.accepted, accepted);
            assert_eq!(replay.state, DurableState::Accepted);
        }
        other => panic!("expected a replay, got {other:?}"),
    }
    assert_eq!(
        f.sink.accept(&record("op-2", OTHER)).unwrap(),
        Accept::Conflict
    );
}

#[test]
fn a_deadline_finishes_failed_expired_and_a_cancel_failed_cancelled() {
    let f = fixture();
    let expired = accept(&f.sink, "op-3");
    let record = f.sink.finish(&expired, &Finish::expired(), &[]).unwrap();
    assert_eq!(record.state, DurableState::Failed);
    assert_eq!(stored(&f, "op-3").code.as_deref(), Some("expired"));
    let cancelled = accept(&f.sink, "op-4");
    let record = f.sink.finish(&cancelled, &Finish::Cancelled, &[]).unwrap();
    assert_eq!(record.state, DurableState::Cancelled);
    assert_eq!(stored(&f, "op-4").code.as_deref(), Some(CANCELLED));
}

#[test]
fn an_unknown_result_after_an_attempt_is_unknown_and_unfinished() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-5");
    f.sink.begin_external(&accepted, &takeover("op-5")).unwrap();
    let record = f.sink.finish(&accepted, &Finish::Unknown, &[]).unwrap();
    assert_eq!(record.state, DurableState::Unknown);
    let unfinished = f.sink.unfinished().unwrap();
    assert_eq!(unfinished.len(), 1);
    assert_eq!(unfinished[0].accepted.key.operation, "op-5");
}

#[test]
fn only_the_accepting_process_finishes_an_operation() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-6");
    let other = DurableBinding::new(
        f.durable.clone(),
        f.journal.clone(),
        f._runtime.handle().clone(),
    );
    assert_eq!(
        other.finish(&accepted, &Finish::Cancelled, &[]),
        Err(DurableError::NotOpen)
    );
    assert_eq!(stored(&f, "op-6").state, durable::OperationState::Accepted);
}

/// Ruling 3: a durable write failure must not lose the handle. The finish
/// fails while another writer holds the file; the operation stays open, and
/// the retry under the same operation ID finishes it once.
#[test]
fn a_failed_finish_keeps_the_handle_and_the_retry_finishes_once() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-7");
    let blocker = Arc::new(
        durable::Durable::open(
            &f.dir.path().join("state.sqlite"),
            durable::Config {
                owner_epoch: "epoch-blocker".into(),
                ..durable::Config::default()
            },
        )
        .unwrap(),
    );
    let (started, holding) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let held = f._runtime.spawn({
        let blocker = blocker.clone();
        async move {
            blocker
                .write(move |_tx| {
                    started.send(()).unwrap();
                    let _ = released.recv();
                    Ok(())
                })
                .await
        }
    });
    holding.recv().unwrap();
    let done = Finish::Completed {
        result_json: "{}".into(),
    };
    let failed = f.sink.finish(&accepted, &done, &[note("idn-a")]);
    assert!(
        matches!(failed, Err(DurableError::Unknown | DurableError::Refused)),
        "{failed:?}"
    );
    assert_eq!(stored(&f, "op-7").state, durable::OperationState::Accepted);
    assert!(
        f.journal.entries().is_empty(),
        "no notice before the finish"
    );
    release.send(()).unwrap();
    f._runtime.block_on(held).unwrap().unwrap();
    let record = f
        .sink
        .finish(&accepted, &done, &[note("idn-a")])
        .expect("the retry finishes");
    assert_eq!(record.state, DurableState::Completed);
    assert_eq!(record.accepted, accepted, "same operation and record");
    assert_eq!(stored(&f, "op-7").state, durable::OperationState::Succeeded);
    assert_eq!(f.journal.entries().len(), 1);
}

/// Ruling 3, journal side: the finish committed but connect-store's journal
/// writer failed. The entry stays owed; the retry appends it once.
#[test]
fn a_failed_journal_append_is_owed_and_appended_once_on_retry() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-8");
    f.journal.fail_next(DurableError::Unknown);
    assert_eq!(
        f.sink
            .finish(&accepted, &Finish::Cancelled, &[note("idn-a")]),
        Err(DurableError::Unknown)
    );
    assert_eq!(stored(&f, "op-8").code.as_deref(), Some(CANCELLED));
    assert!(f.journal.entries().is_empty());
    // Another outcome cannot replace the committed one.
    assert_eq!(
        f.sink
            .finish(&accepted, &Finish::expired(), &[note("idn-a")]),
        Err(DurableError::NotOpen)
    );
    let record = f
        .sink
        .finish(&accepted, &Finish::Cancelled, &[note("idn-a")])
        .unwrap();
    assert_eq!(record.state, DurableState::Cancelled);
    assert_eq!(f.journal.entries().len(), 1);
    // Once paid, a further retry answers from the record.
    f.sink
        .finish(&accepted, &Finish::Cancelled, &[note("idn-a")])
        .unwrap();
    assert_eq!(f.journal.entries().len(), 1);
}
