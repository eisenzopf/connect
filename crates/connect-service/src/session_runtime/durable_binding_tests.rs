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
            crate::session_runtime::durable_open::test_config(1),
        )
        .unwrap(),
    );
    crate::session_runtime::durable_open::test_provision(&durable, &runtime);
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
            keys: crate::session_runtime::durable_open::TEST_KEYS,
        },
        command_type: "connection.replace",
        digest: digest.into(),
        conversation: "cnv".into(),
        session: "ses".into(),
        terminal_reserve: 1,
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
    crate::session_runtime::durable_open::test_stored(&f.durable, &f._runtime, operation)
}

/// Integrator ruling 1: accept takes the keys the credential binding
/// carries and writes the operation row: exactly one statement, no lookup,
/// no provisioning. A replay is the only path that reads (the existing row).
#[test]
fn accept_is_one_statement_and_reads_nothing() {
    let f = fixture();
    // M3: the first accept in a conversation (per process) interns its
    // journal address: one more statement, once.
    let before = f.sink.spent();
    accept(&f.sink, "op-0");
    assert_eq!(
        f.sink.spent().data_statements() - before.data_statements(),
        2,
        "first accept in a conversation"
    );
    let before = f.sink.spent();
    accept(&f.sink, "op-1");
    let spent = f.sink.spent();
    assert_eq!(
        spent.data_statements() - before.data_statements(),
        1,
        "accept statements"
    );
    // Counter: keys nobody provisioned are refused, not provisioned here.
    let mut stray = record("op-2", DIGEST);
    stray.key.keys.principal = 99;
    assert!(f.sink.accept(&stray).is_err());
    assert_eq!(
        f.sink.spent().data_statements() - spent.data_statements(),
        0,
        "a refused accept runs no statement"
    );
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
    // The finish transaction: the UPDATE, the outcome row (the result has a
    // payload) and, M3, the owed entries, in one transaction. The DELETE
    // clearing the owed row after connect-store's writer appended
    // (boundary entry 6) rides the next write, never a transaction of its
    // own, and never durable_journal.
    assert_eq!(
        finish.data_statements() - before.data_statements(),
        3,
        "finish statements"
    );
    assert_eq!(
        finish.control_statements - before.control_statements,
        2,
        "one transaction"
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
    assert_eq!(
        f.durable.counters().journal_events,
        0,
        "durable_journal stays unused"
    );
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
fn a_deadline_finishes_failed_expired_and_a_cancel_cancelled() {
    let f = fixture();
    let expired = accept(&f.sink, "op-3");
    let record = f.sink.finish(&expired, &Finish::expired(), &[]).unwrap();
    assert_eq!(record.state, DurableState::Failed);
    assert_eq!(stored(&f, "op-3").code, Some(durable::FailureCode::Expired));
    let cancelled = accept(&f.sink, "op-4");
    let record = f.sink.finish(&cancelled, &Finish::Cancelled, &[]).unwrap();
    assert_eq!(record.state, DurableState::Cancelled);
    assert_eq!(stored(&f, "op-4").state, durable::OperationState::Cancelled);
}

#[test]
fn an_unknown_result_after_an_attempt_is_unknown_and_unfinished() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-5");
    f.sink.begin_external(&accepted, &takeover("op-5")).unwrap();
    let record = f.sink.finish(&accepted, &Finish::Unknown, &[]).unwrap();
    assert_eq!(record.state, DurableState::Unknown);
    let unfinished = f
        ._runtime
        .block_on(f.durable.read(|r| r.unfinished_operations()))
        .unwrap()
        .value;
    assert_eq!(unfinished.len(), 1);
    assert_eq!(unfinished[0].operation_id, b"op-5");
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
            crate::session_runtime::durable_open::test_config(2),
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
    assert_eq!(stored(&f, "op-8").state, durable::OperationState::Cancelled);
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

/// G5b, one mapping: a deadline after an attempt is Unknown unless the
/// teardown proved nothing took effect, a revoked credential reads back as credential-revoked,
/// and a live finish never writes Interrupted.
#[test]
fn finishes_use_the_one_typed_mapping() {
    use connect_media::replace::FinishProblem;
    let f = fixture();
    // A plain deadline after an attempt was sent stays Unknown.
    let late = accept(&f.sink, "op-g1");
    f.sink.begin_external(&late, &takeover("op-g1")).unwrap();
    let record = f.sink.finish(&late, &Finish::expired(), &[]).unwrap();
    assert_eq!(record.state, DurableState::Unknown);
    // After a proven teardown (C4) it is Failed/expired.
    let torn = accept(&f.sink, "op-g4");
    f.sink.begin_external(&torn, &takeover("op-g4")).unwrap();
    let record = f
        .sink
        .finish(&torn, &Finish::ExpiredAfterTeardown, &[])
        .unwrap();
    assert_eq!(record.state, DurableState::Failed);
    assert_eq!(
        stored(&f, "op-g4").code,
        Some(durable::FailureCode::Expired)
    );

    let revoked = accept(&f.sink, "op-g2");
    let finish = Finish::Failed {
        problem: FinishProblem::CredentialRevoked,
    };
    f.sink.finish(&revoked, &finish, &[]).unwrap();
    assert_eq!(
        stored(&f, "op-g2").code,
        Some(durable::FailureCode::Forbidden)
    );
    let reread = f.sink.stored(&revoked.key).unwrap().unwrap();
    assert_eq!(
        reread.outcome,
        Some(finish),
        "the problem survives a re-read"
    );

    // Unknown with nothing sent is a definite failure, never Interrupted.
    let unsent = accept(&f.sink, "op-g3");
    let record = f.sink.finish(&unsent, &Finish::Unknown, &[]).unwrap();
    assert_eq!(record.state, DurableState::Failed);
    assert_ne!(
        stored(&f, "op-g3").code,
        Some(durable::FailureCode::Interrupted)
    );
}

/// Validator finding (range 01): an interrupted replace is closed out as
/// start-up recovery does, so a retry with the same operation ID is
/// accepted as a new attempt, not refused as a final failure.
#[test]
fn a_same_id_retry_after_an_interruption_is_accepted() {
    let f = fixture();
    let first = accept(&f.sink, "op-int");
    let record = f.sink.finish(&first, &Finish::Interrupted, &[]).unwrap();
    assert_eq!(record.state, DurableState::Failed);
    assert_eq!(
        stored(&f, "op-int").code,
        Some(durable::FailureCode::Interrupted)
    );
    let retry = accept(&f.sink, "op-int");
    // Same row ID (the operation index), a new open attempt: it finishes.
    let record = f.sink.finish(&retry, &Finish::Cancelled, &[]).unwrap();
    assert_eq!(record.state, DurableState::Cancelled);
    // After an attempt was sent, an interruption is Unknown, never retryable.
    let sent = accept(&f.sink, "op-int2");
    f.sink.begin_external(&sent, &takeover("op-int2")).unwrap();
    let record = f.sink.finish(&sent, &Finish::Interrupted, &[]).unwrap();
    assert_eq!(record.state, DurableState::Unknown);
}

/// DialBegun ruling (D1): the dial's begin carries its SIP Call-ID into
/// connect-durable in one commit with the effect row and the Committing
/// mark, so a restart finds the call to tear down. The cut's begin is a
/// device signal. Counter: an attempt with no provider is refused and
/// writes nothing.
#[test]
fn a_dial_begin_records_its_call_id_in_one_commit_before_anything_is_sent() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-dial");
    let dial = ExternalAttempt {
        id: "op-dial:dial:call-7@pbx".into(),
        provider: "sip-invite",
        idempotency_key: "call-7@pbx".into(),
    };
    let before = f.sink.spent();
    f.sink.begin_external(&accepted, &dial).unwrap();
    let spent = f.sink.spent();
    assert_eq!(
        spent.data_statements() - before.data_statements(),
        2,
        "effect row and Committing mark"
    );
    assert_eq!(
        spent.control_statements - before.control_statements,
        2,
        "one BEGIN/COMMIT"
    );
    assert_eq!(
        stored(&f, "op-dial").state,
        durable::OperationState::Committing
    );
    let effects = f
        ._runtime
        .block_on(f.durable.read(|r| r.unfinished_effects()))
        .unwrap()
        .value;
    assert_eq!(effects.len(), 1);
    assert_eq!(effects[0].provider, durable::Provider::SipReplace);
    assert_eq!(effects[0].provider_ref.as_deref(), Some("call-7@pbx"));
    assert_eq!(effects[0].state, durable::EffectState::Submitting);

    let cut = ExternalAttempt {
        id: "op-dial:cut:5".into(),
        provider: "telephone-cut",
        idempotency_key: "op-dial:5".into(),
    };
    let before = f.sink.spent();
    f.sink.begin_external(&accepted, &cut).unwrap();
    let spent = f.sink.spent();
    assert_eq!(
        spent.data_statements() - before.data_statements(),
        1,
        "already Committing: only the effect row"
    );
    let effects = f
        ._runtime
        .block_on(f.durable.read(|r| r.unfinished_effects()))
        .unwrap()
        .value;
    assert_eq!(effects.len(), 2);
    assert_eq!(effects[1].provider, durable::Provider::DeviceSignal);
    assert_eq!(effects[1].provider_ref, None, "only a dial names a call");

    // Counter: an unknown provider is refused before any write.
    let before = f.sink.spent();
    let refused = f.sink.begin_external(
        &accepted,
        &ExternalAttempt {
            id: "op-dial:other".into(),
            provider: "sip-reinvite",
            idempotency_key: "x".into(),
        },
    );
    assert_eq!(refused, Err(DurableError::Refused));
    assert_eq!(f.sink.spent().statements, before.statements);

    // The finish: its operations UPDATE and the owed journal row, in one
    // transaction; the journal append is connect-store's. No transaction
    // follows to clear the owed row: the next write carries that DELETE.
    let before = f.sink.spent();
    f.sink
        .finish(&accepted, &Finish::Cancelled, &[note("idn-a")])
        .unwrap();
    let spent = f.sink.spent();
    assert_eq!(spent.data_statements() - before.data_statements(), 2);
    assert_eq!(spent.control_statements - before.control_statements, 2);
    assert_eq!(f.journal.entries().len(), 1);
    let owed = |f: &Fixture| {
        f._runtime
            .block_on(f.durable.read(|r| r.owed_journal()))
            .unwrap()
            .value
            .len()
    };
    assert_eq!(owed(&f), 1, "cleared by the next write");
    let before = f.sink.spent();
    accept(&f.sink, "op-next");
    assert_eq!(
        f.sink.spent().data_statements() - before.data_statements(),
        2,
        "the accept and the batched clear"
    );
    assert_eq!(owed(&f), 0);
}
