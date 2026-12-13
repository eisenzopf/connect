use super::*;
use crate::session_runtime::durable_sink::DurableSink;

const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000001";
const OTHER: &str = "0000000000000000000000000000000000000000000000000000000000000002";

struct Fixture {
    _dir: tempfile::TempDir,
    _runtime: tokio::runtime::Runtime,
    durable: Arc<durable::Durable>,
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
                ..durable::Config::default()
            },
        )
        .unwrap(),
    );
    let sink = DurableBinding::new(durable.clone(), runtime.handle().clone());
    Fixture {
        _dir: dir,
        _runtime: runtime,
        durable,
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
    // One UPDATE and one batched journal INSERT.
    assert_eq!(
        finish.data_statements() - before.data_statements(),
        2,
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
    let journal = f
        ._runtime
        .block_on(f.durable.read(|r| r.journal_after("idn-a", 0, 10)))
        .unwrap()
        .value;
    assert_eq!(journal.len(), 1);
    assert_eq!(journal[0].kind, "operation_updated");
    assert_eq!(journal[0].operation_id.as_deref(), Some("op-1"));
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
    let other = DurableBinding::new(f.durable.clone(), f._runtime.handle().clone());
    assert_eq!(
        other.finish(&accepted, &Finish::Cancelled, &[]),
        Err(DurableError::NotOpen)
    );
    assert_eq!(stored(&f, "op-6").state, durable::OperationState::Accepted);
}
