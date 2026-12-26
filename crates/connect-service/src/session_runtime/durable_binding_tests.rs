use super::*;
use crate::session_runtime::durable_sink::DurableSink;

const DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000001";
const OTHER: &str = "0000000000000000000000000000000000000000000000000000000000000002";

/// connect-store's journal writer, appending inside the durable job, with
/// an injected failure after the append ran (so the job fails holding both
/// the finish and the entry in its savepoint).
pub(super) struct TestJournal {
    pub(super) store: Arc<connect_store::Store>,
    fail_after_append: std::sync::atomic::AtomicBool,
}

impl TestJournal {
    pub(super) fn new(store: Arc<connect_store::Store>) -> Self {
        Self {
            store,
            fail_after_append: Default::default(),
        }
    }
    pub(super) fn fail_next(&self) {
        self.fail_after_append
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

impl JournalWriter for TestJournal {
    fn append_in(
        &self,
        tx: &mut durable::Tx<'_>,
        entries: &[RuntimeJournalEntry],
    ) -> durable::Result<()> {
        self.store.append_in(tx, entries)?;
        if self
            .fail_after_append
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return Err(durable::Error::Storage);
        }
        Ok(())
    }
    fn unit(&self) -> Result<Option<connect_store::RuntimeJournalUnit>, DurableError> {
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

thread_local! {
    /// The fixture's conversation and owner identity, for the helpers.
    static WORLD: std::cell::RefCell<(String, String, i64, Option<durable::ReplacementAuthority>)> = Default::default();
}

fn conversation() -> String {
    WORLD.with(|w| w.borrow().0.clone())
}

fn conversation_k() -> i64 {
    WORLD.with(|w| w.borrow().2)
}

fn owner() -> String {
    WORLD.with(|w| w.borrow().1.clone())
}

struct Fixture {
    dir: tempfile::TempDir,
    _runtime: tokio::runtime::Runtime,
    durable: Arc<durable::Durable>,
    journal: Arc<TestJournal>,
    world: crate::session_runtime::durable_open::TestStore,
    /// A client position before the fixture's first append.
    start: String,
    sink: DurableBinding,
}

impl Fixture {
    /// The owner's operation entries a client reads, oldest first.
    fn entries(&self) -> Vec<serde_json::Value> {
        self.world.operation_events(&self.start)
    }
}

fn fixture() -> Fixture {
    fixture_with_config(crate::session_runtime::durable_open::test_config(1))
}

fn fixture_with_config(config: durable::Config) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let path = dir.path().join("state.sqlite");
    let world = crate::session_runtime::durable_open::TestStore::create(&path);
    WORLD.with(|w| {
        *w.borrow_mut() = (
            world.conversation.clone(),
            world.owner.clone(),
            world.conversation_k,
            Some(world.replacement_authority("conn-1")),
        )
    });
    let mounted = config.transition_journal.is_some();
    // Once identity facts exist an unmounted Store cannot issue a cursor.
    let prior_position = (!mounted).then(|| world.cursor());
    if !mounted {
        // The malformed-row fixtures need the same signed identities as
        // recovery. Provision them before opening the isolated raw writer.
        // Never bind a Session reader to the temporary writer.
        let mut setup = config.clone();
        setup.transition_journal = Some(connect_store::runtime_transition_journal());
        let bootstrap = durable::Durable::open(&path, setup).unwrap();
        world.provision_owner(&bootstrap, &runtime);
        bootstrap.close();
    }
    let durable = Arc::new(durable::Durable::open(&path, config).unwrap());
    if mounted {
        world.provision_owner(&durable, &runtime);
        world.install_history(&durable, &runtime);
    }
    let journal = Arc::new(TestJournal::new(world.store.clone()));
    let sink = DurableBinding::new(durable.clone(), journal.clone(), runtime.handle().clone());
    let start = prior_position.unwrap_or_else(|| world.cursor());
    Fixture {
        dir,
        _runtime: runtime,
        durable,
        journal,
        world,
        start,
        sink,
    }
}

fn record(operation: &str, digest: &str) -> AcceptRecord {
    AcceptRecord {
        key: OperationKey {
            tenant: "tnt".into(),
            owner: owner(),
            operation: operation.into(),
            keys: crate::session_runtime::durable_open::TEST_KEYS,
        },
        command_type: "connection.replace",
        digest: digest.into(),
        conversation: conversation(),
        conversation_k: conversation_k(),
        session: "ses".into(),
        connection: Some("conn-1".to_owned()),
        expected_revision: Some(7),
        authority: WORLD.with(|world| world.borrow().3.clone()),
        terminal_reserve: 1,
        expires_at: None,
    }
}

fn telephone_record(operation: &str) -> AcceptRecord {
    let mut request = record(operation, DIGEST);
    let authority = request.authority.as_mut().unwrap();
    authority.transport = Some(durable::ReplacementTransport::Telephone);
    authority.candidate_connection_id = None;
    request
}

fn accept_telephone(f: &Fixture, operation: &str) -> AcceptedRef {
    let Accept::New(accepted) = f.sink.accept(&telephone_record(operation)).unwrap() else {
        panic!("expected a new telephone replacement")
    };
    accepted
}

fn prepared_native(f: &Fixture, operation: &str) -> AcceptedRef {
    let accepted = accept(&f.sink, operation);
    f.sink
        .confirm_native_setup_for_test(f._runtime.handle(), &accepted, "conn-target", DIGEST);
    accepted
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

/// OPS-001/009. A held transaction on this same writer must not
/// serialize an installed operation lookup behind the job.
#[test]
fn committed_status_and_absence_do_not_queue_behind_an_open_writer() {
    use std::{sync::mpsc, time::Duration};

    let f = fixture();
    let accepted = accept(&f.sink, "committed-lookup");
    let missing = record("absent-lookup", DIGEST).key;
    let (entered, started) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    let pending = f
        .durable
        .try_write(move |_tx| {
            entered.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(())
        })
        .unwrap();
    started.recv_timeout(Duration::from_secs(10)).unwrap();
    let before = f.sink.spent();
    let (reply, response) = mpsc::sync_channel(1);
    let observed = std::thread::scope(|scope| {
        let sink = &f.sink;
        let key = accepted.key.clone();
        scope.spawn(move || {
            reply
                .send((sink.stored(&key), sink.stored(&missing)))
                .unwrap();
        });
        let observed = response.recv_timeout(Duration::from_secs(3));
        release.send(()).unwrap();
        observed
    });
    f._runtime.block_on(pending.wait()).unwrap();
    let (found, absent) = observed.expect("the journal worker blocked an in-memory read");
    let row = found.unwrap().unwrap();
    assert_eq!(row.accepted, accepted);
    assert_eq!(row.state, DurableState::Accepted);
    assert!(absent.unwrap().is_none());
    assert_eq!(before.statements, f.sink.spent().statements);
    assert_eq!(before.vm_steps, f.sink.spent().vm_steps);
}

/// Accept uses the credential's assigned keys for one journal append.
/// Duplicate detection uses the resident ledger.
#[test]
fn accept_is_one_statement_and_reads_nothing() {
    let f = fixture();
    // The conversation comes with the record from the Session owner and
    // is stored by the accept INSERT: the first accept in a conversation
    // costs what every other does (no interning).
    let before = f.sink.spent();
    accept(&f.sink, "op-0");
    assert_eq!(
        f.sink.spent().data_statements() - before.data_statements(),
        1,
        "first accept in a conversation"
    );
    assert_eq!(stored(&f, "op-0").journal, Some(conversation_k()));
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
    let accepted = prepared_native(&f, "op-1");
    assert_eq!(stored(&f, "op-1").state, durable::OperationState::Accepted);
    f.sink.begin_external(&accepted, &takeover("op-1")).unwrap();
    // Re-recording the same attempt is idempotent and keeps Committing.
    f.sink.begin_external(&accepted, &takeover("op-1")).unwrap();
    assert_eq!(
        stored(&f, "op-1").state,
        durable::OperationState::Committing
    );
    let done = Finish::Completed {
        result_json: r#"{"generation":2}"#.into(),
    };
    // One movement has exactly one addressed projection. A duplicated
    // delivery must fail atomically and leave the attempt open.
    assert!(f
        .sink
        .finish(&accepted, &done, &[note(&owner()), note(&owner())])
        .is_err());
    assert_eq!(
        stored(&f, "op-1").state,
        durable::OperationState::Committing
    );
    assert!(f.entries().is_empty());
    let before = f.sink.spent();
    let record = f.sink.finish(&accepted, &done, &[note(&owner())]).unwrap();
    assert_eq!(record.state, DurableState::Completed);
    assert_eq!(record.outcome, Some(done.clone()));
    assert_eq!(
        record.conversation_id.as_deref(),
        Some(f.world.conversation.as_str())
    );
    assert_eq!(record.session_id.as_deref(), Some("ses"));
    assert_eq!(record.connection_id.as_deref(), Some("conn-1"));
    assert_eq!(record.expected_revision, Some(7));
    assert_eq!(record.created_at, accepted.created_at);
    assert!(record.created_at > 0 && record.updated_at >= record.created_at);
    let finish = f.sink.spent();
    let cost = durable::Cost {
        statements: finish.statements - before.statements,
        control_statements: finish.control_statements - before.control_statements,
        vm_steps: finish.vm_steps - before.vm_steps,
    };
    println!(
        "budget runtime finish (one movement and delivery): data_statements={} control_statements={} vm_steps={}",
        cost.data_statements(),
        cost.control_statements,
        cost.vm_steps
    );
    assert_eq!(
        cost.data_statements(),
        2,
        "one fact and one delivery INSERT"
    );
    assert_eq!(cost.control_statements, 2, "one transaction");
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
    let journal = f.entries();
    assert_eq!(journal.len(), 1);
    let finished = stored(&f, "op-1");
    for (n, entry) in journal.iter().enumerate() {
        assert_eq!(
            entry["event_id"],
            format!("rt-{}-{}-{n}", accepted.record_id, finished.revision)
        );
        assert_eq!(entry["conversation_id"], f.world.conversation);
        assert_eq!(entry["kind"], "operation_updated");
        assert_eq!(entry["operation_id"], "op-1");
        assert_eq!(entry["session_id"], "ses");
        assert_eq!(entry["connection_id"], "conn-1");
        assert_eq!(entry["revision"], finished.revision);
        assert_eq!(
            entry["data"],
            serde_json::json!({
                "kind": "operation",
                "data": {"operation_id": "op-1", "record_id": accepted.record_id, "state": "completed"}
            })
        );
    }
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
    let record = f
        .sink
        .finish(&expired, &Finish::expired(), &[note(&owner())])
        .unwrap();
    assert_eq!(record.state, DurableState::Failed);
    assert_eq!(stored(&f, "op-3").code, Some(durable::FailureCode::Expired));
    let cancelled = accept(&f.sink, "op-4");
    let record = f
        .sink
        .finish(&cancelled, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(record.state, DurableState::Cancelled);
    assert_eq!(stored(&f, "op-4").state, durable::OperationState::Cancelled);
}

#[test]
fn an_unknown_result_after_an_attempt_is_unknown_and_unfinished() {
    let f = fixture();
    let accepted = prepared_native(&f, "op-5");
    f.sink.begin_external(&accepted, &takeover("op-5")).unwrap();
    let record = f
        .sink
        .finish(&accepted, &Finish::Unknown, &[note(&owner())])
        .unwrap();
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
    let accepted = prepared_native(&f, "op-7");
    f.sink.begin_external(&accepted, &takeover("op-7")).unwrap();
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
    let failed = f.sink.finish(&accepted, &done, &[note(&owner())]);
    assert!(
        matches!(failed, Err(DurableError::Unknown | DurableError::Refused)),
        "{failed:?}"
    );
    assert_eq!(
        stored(&f, "op-7").state,
        durable::OperationState::Committing
    );
    release.send(()).unwrap();
    f._runtime.block_on(held).unwrap().unwrap();
    // Read once the other writer let go (a client read takes the Store's
    // own write lock for its bookkeeping).
    assert!(f.entries().is_empty(), "no notice before the finish");
    let record = f
        .sink
        .finish(&accepted, &done, &[note(&owner())])
        .expect("the retry finishes");
    assert_eq!(record.state, DurableState::Completed);
    assert_eq!(record.accepted, accepted, "same operation and record");
    assert_eq!(stored(&f, "op-7").state, durable::OperationState::Succeeded);
    assert_eq!(f.entries().len(), 1);
}

/// Validator 02 finding 1: the journal entries are appended inside the
/// finish's own transaction. When the job fails after the append ran (the
/// process dying before COMMIT looks the same to the file), neither the
/// finish nor the entry is there; the handle stays open and the retry
/// finishes and appends once. No owed row exists at any point.
#[test]
fn a_failed_finish_job_leaves_neither_the_finish_nor_the_entry() {
    let f = fixture();
    let accepted = accept(&f.sink, "op-8");
    f.journal.fail_next();
    assert_eq!(
        f.sink
            .finish(&accepted, &Finish::Cancelled, &[note(&owner())]),
        Err(DurableError::Unknown)
    );
    assert_eq!(stored(&f, "op-8").state, durable::OperationState::Accepted);
    assert!(f.entries().is_empty(), "the append rolled back with it");
    let record = f
        .sink
        .finish(&accepted, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(record.state, DurableState::Cancelled);
    assert_eq!(stored(&f, "op-8").state, durable::OperationState::Cancelled);
    assert_eq!(f.entries().len(), 1);
    // A further retry answers from the record and appends nothing.
    f.sink
        .finish(&accepted, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(f.entries().len(), 1);
    // Counter: an entry connect-store refuses fails the finish too.
    let refused = accept(&f.sink, "op-9");
    let mut wrong = note(&owner());
    wrong.kind = "message_created";
    assert_eq!(
        f.sink.finish(&refused, &Finish::Cancelled, &[wrong]),
        Err(DurableError::Refused)
    );
    assert_eq!(stored(&f, "op-9").state, durable::OperationState::Accepted);
}

/// G5b, one mapping: a deadline after an attempt is Unknown unless the
/// teardown proved nothing took effect, a revoked credential reads back as credential-revoked,
/// and a live finish never writes Interrupted.
#[test]
fn finishes_use_the_one_typed_mapping() {
    use connect_media::replace::FinishProblem;
    let f = fixture();
    // A plain deadline after an attempt was sent stays Unknown.
    let late = prepared_native(&f, "op-g1");
    f.sink.begin_external(&late, &takeover("op-g1")).unwrap();
    let record = f
        .sink
        .finish(&late, &Finish::expired(), &[note(&owner())])
        .unwrap();
    assert_eq!(record.state, DurableState::Unknown);
    // After a proven teardown (C4) it is Failed/expired.
    let torn = prepared_native(&f, "op-g4");
    f.sink.begin_external(&torn, &takeover("op-g4")).unwrap();
    let record = f
        .sink
        .finish(&torn, &Finish::ExpiredAfterTeardown, &[note(&owner())])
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
    f.sink.finish(&revoked, &finish, &[note(&owner())]).unwrap();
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
    let record = f
        .sink
        .finish(&unsent, &Finish::Unknown, &[note(&owner())])
        .unwrap();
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
    let record = f
        .sink
        .finish(&first, &Finish::Interrupted, &[note(&owner())])
        .unwrap();
    assert_eq!(record.state, DurableState::Failed);
    assert_eq!(
        stored(&f, "op-int").code,
        Some(durable::FailureCode::Interrupted)
    );
    let retry = accept(&f.sink, "op-int");
    assert_eq!(first.record_id, retry.record_id);
    assert!(retry.accepted_revision > first.accepted_revision);
    assert_eq!(
        f.sink.begin_external(&first, &takeover("op-int")),
        Err(DurableError::NotOpen)
    );
    assert_eq!(
        f.sink
            .finish(&first, &Finish::Interrupted, &[note(&owner())]),
        Err(DurableError::NotOpen)
    );
    assert_eq!(
        stored(&f, "op-int").state,
        durable::OperationState::Accepted
    );
    // Same row ID (the operation index), a new open attempt: it finishes.
    let record = f
        .sink
        .finish(&retry, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(record.state, DurableState::Cancelled);
    // After an attempt was sent, an interruption is Unknown, never retryable.
    let sent = prepared_native(&f, "op-int2");
    f.sink.begin_external(&sent, &takeover("op-int2")).unwrap();
    let record = f
        .sink
        .finish(&sent, &Finish::Interrupted, &[note(&owner())])
        .unwrap();
    assert_eq!(record.state, DurableState::Unknown);
}

/// Each replacement finish commits one fact and one delivery. Missing
/// delivery authority cannot leave an unaddressed terminal in the journal.
#[test]
fn a_finish_with_its_entry_is_one_transaction_of_two_statements() {
    let f = fixture();
    for round in 0..3 {
        let accepted = accept(&f.sink, &format!("op-noted-{round}"));
        assert!(f.sink.finish(&accepted, &Finish::Cancelled, &[]).is_err());
        assert_eq!(
            stored(&f, &accepted.key.operation).state,
            durable::OperationState::Accepted
        );
        let before = f.sink.spent();
        f.sink
            .finish(&accepted, &Finish::Cancelled, &[note(&owner())])
            .unwrap();
        let after = f.sink.spent();
        assert_eq!(after.data_statements() - before.data_statements(), 2);
        assert_eq!(after.control_statements - before.control_statements, 2);
        assert!(after.vm_steps > before.vm_steps);
    }
    assert_eq!(f.entries().len(), 3);
}

/// Reject an inconsistent journal address at admission, before any external
/// attempt. The denied original must be reusable with the correct binding.
#[test]
fn a_journal_append_to_a_missing_conversation_is_refused() {
    let f = fixture();
    let mut missing = record("op-fk", DIGEST);
    missing.conversation = "conv_missing".into();
    assert!(matches!(
        f.sink.accept(&missing),
        Err(DurableError::Refused)
    ));
    assert!(f.sink.stored(&missing.key).unwrap().is_none());
    assert!(f.entries().is_empty());
    let real = accept(&f.sink, "op-fk");
    f.sink
        .finish(&real, &Finish::Cancelled, &[note(&owner())])
        .unwrap();
    assert_eq!(f.entries().len(), 1);
}

#[path = "durable_effect_tests.rs"]
mod effects;

#[path = "durable_telephone_tests.rs"]
pub(super) mod telephone;

#[path = "durable_result_tests.rs"]
mod results;

#[path = "durable_journal_payload_tests.rs"]
mod payload;

#[path = "durable_admission_tests.rs"]
mod admission;

#[path = "durable_begin_tests.rs"]
pub(super) mod rolled_back_begin;

#[test]
fn committed_unknown_operation_wakes_the_store_observer_without_claiming_completion() {
    use connect_store::{OperationStateChange, StoreChange, StoreChangeSignal};
    struct Listener(std::sync::mpsc::Sender<OperationStateChange>);
    impl StoreChangeSignal for Listener {
        fn changed(&self, change: &StoreChange) {
            if let StoreChange::Operation(state) = change {
                self.0.send(state.clone()).unwrap();
            }
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let store =
        connect_store::Store::initialize(&directory.path().join("wake.sqlite"), Default::default())
            .unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let observer: Arc<dyn StoreChangeSignal> = Arc::new(Listener(sender));
    store.register_store_changes(&observer).unwrap();
    store.announce("owner", "mutation", "record", OperationState::Accepted, 1);
    assert!(receiver.try_recv().is_err());
    store.announce("owner", "mutation", "record", OperationState::Unknown, 4);
    let hint = receiver.try_recv().unwrap();
    assert_eq!(hint.owner_id, "owner");
    assert_eq!(hint.operation_id, "mutation");
    assert_eq!(hint.record_id, "record");
    assert_eq!(hint.state, "unknown");
    assert_eq!(hint.revision, 4);
    assert!(!hint.progress);
    assert!(!OperationState::Unknown.terminal());
    assert!(receiver.try_recv().is_err());
}
