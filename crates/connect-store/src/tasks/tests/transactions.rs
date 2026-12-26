use super::fixture::Fixture;
use crate::{Scope, Store};
use connect_protocol::{tasks::*, Limits, Operation, Outcome};

#[test]
fn receipt_failure_rolls_back_task_and_journal_and_same_intent_can_retry() {
    let f = Fixture::new();
    f.store.connection().unwrap().execute_batch("CREATE TRIGGER reject_receipt BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=25 BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    assert_eq!(f.run(&f.create()).unwrap_err().code, "storage-unavailable");
    {
        let c = f.store.connection().unwrap();
        assert_eq!(super::super::journal::counts(&c, f.now).unwrap(), (0, 0));
        assert_eq!(
            c.query_row::<u64, _, _>(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=25",
                [],
                |r| r.get(0)
            )
            .unwrap(),
            0
        );
        for table in ["tasks", "task_events", "task_requests"] {
            let count: u64 = c
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(count, 0);
        }
    }
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_receipt")
        .unwrap();
    f.task();
}

#[test]
fn concurrent_process_handles_serialize_revision_updates() {
    let f = Fixture::new();
    let task = f.task();
    let first = Store::open_owned_for_test(f.store.path(), Limits::default()).unwrap();
    let second = Store::open_owned_for_test(f.store.path(), Limits::default()).unwrap();
    let a = Fixture::transition(&task, "worker-a", TaskState::Running);
    let b = Fixture::transition(&task, "worker-b", TaskState::Running);
    let key = f.key.id.clone();
    let now = f.now;
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let start = barrier.clone();
    let second_key = key.clone();
    let worker = std::thread::spawn(move || {
        start.wait();
        first.execute_task_at(&key, &a, now)
    });
    barrier.wait();
    let result = second.execute_task_at(&second_key, &b, now);
    let other = worker.join().unwrap();
    assert_ne!(result.is_ok(), other.is_ok());
    let error = result.err().or_else(|| other.err()).unwrap();
    assert_eq!(error.code, "task-state-conflict");
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row::<u64, _, _>(
            "SELECT COUNT(*) FROM durable_journal_facts WHERE subject_kind=25",
            [],
            |r| r.get(0)
        )
        .unwrap(),
        2
    );
}

#[test]
fn task_events_and_receipts_share_existing_installation_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let limits = Limits {
        // Conversation + task admission + its protected terminal record.
        journal_events: 3,
        operation_receipts: 3,
        ..Limits::default()
    };
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), limits).unwrap();
    let owner = store.create_identity("owner").unwrap();
    let now = crate::now();
    let key = store
        .issue(&owner.id, Scope::operator(), now + 600)
        .unwrap();
    let cid = match store
        .execute(
            &key.id,
            &Operation::Create {
                request_id: "conversation".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![]),
            },
        )
        .unwrap()
    {
        Outcome::Conversation(c) => c.id,
        _ => panic!("conversation"),
    };
    let task = TaskRequest::new(TaskCommand::Create {
        request_id: "task".into(),
        definition: TaskDefinition {
            conversation_id: cid.clone(),
            scope: TaskScope {
                sms_enrollments: Vec::new(),
                operations: vec![TaskPermission::Send],
                recipients: vec![owner.id],
            },
            expires_at: now + 300,
            initiating_event_id: None,
        },
    });
    store.execute_task(&key.id, &task).unwrap();
    let send = Operation::Send {
        request_id: "send".into(),
        conversation_id: cid,
        message: connect_protocol::messages::MessageDraft::text_all(
            "Would exceed the shared bound",
        ),
    };
    assert_eq!(
        store.execute(&key.id, &send).unwrap_err().code,
        "capacity-exceeded"
    );
    let record = Fixture::record(store.execute_task(&key.id, &task).unwrap());
    assert_eq!(
        store
            .execute_task(
                &key.id,
                &Fixture::transition(&record, "run", TaskState::Running)
            )
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    let current = Fixture::record(
        store
            .execute_task(
                &key.id,
                &TaskRequest::new(TaskCommand::Get {
                    task_id: record.id.clone(),
                }),
            )
            .unwrap(),
    );
    assert_eq!(current.revision, 0);
    assert_eq!(current, record);
}

#[test]
fn active_and_retained_task_admission_have_distinct_hard_bounds() {
    let f = Fixture::new();
    let task = f.task();
    let index = super::super::journal::installed(&f.store.connection().unwrap()).unwrap();
    index.populate_capacity(&task, &f.key.id, MAX_RETAINED_TASKS, MAX_ACTIVE_TASKS);
    let mut request = f.create();
    let TaskCommand::Create { request_id, .. } = &mut request.command else {
        panic!("create")
    };
    *request_id = "another".into();
    assert_eq!(f.run(&request).unwrap_err().code, "capacity-exceeded");
    // Free active capacity while retained metadata remains full.
    index.populate_capacity(&task, &f.key.id, MAX_RETAINED_TASKS, MAX_ACTIVE_TASKS - 1);
    assert_eq!(f.run(&request).unwrap_err().code, "capacity-exceeded");
    // Free one retained slot while keeping the active bound full.
    index.populate_capacity(&task, &f.key.id, MAX_RETAINED_TASKS - 1, MAX_ACTIVE_TASKS);
    assert_eq!(f.run(&request).unwrap_err().code, "capacity-exceeded");
    // Both limits have capacity for one more task.
    index.populate_capacity(
        &task,
        &f.key.id,
        MAX_RETAINED_TASKS - 1,
        MAX_ACTIVE_TASKS - 1,
    );
    assert!(f.run(&request).is_ok());
}

#[test]
fn mounted_task_misses_never_read_an_ordinary_parent_or_receipt() {
    let f = Fixture::new();
    let task = f.task();
    let actor = f.store.authenticate(&f.key.token).unwrap();
    let c = f.store.connection().unwrap();
    thread_local! { static READS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    let mut c = c;
    c.trace(Some(|sql| {
        let sql = sql.to_ascii_lowercase();
        if sql.contains("from tasks") || sql.contains("from task_requests") {
            READS.set(READS.get() + 1);
        }
    }));
    READS.set(0);
    let current = super::super::storage::load(&c, &task.id).unwrap();
    assert_eq!(current.record, task);
    assert!(matches!(super::super::storage::load(&c,"missing"), Err(e) if e.code=="forbidden"));
    assert!(super::super::storage::saved(&c, &actor, "missing", "empty")
        .unwrap()
        .is_none());
    assert!(
        matches!(super::super::storage::saved(&c,&actor,"task-create","wrong"),Err(e) if e.code=="request-conflict")
    );
    c.trace(None);
    assert_eq!(READS.get(), 0);
}
