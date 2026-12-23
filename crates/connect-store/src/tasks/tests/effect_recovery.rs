use super::{effect_helpers::*, fixture::Fixture};
use crate::{Limits, Store};
use connect_protocol::tasks::*;

#[test]
fn failure_after_ordinary_mutation_rolls_back_effect_receipt_message_and_state() {
    let f = Fixture::new();
    let task = f.task();
    f.store.connection().unwrap().execute_batch("CREATE TRIGGER reject_effect BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=32 BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let a = send(&f, &task, "retry", "only once", false);
    assert_eq!(f.run(&a).unwrap_err().code, "storage-unavailable");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(count(&f, "messages"), 0);
    assert_eq!(count(&f, "task_effects"), 0);
    assert_eq!(task_state(&f, &task.id), TaskState::Ready);
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_effect")
        .unwrap();
    f.run(&a).unwrap();
    assert_eq!(count(&f, "messages"), 1);
    assert_eq!(count(&f, "task_effects"), 1);
}
#[test]
fn competing_database_connections_commit_one_effect_and_one_message() {
    let f = Fixture::new();
    let task = f.task();
    let request = send(&f, &task, "concurrent", "one", false);
    let start = std::sync::Arc::new(std::sync::Barrier::new(8));
    let workers: Vec<_> = (0..8)
        .map(|_| {
            let store = Store::open_owned_for_test(f.store.path(), Limits::default()).unwrap();
            let start = start.clone();
            let key = f.key.id.clone();
            let request = request.clone();
            std::thread::spawn(move || {
                start.wait();
                store.execute_task(&key, &request)
            })
        })
        .collect();
    let results: Vec<_> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap().unwrap())
        .collect();
    assert!(results.iter().all(|result| result == &results[0]));
    assert_eq!(count(&f, "messages"), 1);
    assert_eq!(count(&f, "task_effects"), 1);
    assert_eq!(count(&f, "operation_control_receipts"), 2);
}
#[test]
fn completed_task_replays_known_effect_but_cannot_begin_another() {
    let f = Fixture::new();
    let task = f.task();
    let a = send(&f, &task, "original", "work", false);
    let saved = f.run(&a).unwrap();
    let task = Fixture::record(
        f.run(&TaskRequest::new(TaskCommand::Get { task_id: task.id }))
            .unwrap(),
    );
    f.run(&Fixture::transition(&task, "finish", TaskState::Completed))
        .unwrap();
    assert_eq!(f.run(&a).unwrap(), saved);
    assert_eq!(
        f.run(&send(&f, &task, "new", "new work", false))
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(count(&f, "messages"), 1);
}

#[test]
fn installed_effect_has_one_private_original_and_retains_its_inbox_order_on_reopen() {
    let f = Fixture::new();
    let writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let task = f.task();
    let invoke = send(&f, &task, "one-step", "accepted exactly once", false);
    let outcome = f.run(&invoke).unwrap();
    assert_eq!(f.run(&invoke).unwrap(), outcome);
    assert_eq!(
        f.run(&send(&f, &task, "one-step", "different", false))
            .unwrap_err()
            .code,
        "request-conflict"
    );
    assert_eq!(
        f.store.audit_message_bytes(),
        (0, "accepted exactly once".len() as u64)
    );
    for table in [
        "tasks",
        "task_events",
        "task_effects",
        "task_effect_authority",
        "task_effect_links",
    ] {
        assert_eq!(retired_count(&f, table), 0);
    }
    let rows =
        connect_durable::session_journal::application_recovery(&f.store.connection().unwrap(), 0)
            .unwrap();
    let mut effects = rows.into_iter().filter(|e| e.fact.subject_kind == 32);
    let row = effects.next().unwrap();
    assert!(effects.next().is_none() && row.fact.deliveries.is_empty());
    Store::check_task_effect_entry(&row).unwrap();
    let mut altered = row.clone();
    let mut body: serde_json::Value = serde_json::from_slice(&altered.fact.body).unwrap();
    body["decision"]["events"][1]["state"] = "prepared".into();
    altered.fact.body = serde_json::to_vec(&body).unwrap();
    assert!(Store::check_task_effect_entry(&altered).is_err());
    let mut crossed = row.clone();
    let mut body: serde_json::Value = serde_json::from_slice(&crossed.fact.body).unwrap();
    body["decision"]["original"]["credential_id"] = "different".into();
    crossed.fact.body = serde_json::to_vec(&body).unwrap();
    {
        let owner = f.store.require_runtime_owner().unwrap();
        let binding = owner.session_writer.get().unwrap();
        let c = f.store.connection().unwrap();
        let index = crate::tasks::EffectIndex::default();
        assert!(index.fold(&c, &writer, crossed, &binding.work).is_err());
        assert!(binding
            .effects
            .fold(&c, &writer, row, &binding.work)
            .is_err());
    }
    let inbox = super::replies::inbox(&task, None);
    let snapshot = f.run(&inbox).unwrap();
    let TaskOutcome::Inbox { events, .. } = &snapshot else {
        panic!("expected task inbox")
    };
    assert!(events.windows(2).all(|w| w[0].sequence < w[1].sequence));
    assert!(matches!(
        events.get(1).map(|e| &e.data),
        Some(TaskEventData::State {
            state: TaskState::Running,
            revision: 1,
            ..
        })
    ));
    let steps: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.data {
            TaskEventData::Effect(v) => {
                assert!(v.outcome.is_none());
                Some(v.state)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        steps,
        [
            EffectState::Prepared,
            EffectState::Dispatched,
            EffectState::Succeeded
        ]
    );
    let database = f.store.path().to_owned();
    drop(writer);
    drop(f.store);
    let store = Store::open_owned_for_test(&database, Default::default()).unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    assert_eq!(store.execute_task(&f.key.id, &invoke).unwrap(), outcome);
    assert_eq!(store.execute_task(&f.key.id, &inbox).unwrap(), snapshot);
}

#[test]
fn delegated_upload_commits_charged_progress_and_receipt_together_without_content_in_the_journal() {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use connect_protocol::{Operation, Outcome};
    use sha2::{Digest, Sha256};
    let f = Fixture::new();
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let mut create = f.create();
    let TaskCommand::Create { definition, .. } = &mut create.command else {
        unreachable!()
    };
    definition.scope.operations.extend([
        TaskPermission::ArtifactBegin,
        TaskPermission::ArtifactAppend,
    ]);
    let task = Fixture::record(f.run(&create).unwrap());
    let invoke = |id: &str, operation| {
        TaskRequest::new(TaskCommand::Invoke {
            task_id: task.id.clone(),
            step_id: id.into(),
            request_id: id.into(),
            operation: Box::new(operation),
            reply_to: None,
            wait_for_reply: false,
        })
    };
    let bytes = b"only the upload generation can hold these bytes";
    let begin = invoke(
        "start",
        Operation::ArtifactBegin {
            to: connect_protocol::messages::MessageAudience::all(),
            request_id: "start".into(),
            conversation_id: f.cid.clone(),
            name: "bounded.bin".into(),
            media_type: "application/octet-stream".into(),
            size: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            expires_at: None,
        },
    );
    let TaskOutcome::Tool(TaskToolResult::Completed { outcome, .. }) = f.run(&begin).unwrap()
    else {
        panic!("begin")
    };
    let Outcome::Artifact(artifact) = *outcome else {
        panic!("artifact")
    };
    let payload = STANDARD.encode(bytes);
    let append = invoke(
        "range",
        Operation::ArtifactAppend {
            request_id: "range".into(),
            conversation_id: f.cid.clone(),
            artifact_id: artifact.id,
            offset: 0,
            data: payload.clone(),
        },
    );
    let accepted = f.run(&append).unwrap();
    assert_eq!(f.run(&append).unwrap(), accepted);
    let c = f.store.connection().unwrap();
    let paired:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM durable_journal_facts a JOIN durable_journal_facts b
        ON b.seq=a.seq+1 AND b.actor_k=a.actor_k AND b.tenant_k=a.tenant_k AND b.subject_k=a.subject_k
        WHERE a.subject_kind=24 AND b.subject_kind=32 AND b.revision=1)",[],|r|r.get(0)).unwrap();
    assert!(paired);
    let leaked:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM durable_journal_facts WHERE instr(body,?1)>0 OR instr(body,?2)>0)",
        rusqlite::params![&bytes[..],payload.as_bytes()],|r|r.get(0)).unwrap();
    assert!(!leaked);
}

#[test]
fn installed_grant_revocation_denies_a_matching_invocation_without_another_effect() {
    let f = Fixture::new();
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let task = f.task();
    let handle = handle(&f, &task);
    let invoke = send(&f, &task, "delegated", "once", false);
    let original = f.store.execute_task_invocation(&handle, &invoke).unwrap();
    assert_eq!(
        f.store.execute_task_invocation(&handle, &invoke).unwrap(),
        original
    );
    f.store
        .revoke_task_grant(&f.key.id, handle.grant_id())
        .unwrap();
    assert_eq!(
        f.store
            .execute_task_invocation(&handle, &invoke)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let c = f.store.connection().unwrap();
    let index = crate::tasks::effect_journal::installed(&c).unwrap();
    assert_eq!(index.count().unwrap(), 1);
    assert!(index.dispatched(&task.id, "step").unwrap());
}

#[test]
fn one_question_owns_both_running_and_waiting_around_its_effect() {
    let f = Fixture::new();
    let writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let task = f.task();
    let request = send(&f, &task, "ask", "Review the document", true);
    let result = f.run(&request).unwrap();
    assert!(matches!(
        &result,
        TaskOutcome::Tool(TaskToolResult::Pending { .. })
    ));
    let get = super::grants::get(&task);
    let waiting = Fixture::record(f.run(&get).unwrap());
    assert_eq!((waiting.state, waiting.revision), (TaskState::Waiting, 2));
    let inbox = super::replies::inbox(&task, None);
    let snapshot = f.run(&inbox).unwrap();
    let TaskOutcome::Inbox { events, .. } = &snapshot else {
        panic!("inbox")
    };
    assert_eq!(events.len(), 6);
    assert!(matches!(
        events[1].data,
        TaskEventData::State {
            state: TaskState::Running,
            revision: 1,
            ..
        }
    ));
    assert!(matches!(events[4].data, TaskEventData::Effect(_)));
    assert!(matches!(
        events[5].data,
        TaskEventData::State {
            state: TaskState::Waiting,
            revision: 2,
            ..
        }
    ));
    let mut row =
        connect_durable::session_journal::application_recovery(&f.store.connection().unwrap(), 0)
            .unwrap()
            .into_iter()
            .find(|e| e.fact.subject_kind == 32)
            .unwrap();
    let mut body: serde_json::Value = serde_json::from_slice(&row.fact.body).unwrap();
    let lifecycle = body["decision"]["lifecycle"].as_array_mut().unwrap();
    assert_eq!(lifecycle.len(), 2);
    lifecycle.reverse();
    row.fact.body = serde_json::to_vec(&body).unwrap();
    assert!(Store::check_task_effect_entry(&row).is_err());
    let database = f.store.path().to_owned();
    drop(writer);
    drop(f.store);
    let store = Store::open_owned_for_test(&database, Default::default()).unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    assert_eq!(store.execute_task(&f.key.id, &request).unwrap(), result);
    assert_eq!(
        Fixture::record(store.execute_task(&f.key.id, &get).unwrap()),
        waiting
    );
    assert_eq!(store.execute_task(&f.key.id, &inbox).unwrap(), snapshot);
}
