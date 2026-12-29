use super::{
    effect_helpers::{message, reply_events, send, task_state},
    fixture::Fixture,
    replies::{setup, task},
};
use crate::Scope;
use connect_protocol::tasks::*;

/// Ask through the task itself, so its journaled effect owns the question.
fn question(f: &Fixture, task: &TaskRecord, id: &str) -> String {
    message(
        &f.run(&send(f, task, id, &format!("question {id}"), false))
            .unwrap(),
    )
}
fn reply(f: &Fixture, question: &str, id: &str) -> TaskRequest {
    TaskRequest::new(TaskCommand::Reply {
        request_id: id.into(),
        conversation_id: f.cid.clone(),
        reply_to: question.into(),
        body: format!("answer {id}"),
    })
}

#[test]
fn sender_send_authority_answers_the_exact_task_without_owner_credentials() {
    let (f, key, human) = setup();
    let one = task(&f, &human, "one");
    let two = task(&f, &human, "two");
    let a = question(&f, &one, "a");
    let b = question(&f, &two, "b");
    let request = reply(&f, &b, "answer");
    let accepted = f.store.execute_task(&key.id, &request).unwrap();
    assert!(
        matches!(&accepted,TaskOutcome::ReplyAccepted {reply,..} if reply.task_id.as_ref()==Some(&two.id) && reply.reply_to.as_ref()==Some(&b) && reply.assigned_by.is_none())
    );
    assert_eq!(f.store.execute_task(&key.id, &request).unwrap(), accepted);
    let inspect = TaskRequest::new(TaskCommand::Get {
        task_id: two.id.clone(),
    });
    assert_eq!(
        f.store.execute_task(&key.id, &inspect).unwrap_err().code,
        "forbidden"
    );
    let TaskOutcome::Inbox { events, .. } = f.run(&super::replies::inbox(&one, None)).unwrap()
    else {
        panic!("inbox")
    };
    assert!(!events
        .iter()
        .any(|e| matches!(e.data, TaskEventData::Reply(_))));
    let TaskOutcome::Inbox { events, .. } = f.run(&super::replies::inbox(&two, None)).unwrap()
    else {
        panic!("inbox")
    };
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(&e.data,TaskEventData::Reply(r) if r.reply_to.as_ref()==Some(&b)))
            .count(),
        1
    );
    assert!(f
        .store
        .execute_task(&key.id, &reply(&f, &a, "second-task"))
        .is_ok());
}

#[test]
fn unknown_wrong_conversation_undelivered_and_ambiguous_questions_do_not_mutate() {
    let (f, key, human) = setup();
    let one = task(&f, &human, "one");
    let a = question(&f, &one, "a");
    let before = crate::Store::inspect_snapshot(&f._dir.path().join("state.sqlite3")).unwrap();
    assert_eq!(
        f.store
            .execute_task(&key.id, &reply(&f, "unknown", "unknown"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    let mut wrong = reply(&f, &a, "wrong");
    let TaskCommand::Reply {
        conversation_id, ..
    } = &mut wrong.command
    else {
        panic!("reply")
    };
    *conversation_id = "other".into();
    assert_eq!(
        f.store.execute_task(&key.id, &wrong).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        crate::Store::inspect_snapshot(&f._dir.path().join("state.sqlite3")).unwrap(),
        before
    );
    // Undelivered: somebody who joined after the question was sent never
    // received it, so their answer cannot be bound to it.
    let late = f.store.create_identity("late").unwrap().id;
    let late_key = f
        .store
        .issue(
            &late,
            Scope::messaging(vec![f.owner.clone(), human.clone()]),
            f.now + 3_600,
        )
        .unwrap();
    let expected_revision = f
        .store
        .membership_snapshot(&f.key.id, &f.cid)
        .unwrap()
        .revision;
    f.store
        .execute_membership(
            &f.key.id,
            connect_protocol::membership::MembershipRequest {
                operation_id: "add-late".into(),
                conversation_id: f.cid.clone(),
                expected_revision,
                change: connect_protocol::membership::MembershipAction::Add {
                    identity_id: late,
                    kind: connect_protocol::provisioning::IdentityKind::Human,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    // The late member may write here: an ordinary message is accepted. Only
    // the answer to a question that never reached them is refused.
    super::replies::incoming(&f, &late_key, "late-plain");
    assert_eq!(
        f.store
            .execute_task(&late_key.id, &reply(&f, &a, "undelivered"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    // The earlier "ambiguous" case copied one effect row to a second task in
    // a table that is no longer kept. A message now belongs to the one effect
    // that sent it, so that state cannot exist.
    let _ = human;
}

#[test]
fn a_terminal_or_revoked_task_retains_new_reply_unassigned_without_reopening() {
    for revoke in [false, true] {
        let (f, key, human) = setup();
        let task = task(&f, &human, "task");
        let question = question(&f, &task, "question");
        if revoke {
            f.store
                .revoke(&f.store.authenticate(&f.key.token).unwrap(), &f.key.id)
                .unwrap();
        } else {
            f.run(&TaskRequest::new(TaskCommand::Cancel {
                request_id: "cancel".into(),
                task_id: task.id.clone(),
                reason: None,
            }))
            .unwrap();
        }
        let before = task_state(&f, &task.id);
        // Asking the question started the task; neither ending reopens it.
        assert_eq!(
            before,
            if revoke {
                TaskState::Running
            } else {
                TaskState::Cancelled
            }
        );
        let outcome = f
            .store
            .execute_task(&key.id, &reply(&f, &question, "late"))
            .unwrap();
        assert!(
            matches!(outcome,TaskOutcome::ReplyAccepted {reply,..} if reply.task_id.is_none() && reply.reply_to.as_ref()==Some(&question))
        );
        assert_eq!(task_state(&f, &task.id), before);
        assert_eq!(reply_events(&f, &task.id), Vec::new());
    }
}

#[test]
fn receipt_failure_rolls_back_message_reply_and_task_transition_then_retry_is_safe() {
    let (f, key, human) = setup();
    let task = task(&f, &human, "task");
    let question = question(&f, &task, "question");
    let running = Fixture::record(
        f.run(&TaskRequest::new(TaskCommand::Get {
            task_id: task.id.clone(),
        }))
        .unwrap(),
    );
    assert_eq!(running.state, TaskState::Running);
    f.run(&Fixture::transition(&running, "wait", TaskState::Waiting))
        .unwrap();
    let request = reply(&f, &question, "answer");
    f.store.connection().unwrap().execute_batch("CREATE TRIGGER fail_reply BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=21 BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    let before = crate::Store::inspect_snapshot(&f._dir.path().join("state.sqlite3")).unwrap();
    assert_eq!(
        f.store.execute_task(&key.id, &request).unwrap_err().code,
        "storage-unavailable"
    );
    assert_eq!(
        crate::Store::inspect_snapshot(&f._dir.path().join("state.sqlite3")).unwrap(),
        before
    );
    assert_eq!(task_state(&f, &task.id), TaskState::Waiting);
    assert_eq!(reply_events(&f, &task.id), Vec::new());
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_reply;")
        .unwrap();
    let accepted = f.store.execute_task(&key.id, &request).unwrap();
    assert_eq!(f.store.execute_task(&key.id, &request).unwrap(), accepted);
    let current = Fixture::record(
        f.run(&TaskRequest::new(TaskCommand::Get { task_id: task.id }))
            .unwrap(),
    );
    assert_eq!(current.state, TaskState::Ready);
    assert_eq!(reply_events(&f, &current.id).len(), 1);
}
