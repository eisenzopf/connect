#![allow(clippy::unwrap_used)] // Integration assertions deliberately panic.
//! What a task's recall returns after a call, with the Session owner a server
//! installs. Today a recall reads the conversation's messages, the files and
//! the records saved for its reader. A call's own start and end are not among
//! them: the recall of a conversation that had a call lists its messages and
//! no call.

use connect_protocol::{messages::MessageDraft, tasks::*, Limits, Operation, Outcome};
use connect_store::{Scope, Store};
use std::sync::Arc;

#[path = "support/session_host.rs"]
mod session_host;

#[test]
fn a_task_recall_lists_the_messages_and_no_call() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::initialize(&directory.path().join("state.sqlite3"), Limits::default()).unwrap(),
    );
    let _host = session_host::SessionHost::start(&store);
    let owner = store.create_identity("owner").unwrap();
    let human = store.create_identity("human").unwrap();
    let expiry = chrono::Utc::now().timestamp() + 3600;
    let key = store.issue(&owner.id, Scope::operator(), expiry).unwrap();
    let Outcome::Conversation(conversation) = store
        .execute(
            &key.id,
            &Operation::Create {
                request_id: "create".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![human
                    .id
                    .clone()]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    let task = |name: &str| {
        let TaskOutcome::Record(task) = store
            .execute_task(
                &key.id,
                &TaskRequest::new(TaskCommand::Create {
                    request_id: name.into(),
                    definition: TaskDefinition {
                        conversation_id: conversation.id.clone(),
                        scope: TaskScope {
                            sms_enrollments: Vec::new(),
                            operations: vec![TaskPermission::Send, TaskPermission::History],
                            recipients: vec![human.id.clone()],
                        },
                        expires_at: expiry - 600,
                        initiating_event_id: None,
                    },
                }),
            )
            .unwrap()
        else {
            panic!("task")
        };
        task
    };
    let recall = |task: &TaskRecord| {
        let TaskOutcome::Recall {
            sources, omitted, ..
        } = store
            .execute_task(
                &key.id,
                &TaskRequest::new(TaskCommand::Recall {
                    task_id: task.id.clone(),
                    after: None,
                    limit: 100,
                }),
            )
            .unwrap()
        else {
            panic!("recall")
        };
        assert_eq!(omitted, 0);
        sources
    };
    let say = |name: &str, text: &str| {
        store
            .execute(
                &key.id,
                &Operation::Send {
                    request_id: name.into(),
                    conversation_id: conversation.id.clone(),
                    message: MessageDraft::text_all(text),
                },
            )
            .unwrap();
    };
    // The task exists before the call, so the call is made within its scope.
    let before = task("task-before");
    say("before", "before the call");
    let Outcome::Session(session) = store
        .execute(
            &key.id,
            &Operation::SessionInvite {
                request_id: "invite".into(),
                conversation_id: conversation.id.clone(),
                participant_id: human.id.clone(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("session")
    };
    let Outcome::Session(ended) = store
        .execute(
            &key.id,
            &Operation::SessionCancel {
                request_id: "end".into(),
                conversation_id: conversation.id.clone(),
                session_id: session.id.clone(),
            },
        )
        .unwrap()
    else {
        panic!("the ended call")
    };
    assert_eq!(ended.state, "cancelled");
    say("after", "after the call");
    // A task made after the call reads the same conversation.
    let after = task("task-after");
    for task in [&before, &after] {
        let sources = recall(task);
        // The recall works and is in order: both messages, around the call.
        assert_eq!(
            sources
                .iter()
                .map(|source| (source.kind.as_str(), source.body.as_deref()))
                .collect::<Vec<_>>(),
            [
                ("message", Some("before the call")),
                ("message", Some("after the call"))
            ]
        );
        // Nothing of the call: no entry is the call, names it or carries it.
        for source in &sources {
            assert_ne!(source.source_id, session.id);
            assert!(!serde_json::to_string(source).unwrap().contains(&session.id));
        }
    }
}
