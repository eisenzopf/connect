//! `sdk::Client::task` against the real server: one request, no discovery first.
use super::*;
use connect_client::tasks::{
    TaskCommand, TaskDefinition, TaskOutcome, TaskPermission, TaskScope, TaskState,
};

fn create(
    id: &str,
    room: &sdk::Conversation,
    recipient: &sdk::IdentityId,
    until: i64,
) -> TaskCommand {
    TaskCommand::Create {
        request_id: id.into(),
        definition: TaskDefinition {
            conversation_id: room.id().as_str().into(),
            scope: TaskScope {
                operations: vec![TaskPermission::History],
                recipients: vec![recipient.as_str().into()],
                sms_enrollments: vec![],
            },
            expires_at: until,
            initiating_event_id: None,
        },
    }
}
fn record(outcome: TaskOutcome) -> connect_client::tasks::TaskRecord {
    match outcome {
        TaskOutcome::Record(record) => *record,
        other => panic!("expected a task record, got {other:?}"),
    }
}

pub async fn run(f: &Fixture) {
    let reviews = f.trusted().await;
    let operator = f.client("operator").await;
    let room = f.room(&reviews, "tasks-room").await;
    let (me, peer) = (f.identity("reviews"), f.identity("agent"));
    let until = now() + 600;

    // task.command: the very first call is the command itself
    let task = record(
        reviews
            .task(create("task-create", &room, &peer, until), wait())
            .await
            .unwrap(),
    );
    assert_eq!(
        (
            task.owner_id.as_str(),
            task.conversation_id.as_str(),
            task.state,
            task.expires_at
        ),
        (me.as_str(), room.id().as_str(), TaskState::Ready, until)
    );
    assert_eq!(
        record(
            reviews
                .task(create("task-create", &room, &peer, until), wait())
                .await
                .unwrap()
        ),
        task,
        "an exact repeat answers the same task"
    );
    refused(
        reviews
            .task(create("task-create", &room, &peer, until + 1), wait())
            .await,
        CONFLICT,
    );
    let fetched = record(
        reviews
            .task(
                TaskCommand::Get {
                    task_id: task.id.clone(),
                },
                wait(),
            )
            .await
            .unwrap(),
    );
    assert_eq!(fetched, task);
    let cancelled = record(
        reviews
            .task(
                TaskCommand::Cancel {
                    request_id: "task-cancel".into(),
                    task_id: task.id.clone(),
                    reason: Some("done".into()),
                },
                wait(),
            )
            .await
            .unwrap(),
    );
    assert_eq!(
        (cancelled.id.as_str(), cancelled.state),
        (task.id.as_str(), TaskState::Cancelled)
    );

    // Without the right: somebody outside the Conversation.
    refused(
        operator
            .task(create("task-outside", &room, &peer, until), wait())
            .await,
        FORBIDDEN,
    );
    refused(
        operator
            .task(
                TaskCommand::Get {
                    task_id: task.id.clone(),
                },
                wait(),
            )
            .await,
        FORBIDDEN_READ,
    );
    // Wrong input: a task that has already expired.
    refused(
        reviews
            .task(create("task-wrong", &room, &peer, 1), wait())
            .await,
        INVALID,
    );

    let bare = f.client_without_application("reviews").await;
    unsent(
        bare.task(
            TaskCommand::Get {
                task_id: task.id.clone(),
            },
            wait(),
        )
        .await,
        ErrorKind::Unsupported,
        false,
    );
    unsent(
        bare.task(create("bare-task", &room, &peer, until), wait())
            .await,
        ErrorKind::Unsupported,
        true,
    );
    for client in [bare, operator, reviews] {
        client.close(wait()).await.unwrap();
    }
}
