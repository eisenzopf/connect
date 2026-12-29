#![recursion_limit = "256"]
//! The three task sentences of gate 4 on today's server: the installed
//! `connect` program, an installation made by its own `init`, the public
//! client crate.
//!
//! A4-01 "Task identity, owner, conversation, scope, expiry and lifecycle
//! survive restart; ending a session does not end a task or its conversation."
//! A4-03 "Bound replies reach only the intended task; duplicates and
//! reordering preserve history. Unbound/ambiguous messages remain inspectable
//! and unassigned until authorized explicit assignment."
//! A4-05 "Retrieve an authorized old fact outside the initial 32 KiB
//! projection, with source/provenance/cursor. No other-conversation leakage;
//! retention and revoked access remain explicit."
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::CanonicalClient,
    conversations::CreateRequest,
    session_control::{Action, Request},
    ClientError, MessageDraft,
};
use connect_protocol::{tasks::*, Operation, Outcome};
use serde_json::json;

#[path = "support/installed_program.rs"]
mod installed_program;
use installed_program::Installed;

async fn try_task(
    client: &mut ApplicationClient,
    command: TaskCommand,
) -> Result<TaskOutcome, String> {
    let operation = Operation::Task {
        request: Box::new(TaskRequest::new(command)),
    };
    match client.execute(operation.try_into().unwrap()).await {
        Ok(Outcome::Task(value)) => Ok(*value),
        Ok(_) => Err("not a task result".into()),
        Err(ClientError::Application(error)) => Err(error.code),
        Err(error) => Err(format!("{error:?}")),
    }
}
async fn task(client: &mut ApplicationClient, command: TaskCommand) -> TaskOutcome {
    try_task(client, command.clone())
        .await
        .unwrap_or_else(|error| panic!("{command:?} refused: {error}"))
}

struct Desk {
    installed: Installed,
    /// The task owner's credential: an ordinary one plus task ownership.
    owner: ApplicationClientConfig,
    /// The other person's credential: an ordinary one plus the right to reply.
    peer: ApplicationClientConfig,
    owner_id: String,
    peer_id: String,
    /// One expiry for every task of a test, so that a repeated creation is
    /// the same request.
    expires_at: i64,
}

async fn desk() -> Desk {
    let installed = Installed::start().await;
    let owner_id = installed.signed("reviews").identity_id.clone();
    let peer_id = installed.signed("agent").identity_id.clone();
    let ordinary = connect_store::Scope {
        operations: installed_program::ORDINARY
            .iter()
            .map(|v| (*v).to_owned())
            .collect(),
        ..connect_store::Scope::collaboration(vec![])
    };
    let managing = connect_server::cli::credentials::with_task_management(ordinary.clone());
    let managing: Vec<&str> = managing.operations.iter().map(String::as_str).collect();
    let mut replying: Vec<&str> = ordinary.operations.iter().map(String::as_str).collect();
    replying.push("task_reply");
    let owner = installed
        .credential(&owner_id, "task-owner-key", &managing, &[&peer_id])
        .await;
    let peer = installed
        .credential(&peer_id, "task-peer-key", &replying, &[&owner_id])
        .await;
    Desk {
        installed,
        owner,
        peer,
        owner_id,
        peer_id,
        expires_at: chrono::Utc::now().timestamp() + 1800,
    }
}

impl Desk {
    async fn room(&self, id: &str) -> String {
        let mut signed = CanonicalClient::open(self.installed.signed("reviews"))
            .await
            .unwrap();
        let mut create = CreateRequest::persistent(vec![self.peer_id.clone()]);
        create.tenant_id = Some("tnt_default".into());
        let room = signed.create_conversation(id, create).await.unwrap().id;
        signed.close();
        room
    }
    async fn owner(&self, room: &str) -> ApplicationClient {
        let mut client = ApplicationClient::open(self.owner.clone()).await.unwrap();
        client
            .negotiate_tasks("connect:reviews@local", Some(room))
            .await
            .unwrap();
        client
    }
    async fn peer(&self, room: &str) -> ApplicationClient {
        let mut client = ApplicationClient::open(self.peer.clone()).await.unwrap();
        client
            .negotiate_tasks("connect:agent@local", Some(room))
            .await
            .unwrap();
        client
    }
    async fn create(
        &self,
        client: &mut ApplicationClient,
        room: &str,
        id: &str,
        operations: Vec<TaskPermission>,
    ) -> TaskRecord {
        let TaskOutcome::Record(record) = task(
            client,
            TaskCommand::Create {
                request_id: id.into(),
                definition: TaskDefinition {
                    conversation_id: room.into(),
                    scope: TaskScope {
                        operations,
                        recipients: vec![self.peer_id.clone()],
                        sms_enrollments: vec![],
                    },
                    expires_at: self.expires_at,
                    initiating_event_id: None,
                },
            },
        )
        .await
        else {
            panic!("record")
        };
        *record
    }
}

async fn get(client: &mut ApplicationClient, id: &str) -> TaskRecord {
    let TaskOutcome::Record(record) = task(client, TaskCommand::Get { task_id: id.into() }).await
    else {
        panic!("record")
    };
    *record
}

/// Ask a question for a task; the message's ID is returned.
async fn ask(client: &mut ApplicationClient, record: &TaskRecord, id: &str, body: &str) -> String {
    let command = TaskCommand::Invoke {
        request_id: id.into(),
        task_id: record.id.clone(),
        step_id: id.into(),
        operation: Box::new(Operation::Send {
            request_id: id.into(),
            conversation_id: record.conversation_id.clone(),
            message: MessageDraft::text_all(body),
        }),
        reply_to: None,
        wait_for_reply: true,
    };
    match task(client, command).await {
        TaskOutcome::Tool(TaskToolResult::Pending { .. }) => {}
        other => panic!("a question waits for its reply: {other:?}"),
    }
    question_id(client, record, body).await
}

/// The message ID of a question, read from the task's sources.
async fn question_id(client: &mut ApplicationClient, record: &TaskRecord, body: &str) -> String {
    let TaskOutcome::Recall { sources, .. } = task(
        client,
        TaskCommand::Recall {
            task_id: record.id.clone(),
            after: None,
            limit: 100,
        },
    )
    .await
    else {
        panic!("recall")
    };
    let source = sources
        .iter()
        .find(|source| source.body.as_deref() == Some(body))
        .unwrap_or_else(|| panic!("question among {sources:?}"));
    source.source_id.rsplit(':').next().unwrap().to_owned()
}

async fn replies(client: &mut ApplicationClient, record: &TaskRecord) -> Vec<TaskReply> {
    let TaskOutcome::Inbox { events, .. } = task(
        client,
        TaskCommand::Inbox {
            task_id: record.id.clone(),
            after: None,
            limit: 100,
            wait_ms: 0,
        },
    )
    .await
    else {
        panic!("inbox")
    };
    events
        .into_iter()
        .filter_map(|event| match event.data {
            TaskEventData::Reply(reply) => Some(reply),
            _ => None,
        })
        .collect()
}

async fn topology(signed: &mut CanonicalClient, room: &str, session: &str) -> u64 {
    let page = serde_json::to_value(
        signed
            .conversation_snapshot(room, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "session" && item["data"]["id"] == session)
        .and_then(|item| item["data"]["topology_revision"].as_u64())
        .unwrap_or_else(|| panic!("no session in {page}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_survives_a_restart_and_the_end_of_a_call() {
    let mut d = desk().await;
    let room = d.room("lasting-room").await;
    let mut owner = d.owner(&room).await;
    let created = d
        .create(
            &mut owner,
            &room,
            "lasting-task",
            vec![TaskPermission::Send, TaskPermission::Inbox],
        )
        .await;
    assert_eq!(created.owner_id, d.owner_id);
    assert_eq!(created.conversation_id, room);
    assert_eq!(created.state, TaskState::Ready);
    let TaskOutcome::Record(running) = task(
        &mut owner,
        TaskCommand::Transition {
            request_id: "lasting-running".into(),
            task_id: created.id.clone(),
            expected_revision: created.revision,
            state: TaskState::Running,
            reason: None,
        },
    )
    .await
    else {
        panic!("record")
    };
    assert_eq!(running.state, TaskState::Running);

    // A call in the task's conversation starts and ends.
    let mut caller = CanonicalClient::open(d.installed.signed("reviews"))
        .await
        .unwrap();
    let mut callee = CanonicalClient::open(d.installed.signed("agent"))
        .await
        .unwrap();
    let snapshot = serde_json::to_value(
        caller
            .conversation_snapshot(&room, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    let callee_participant = snapshot["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| {
            item["kind"] == "participant" && item["data"]["identity_id"] == d.peer_id.as_str()
        })
        .map(|item| item["data"]["participant_id"].as_str().unwrap().to_owned())
        .unwrap_or_else(|| panic!("participant in {snapshot}"));
    let media = json!({"audio":["g.711-mu"]});
    let command = |operation: &str, revision, action| Request {
        operation_id: operation.into(),
        conversation_id: room.clone(),
        session_id: "lasting-call".into(),
        by_participant: None,
        expected_revision: revision,
        action,
    };
    caller
        .session_command(command(
            "lasting-invite",
            None,
            Action::Invite {
                participants: vec![callee_participant],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: media.clone(),
            },
        ))
        .await
        .unwrap();
    let at = topology(&mut callee, &room, "lasting-call").await;
    callee
        .session_command(command(
            "lasting-accept",
            Some(at),
            Action::Accept {
                capabilities: media,
            },
        ))
        .await
        .unwrap();
    let at = topology(&mut caller, &room, "lasting-call").await;
    caller
        .session_command(command(
            "lasting-end",
            Some(at),
            Action::End {
                reason_code: 0,
                reason: "finished".into(),
            },
        ))
        .await
        .unwrap();
    let after_call = get(&mut owner, &created.id).await;
    assert_eq!(
        after_call, *running,
        "A4-01: ending a session does not end or change the task"
    );
    let open = caller
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|c| c.id == room)
        .unwrap();
    assert!(
        !open.closed,
        "A4-01: ending a session does not end the conversation"
    );
    caller.close();
    callee.close();

    d.installed.restart().await;
    let mut owner = d.owner(&room).await;
    let kept = get(&mut owner, &created.id).await;
    assert_eq!(
        (
            &kept.id,
            &kept.owner_id,
            &kept.conversation_id,
            &kept.scope,
            kept.expires_at
        ),
        (
            &created.id,
            &created.owner_id,
            &created.conversation_id,
            &created.scope,
            created.expires_at
        ),
        "A4-01: identity, owner, conversation, scope and expiry survive the restart"
    );
    assert_eq!(
        (kept.state, kept.revision),
        (running.state, running.revision),
        "A4-01: the lifecycle survives the restart"
    );
    // The same creation asked again is the same task, and its life goes on.
    let again = d
        .create(
            &mut owner,
            &room,
            "lasting-task",
            vec![TaskPermission::Send, TaskPermission::Inbox],
        )
        .await;
    assert_eq!(again.id, created.id);
    let TaskOutcome::Record(done) = task(
        &mut owner,
        TaskCommand::Transition {
            request_id: "lasting-done".into(),
            task_id: created.id.clone(),
            expected_revision: kept.revision,
            state: TaskState::Completed,
            reason: None,
        },
    )
    .await
    else {
        panic!("record")
    };
    assert_eq!(done.state, TaskState::Completed);
    d.installed.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_reaches_only_its_task_and_an_unbound_message_waits_for_assignment() {
    let mut d = desk().await;
    let room = d.room("two-tasks-room").await;
    let mut owner = d.owner(&room).await;
    let mut peer = d.peer(&room).await;
    let scope = vec![
        TaskPermission::Send,
        TaskPermission::Inbox,
        TaskPermission::History,
    ];
    let first = d
        .create(&mut owner, &room, "first-task", scope.clone())
        .await;
    let second = d.create(&mut owner, &room, "second-task", scope).await;
    let first_question = ask(
        &mut owner,
        &first,
        "first-question",
        "Is chapter one ready?",
    )
    .await;
    let second_question = ask(
        &mut owner,
        &second,
        "second-question",
        "Is chapter two ready?",
    )
    .await;
    assert_ne!(first_question, second_question);

    // The other person answers the SECOND question first (reordering), and
    // sends that answer twice (a duplicate).
    let answer = |id: &str, to: &str, body: &str| TaskCommand::Reply {
        request_id: id.into(),
        conversation_id: room.clone(),
        reply_to: to.into(),
        body: body.into(),
    };
    let TaskOutcome::ReplyAccepted {
        reply: to_second, ..
    } = task(
        &mut peer,
        answer("answer-second", &second_question, "Chapter two is ready."),
    )
    .await
    else {
        panic!("reply")
    };
    let TaskOutcome::ReplyAccepted {
        reply: repeated, ..
    } = task(
        &mut peer,
        answer("answer-second", &second_question, "Chapter two is ready."),
    )
    .await
    else {
        panic!("reply")
    };
    assert_eq!(
        repeated.event_id, to_second.event_id,
        "A4-03 duplicates: the same answer again is the same reply"
    );
    let TaskOutcome::ReplyAccepted {
        reply: to_first, ..
    } = task(
        &mut peer,
        answer("answer-first", &first_question, "Chapter one is not."),
    )
    .await
    else {
        panic!("reply")
    };
    let at_first = replies(&mut owner, &first).await;
    let at_second = replies(&mut owner, &second).await;
    assert_eq!(
        at_first.iter().map(|r| &r.event_id).collect::<Vec<_>>(),
        vec![&to_first.event_id],
        "A4-03: a bound reply reaches only the intended task"
    );
    assert_eq!(
        at_second.iter().map(|r| &r.event_id).collect::<Vec<_>>(),
        vec![&to_second.event_id],
        "A4-03: a bound reply reaches only the intended task, once"
    );
    assert_eq!(
        at_first[0].reply_to.as_deref(),
        Some(first_question.as_str())
    );
    assert_eq!(
        at_second[0].reply_to.as_deref(),
        Some(second_question.as_str())
    );

    // A message that names no question belongs to no task.
    let mut writer = CanonicalClient::open(d.installed.signed("agent"))
        .await
        .unwrap();
    writer
        .send_message(
            "loose-send",
            &room,
            "loose-message",
            MessageDraft::text_all("One more thing about the book."),
        )
        .await
        .unwrap();
    let history = writer
        .history(&room, serde_json::from_value(json!({"limit":100})).unwrap())
        .await
        .unwrap();
    writer.close();
    assert_eq!(
        history.messages.len(),
        5,
        "A4-03 duplicates and reordering preserve history: two questions, two answers, one more"
    );
    let TaskOutcome::Replies { items, .. } = task(
        &mut owner,
        TaskCommand::Replies {
            conversation_id: room.clone(),
            after: None,
            limit: 100,
        },
    )
    .await
    else {
        panic!("replies")
    };
    let loose: Vec<&TaskReply> = items.iter().filter(|r| r.task_id.is_none()).collect();
    assert_eq!(
        loose.len(),
        1,
        "A4-03: an unbound message remains inspectable and unassigned: {items:?}"
    );
    assert_eq!(replies(&mut owner, &first).await.len(), 1);
    assert_eq!(replies(&mut owner, &second).await.len(), 1);
    // Somebody without the right cannot assign it; the owner can, explicitly.
    let assign = TaskCommand::AssignReply {
        request_id: "assign-loose".into(),
        task_id: first.id.clone(),
        event_id: loose[0].event_id.clone(),
        reply_to: None,
    };
    assert!(
        try_task(&mut peer, assign.clone()).await.is_err(),
        "A4-03: only an authorized explicit assignment binds it"
    );
    assert_eq!(replies(&mut owner, &first).await.len(), 1);
    task(&mut owner, assign).await;
    let now_first = replies(&mut owner, &first).await;
    assert_eq!(
        now_first.len(),
        2,
        "A4-03: assigned explicitly to the first task"
    );
    assert!(now_first.iter().any(|r| r.event_id == loose[0].event_id
        && r.assigned_by.as_deref() == Some(d.owner_id.as_str())));
    assert_eq!(replies(&mut owner, &second).await.len(), 1);
    d.installed.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_fact_beyond_the_first_page_is_recalled_with_its_source_and_nothing_leaks() {
    const FACT: &str = "The launch date agreed in March is the ninth of June.";
    const ELSEWHERE: &str = "The other book's price is forty-one.";
    let mut d = desk().await;
    let room = d.room("recall-room").await;
    let other = d.room("other-room").await;
    let mut writer = CanonicalClient::open(d.installed.signed("agent"))
        .await
        .unwrap();
    writer
        .send_message(
            "elsewhere",
            &other,
            "elsewhere-1",
            MessageDraft::text_all(ELSEWHERE),
        )
        .await
        .unwrap();
    // The newest 40 KiB of the conversation do not hold the fact: it is old.
    writer
        .send_message("fact", &room, "fact-1", MessageDraft::text_all(FACT))
        .await
        .unwrap();
    let filler = "later talk about other things. ".repeat(128);
    assert!(filler.len() > 3900);
    for index in 0..12 {
        writer
            .send_message(
                &format!("later-{index}"),
                &room,
                &format!("later-{index}"),
                MessageDraft::text_all(format!("{index} {filler}")),
            )
            .await
            .unwrap();
    }
    writer.close();
    let mut owner = d.owner(&room).await;
    let reading = d
        .create(
            &mut owner,
            &room,
            "recall-task",
            vec![TaskPermission::Inbox, TaskPermission::History],
        )
        .await;
    let blind = d
        .create(&mut owner, &room, "blind-task", vec![TaskPermission::Inbox])
        .await;

    let (mut pages, mut after, mut found) = (0, None::<String>, None::<TaskSource>);
    let mut bodies = Vec::new();
    loop {
        let TaskOutcome::Recall {
            sources,
            next,
            omitted,
        } = task(
            &mut owner,
            TaskCommand::Recall {
                task_id: reading.id.clone(),
                after: after.clone(),
                limit: 100,
            },
        )
        .await
        else {
            panic!("recall")
        };
        let size = serde_json::to_vec(&sources).unwrap().len();
        assert!(
            size <= 32 * 1024,
            "A4-05: a page stays within 32 KiB, got {size}"
        );
        pages += 1;
        if pages == 1 {
            assert!(
                omitted > 0,
                "A4-05: the first projection says that it left sources out"
            );
        }
        for source in &sources {
            bodies.extend(source.body.clone());
            if source.body.as_deref() == Some(FACT) && found.is_none() {
                found = Some(source.clone());
            }
        }
        if omitted == 0 || sources.is_empty() {
            break;
        }
        assert!(next.is_some(), "A4-05: a cursor leads to the rest");
        after = next;
        assert!(pages < 16);
    }
    assert!(
        pages > 1,
        "A4-05: the conversation is larger than one projection"
    );
    let found = found.expect("A4-05: the old fact is retrieved");
    assert_eq!(found.kind, "message", "{found:?}");
    assert_eq!(found.actor_id, d.peer_id, "A4-05 source: who said it");
    assert!(
        found.provenance.contains("conversation-journal:"),
        "A4-05 provenance: {found:?}"
    );
    assert_eq!(found.state, "available");
    assert!(
        !bodies.iter().any(|body| body.contains("forty-one")),
        "A4-05: nothing of another conversation"
    );
    // A task without the permission reads nothing, and a cursor of one task
    // is no key to another.
    assert_eq!(
        try_task(
            &mut owner,
            TaskCommand::Recall {
                task_id: blind.id.clone(),
                after: None,
                limit: 100
            }
        )
        .await
        .err()
        .as_deref(),
        Some("forbidden"),
        "A4-05: access is explicit"
    );
    if let Some(cursor) = after {
        let foreign = d
            .create(
                &mut owner,
                &other,
                "other-task",
                vec![TaskPermission::Inbox, TaskPermission::History],
            )
            .await;
        let crossed = try_task(
            &mut owner,
            TaskCommand::Recall {
                task_id: foreign.id.clone(),
                after: Some(cursor),
                limit: 100,
            },
        )
        .await;
        match crossed {
            Err(_) => {}
            Ok(TaskOutcome::Recall { sources, .. }) => assert!(
                sources.iter().all(|s| s.body.as_deref() != Some(FACT)
                    && !s.body.as_deref().unwrap_or("").contains("later talk")),
                "A4-05: another task's cursor opens nothing of this conversation"
            ),
            Ok(other) => panic!("{other:?}"),
        }
    }
    // Revoked access stays explicit: after the restart and with the owner's
    // credential revoked, the task's sources are refused.
    d.installed.restart().await;
    let mut owner = d.owner(&room).await;
    let TaskOutcome::Recall { sources, .. } = task(
        &mut owner,
        TaskCommand::Recall {
            task_id: reading.id.clone(),
            after: None,
            limit: 100,
        },
    )
    .await
    else {
        panic!("recall")
    };
    assert!(!sources.is_empty(), "the sources survive the restart");
    // A4-05 "revoked access remains explicit": somebody who holds a grant
    // for the task reads its sources, and is refused by name once the grant
    // is revoked. The task and its owner's access stay.
    let (grant_id, holder) = d
        .installed
        .grant(
            &d.owner,
            &reading.id,
            vec![TaskPermission::History],
            "recall-grant",
        )
        .await;
    let holder_file = holder.clone();
    let mut holder = ApplicationClient::open(holder).await.unwrap();
    holder.negotiate_task(&reading.id).await.unwrap();
    let recall = TaskCommand::Recall {
        task_id: reading.id.clone(),
        after: None,
        limit: 100,
    };
    let TaskOutcome::Recall {
        sources: granted, ..
    } = task(&mut holder, recall.clone()).await
    else {
        panic!("recall")
    };
    assert_eq!(granted, sources, "the grant reads the same sources");
    d.installed.revoke_grant("recall-grant", &grant_id).await;
    let refused = try_task(&mut holder, recall.clone()).await;
    assert!(
        refused.is_err(),
        "A4-05: revoked access is refused, not answered with an empty page"
    );
    let mut again = ApplicationClient::open(holder_file).await.unwrap();
    assert!(
        again.negotiate_task(&reading.id).await.is_err(),
        "A4-05: the revoked grant opens the task no more"
    );
    assert!(matches!(
        task(&mut owner, recall).await,
        TaskOutcome::Recall { .. }
    ));
    d.installed.stop().await;
}
