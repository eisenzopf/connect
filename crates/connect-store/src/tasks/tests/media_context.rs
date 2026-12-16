use super::{fixture::Fixture, native_resource_fixture::MediaFixture};
use connect_protocol::{tasks::*, Operation};

// Establish a real accepted roster before testing the context boundary.
// A task-origin fixture also retains the authenticated invite effect.
fn accepted(m: &MediaFixture, id: &str, task: bool) -> connect_protocol::Session {
    let _host = m.f.store.task_media_host_for_test();
    if task {
        let request = TaskRequest::new(TaskCommand::Invoke {
            request_id: id.into(),
            task_id: m.task.id.clone(),
            step_id: "session".into(),
            operation: Box::new(Operation::SessionInvite {
                request_id: id.into(),
                conversation_id: m.f.cid.clone(),
                participant_id: m.peer_id.clone(),
                media: vec!["audio".into()],
            }),
            reply_to: None,
            wait_for_reply: false,
        });
        crate::tasks::effects::invite_for_media_test(&m.f.store, &m.f.key.id, &request).unwrap();
    }
    // Resolve the original under current task authority and then accept
    // through the independently authenticated peer's command host.
    m.accepted_outbound(id, task)
}

fn setup() -> MediaFixture {
    let mut m = MediaFixture::new();
    m.f.store.telephone_fixture().unwrap();
    let mut create = m.f.create();
    let TaskCommand::Create {
        request_id,
        definition,
    } = &mut create.command
    else {
        panic!("create")
    };
    *request_id = "history-media-task".into();
    definition.scope.operations = vec![
        TaskPermission::SessionInvite,
        TaskPermission::SessionGet,
        TaskPermission::History,
    ];
    definition.scope.recipients = vec![m.peer_id.clone()];
    m.task = Fixture::record(m.f.run(&create).unwrap());
    m.f.store
        .execute(
            &m.f.key.id,
            &Operation::Send {
                request_id: "old-fact".into(),
                conversation_id: m.f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all("HISTORY-CANARY"),
            },
        )
        .unwrap();
    m
}
fn permissions(history: bool) -> Vec<TaskPermission> {
    let mut ops = vec![TaskPermission::SessionInvite, TaskPermission::SessionGet];
    if history {
        ops.push(TaskPermission::History);
    }
    ops
}
fn count(m: &MediaFixture) -> u64 {
    m.f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM durable_journal_facts WHERE subject_kind=46 AND revision=1",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[test]
fn voice_context_uses_invocation_ceiling_and_persists_exact_source_selection() {
    let m = setup();
    let session = accepted(&m, "voice", true);
    let narrow = m.grant(&m.task, "no-history", permissions(false));
    let selected =
        m.f.store
            .prepare_vapi_session_context(&narrow, &session.id)
            .unwrap();
    assert!(!selected.json.contains("HISTORY-CANARY"));
    let empty: connect_connector_api::host_context::TaskProjection =
        serde_json::from_str(&selected.json).unwrap();
    assert!(
        matches!(empty, connect_connector_api::host_context::TaskProjection::Recall {sources,next:None,omitted:None} if sources.is_empty())
    );
    assert!(
        m.f.store.context_for_session(&narrow, &session.id).is_err(),
        "reserved subjects cannot use the owner projection"
    );
    let wide = m.grant(&m.task, "with-history", permissions(true));
    let selected =
        m.f.store
            .prepare_vapi_session_context(&wide, &session.id)
            .unwrap();
    assert!(selected.json.contains("HISTORY-CANARY"));
    assert!(selected.json.contains("conversation-journal"));
    let (saved, state, watermark) = crate::assistant_lifecycle::session_context::pending_for_test(
        &m.f.store.connection().unwrap(),
        &selected.delivery_id,
    );
    assert_eq!(saved, selected.json);
    assert_eq!(state, "pending");
    assert!(watermark > 0);
    assert_eq!(count(&m), 2);
}

#[test]
fn ordinary_voice_context_is_bound_to_the_current_session_after_persistence() {
    let m = setup();
    let session = accepted(&m, "ordinary-voice", false);
    let context =
        m.f.store
            .prepare_vapi_session_context(&m.f.key.id, &session.id)
            .unwrap();
    assert!(context.json.contains("HISTORY-CANARY"));
    assert_eq!(count(&m), 1);
    m.f.store
        .revalidate_vapi_session_context(&m.f.key.id, &session.id, &context.delivery_id)
        .unwrap();

    let actor = m.f.store.authenticate(&m.f.key.token).unwrap();
    m.f.store.revoke(&actor, &m.f.key.id).unwrap();
    assert!(m
        .f
        .store
        .revalidate_vapi_session_context(&m.f.key.id, &session.id, &context.delivery_id)
        .is_err());
    assert_eq!(count(&m), 1);
}

#[test]
fn current_revocation_and_terminal_task_prevent_new_voice_context_intents() {
    for cancel in [false, true] {
        let m = setup();
        let session = accepted(&m, "voice", true);
        let subject = m.grant(&m.task, "grant", permissions(true));
        m.f.store
            .prepare_vapi_session_context(&subject, &session.id)
            .unwrap();
        if cancel {
            m.f.run(&TaskRequest::new(TaskCommand::Cancel {
                request_id: "cancel".into(),
                task_id: m.task.id.clone(),
                reason: None,
            }))
            .unwrap();
        } else {
            let grant = connect_protocol::tasks::task_grant_id(&subject).unwrap();
            m.f.store.revoke_task_grant(&m.f.key.id, grant).unwrap();
        }
        assert_eq!(
            m.f.store
                .prepare_vapi_session_context(&subject, &session.id)
                .err()
                .unwrap()
                .code,
            "forbidden"
        );
        assert_eq!(count(&m), 1);
    }
}

#[test]
fn storage_failure_rolls_back_voice_intent_and_allows_definite_local_retry() {
    let m = setup();
    let session = accepted(&m, "voice", true);
    let subject = m.grant(&m.task, "grant", permissions(true));
    m.f.store.connection().unwrap().execute_batch(
        "CREATE TRIGGER fail_voice_context BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=46 BEGIN SELECT RAISE(ABORT,'fixture'); END;"
    ).unwrap();
    assert!(m
        .f
        .store
        .prepare_vapi_session_context(&subject, &session.id)
        .is_err());
    assert_eq!(count(&m), 0);
    m.f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_voice_context")
        .unwrap();
    m.f.store
        .prepare_vapi_session_context(&subject, &session.id)
        .unwrap();
    assert_eq!(count(&m), 1);
}

#[test]
fn native_voice_selection_preserves_budget_and_conversation_boundary_without_owner_cursor() {
    let m = setup();
    for i in 0..5 {
        m.f.store
            .execute(
                &m.f.key.id,
                &Operation::Send {
                    request_id: format!("large-{i}"),
                    conversation_id: m.f.cid.clone(),
                    message: connect_protocol::messages::MessageDraft::text_all(format!(
                        "FACT-{i}: {}",
                        "x".repeat(16_000)
                    )),
                },
            )
            .unwrap();
    }
    let connect_protocol::Outcome::Conversation(other) =
        m.f.store
            .execute(
                &m.f.key.id,
                &Operation::Create {
                    request_id: "other-conversation".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![m
                        .peer_id
                        .clone()]),
                },
            )
            .unwrap()
    else {
        panic!("conversation")
    };
    m.f.store
        .execute(
            &m.f.key.id,
            &Operation::Send {
                request_id: "other-fact".into(),
                conversation_id: other.id,
                message: connect_protocol::messages::MessageDraft::text_all(
                    "OTHER-CONVERSATION-CANARY",
                ),
            },
        )
        .unwrap();
    let session = accepted(&m, "voice", true);
    let subject = m.grant(&m.task, "grant", permissions(true));
    let selected =
        m.f.store
            .prepare_vapi_session_context(&subject, &session.id)
            .unwrap();
    assert!(selected.json.len() <= TASK_CONTEXT_BYTES);
    assert!(!selected.json.contains("OTHER-CONVERSATION-CANARY"));
    assert!(selected.json.contains("HISTORY-CANARY"));
    assert!(selected.json.contains("conversation-journal"));
    let connect_connector_api::host_context::TaskProjection::Recall {
        sources,
        next,
        omitted,
    } = serde_json::from_str(&selected.json).unwrap();
    assert!(!sources.is_empty());
    assert!(next.is_none());
    assert!(omitted.is_none());
}
