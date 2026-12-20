use super::media_setup::fixture;
use crate::{Limits, Store};

#[test]
fn original_setup_survives_reopen_and_cannot_be_replaced_or_borrowed() {
    let (m, session, caller, definition, route) = fixture();
    let reopened = Store::open_owned_for_test(m.f.store.path(), Limits::default()).unwrap();
    assert!(reopened
        .vapi_session_requires_task_setup(&session.id)
        .unwrap());
    let before = Store::inspect_snapshot(reopened.path()).unwrap();
    let mut replacement = definition.clone();
    replacement.binding.external_id = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        reopened
            .register_vapi_task_session_setup(&m.f.key.id, &replacement, &session.id, &route,)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        reopened
            .admit_vapi_task_session_call(&m.f.key.id, &replacement, &caller, &session.id, &route,)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(reopened.path()).unwrap(), before);
    assert!(reopened
        .admit_vapi_task_session_call(&m.f.key.id, &definition, &caller, &session.id, &route,)
        .unwrap());
    assert!(!reopened
        .admit_vapi_task_session_call(&m.f.key.id, &definition, &caller, &session.id, &route,)
        .unwrap());
}

#[test]
fn failed_setup_registration_rolls_back_and_preserves_retry_identity() {
    let (m, _, caller, mut definition, mut route) = fixture();
    let session = m.accepted_outbound("new-session", true);
    route.session_id = session.id.clone();
    definition.binding.external_id = uuid::Uuid::new_v4().to_string();
    m.f.store.connection().unwrap().execute_batch(
        "CREATE TRIGGER fail_setup BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=37 BEGIN SELECT RAISE(ABORT,'fixture'); END;",
    ).unwrap();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    assert_eq!(
        m.f.store
            .register_vapi_task_session_setup(&m.f.key.id, &definition, &session.id, &route,)
            .unwrap_err()
            .code,
        connect_protocol::Error::storage().code
    );
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    // An uncommitted setup cannot admit this protected provider intent.
    // No marker has been installed to change the session's voice-only behavior.
    assert!(!m
        .f
        .store
        .vapi_session_requires_task_setup(&session.id)
        .unwrap());
    assert!(m
        .f
        .store
        .admit_vapi_task_session_call(&m.f.key.id, &definition, &caller, &session.id, &route,)
        .is_err());
    m.f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_setup")
        .unwrap();
    m.f.store
        .register_vapi_task_session_setup(&m.f.key.id, &definition, &session.id, &route)
        .unwrap();
    assert!(m
        .f
        .store
        .admit_vapi_task_session_call(&m.f.key.id, &definition, &caller, &session.id, &route,)
        .unwrap());
}

#[test]
fn competing_registrations_keep_one_original_intent_across_store_handles() {
    let (m, _, caller, definition, mut route) = fixture();
    let session = m.accepted_outbound("competing-session", true);
    route.session_id = session.id.clone();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let mut attempts = Vec::new();
    for _ in 0..2 {
        let store = Store::open_owned_for_test(m.f.store.path(), Limits::default()).unwrap();
        let (credential, session, mut proposed, route, barrier) = (
            m.f.key.id.clone(),
            session.id.clone(),
            definition.clone(),
            route.clone(),
            barrier.clone(),
        );
        proposed.binding.external_id = uuid::Uuid::new_v4().to_string();
        attempts.push(std::thread::spawn(move || {
            barrier.wait();
            let result =
                store.register_vapi_task_session_setup(&credential, &proposed, &session, &route);
            (proposed, result)
        }));
    }
    let outcomes: Vec<_> = attempts
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect();
    assert_eq!(
        outcomes.iter().filter(|(_, result)| result.is_ok()).count(),
        1
    );
    for (proposed, result) in outcomes {
        let admission = m.f.store.admit_vapi_task_session_call(
            &m.f.key.id,
            &proposed,
            &caller,
            &session.id,
            &route,
        );
        if let Err(error) = result {
            assert_eq!(error.code, "conflict");
            assert_eq!(admission.unwrap_err().code, "forbidden");
        } else {
            assert!(admission.unwrap());
        }
    }
}

#[test]
fn one_private_invocation_cannot_be_registered_for_two_sessions() {
    let (m, _, _, definition, mut route) = fixture();
    let second = m.accepted_outbound("second-session", true);
    route.session_id = second.id.clone();
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    assert_eq!(
        m.f.store
            .register_vapi_task_session_setup(&m.f.key.id, &definition, &second.id, &route,)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(Store::inspect_snapshot(m.f.store.path()).unwrap(), before);
    assert!(!m
        .f
        .store
        .vapi_session_requires_task_setup(&second.id)
        .unwrap());
}

#[test]
fn rejected_task_receipt_rolls_back_the_session_and_replay_checks_current_grant() {
    use super::native_resource_fixture::MediaFixture;
    use connect_protocol::{tasks::*, Operation};
    let m = MediaFixture::new();
    let store = &m.f.store;
    let request = TaskRequest::new(TaskCommand::Invoke {
        request_id: "task-invite".into(),
        task_id: m.task.id.clone(),
        step_id: "session".into(),
        operation: Box::new(Operation::SessionInvite {
            request_id: "task-invite".into(),
            conversation_id: m.f.cid.clone(),
            participant_id: m.peer_id.clone(),
            media: vec!["audio".into()],
        }),
        reply_to: None,
        wait_for_reply: false,
    });
    let issue = |id: &str, permission| {
        let grant = store
            .issue_local_task_grant(
                &m.f.key.id,
                id,
                &GrantDefinition {
                    task_id: m.task.id.clone(),
                    binding: InvocationBinding {
                        kind: InvocationKind::Native,
                        adapter: "task-session".into(),
                        external_id: id.into(),
                    },
                    operations: vec![permission],
                    expires_at: m.f.now + 120,
                },
            )
            .unwrap();
        store
            .authenticate_local_task_grant(grant.expose_secret())
            .unwrap()
    };
    let denied = issue("read", TaskPermission::SessionGet);
    let grant = issue("invite", TaskPermission::SessionInvite);
    let counts = || {
        let c = store.connection().unwrap();
        c.query_row("SELECT count(*), count(*) FILTER (WHERE subject_kind=7), count(*) FILTER (WHERE subject_kind=32)
            FROM durable_journal_facts", [], |r| Ok((r.get::<_, i64>(0)?,r.get::<_, i64>(1)?,r.get::<_, i64>(2)?))).unwrap()
    };
    let before = counts();
    assert_eq!(
        store
            .execute_task_invocation(&denied, &request)
            .unwrap_err()
            .code,
        "forbidden"
    );
    store.connection().unwrap().execute_batch(
        "CREATE TRIGGER reject_receipt BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=32 BEGIN SELECT RAISE(ABORT,'receipt'); END;"
    ).unwrap();
    assert!(store.execute_task_invocation(&grant, &request).is_err());
    assert_eq!(counts(), before);
    assert_eq!(
        crate::tasks::storage::load(&store.connection().unwrap(), &m.task.id)
            .unwrap()
            .record,
        m.task
    );
    store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_receipt")
        .unwrap();
    let result = store.execute_task_invocation(&grant, &request).unwrap();
    assert!(matches!(
        &result,
        TaskOutcome::Tool(TaskToolResult::Completed { .. })
    ));
    let applied = (before.0 + 2, before.1 + 1, before.2 + 1);
    assert_eq!(counts(), applied);
    assert_eq!(
        store.execute_task_invocation(&grant, &request).unwrap(),
        result
    );
    assert_eq!(counts(), applied);
    store
        .revoke_task_grant(&m.f.key.id, grant.grant_id())
        .unwrap();
    let revoked = counts();
    assert_eq!(
        store
            .execute_task_invocation(&grant, &request)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(counts(), revoked);
}

#[test]
fn setup_and_physical_dispatch_recover_after_the_runtime_owner_is_gone() {
    let (m, s, caller, definition, route) = fixture();
    let path = m.f.store.path().to_owned();
    let credential = m.f.key.id.clone();
    assert!(m
        .f
        .store
        .admit_vapi_task_session_call(&credential, &definition, &caller, &s.id, &route)
        .unwrap());
    let _dir = m.f._dir;
    drop(m.f.store);
    drop(m._host);
    let reopened = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _writer = reopened.telephone_fixture().unwrap();
    assert!(reopened.vapi_session_requires_task_setup(&s.id).unwrap());
    let c = reopened.connection().unwrap();
    let index = crate::tasks::grants::journal::index(&c).unwrap();
    assert!(index.dispatched(&s.id, &credential, &definition).unwrap());
    assert!(index
        .require_available("new-session", &definition.binding.external_id)
        .is_err());
}
