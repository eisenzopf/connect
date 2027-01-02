//! Task access inside group `tasks`: the developer who owns a task issues
//! and revokes a grant for it with `Client`, against the real server.
use super::*;
use connect_client::sdk::{ErrorKind, IssueTaskAccess, RevokeTaskAccess};
use connect_protocol::tasks::{
    GrantDefinition, InvocationBinding, InvocationKind, TaskAccessOutcome, TaskCommand,
    TaskDefinition, TaskOutcome, TaskPermission, TaskRequest, TaskScope,
};

async fn client(f: &Fixture, control: CanonicalClientConfig) -> sdk::Client {
    let application = Some(application(f, &control));
    sdk::Client::connect_configured(sdk::ClientConfig {
        control,
        tenant_id: "tnt_default".parse().unwrap(),
        native_video_feedback: false,
        application,
    })
    .await
    .unwrap()
}

pub(crate) async fn functions_match_http() {
    let f = Fixture::with_membership_scope("EdDSA", 16, true).await;
    let store = &f.server.store;
    // Ground: a conversation of the developer and a colleague.
    let mut native = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut create =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    create.tenant_id = Some("tnt_default".into());
    let room = native
        .create_conversation("w3-task-room", create)
        .await
        .unwrap()
        .id;
    native.close();
    // The developer's credential may own tasks and grants; the ordinary one
    // of the same person may not.
    let everyone = || Scope::collaboration(vec!["*".into()]);
    let owning = party(
        &f,
        &f.client.identity_id,
        1,
        connect_server::cli::credentials::with_task_management(Scope::messaging(vec![f
            .peer
            .identity_id
            .clone()])),
    );
    let ordinary = party(&f, &f.client.identity_id, 2, everyone());
    let expires_at = chrono::Utc::now().timestamp() + 300;
    let owner_credential = store
        .authenticate(&owning.credential)
        .unwrap()
        .credential_id;
    let TaskOutcome::Record(task) = store
        .execute_task(
            &owner_credential,
            &TaskRequest::new(TaskCommand::Create {
                request_id: "w3-task".into(),
                definition: TaskDefinition {
                    conversation_id: room.clone(),
                    scope: TaskScope {
                        operations: vec![TaskPermission::Inbox, TaskPermission::History],
                        recipients: vec![f.peer.identity_id.clone()],
                        sms_enrollments: vec![],
                    },
                    expires_at,
                    initiating_event_id: None,
                },
            }),
        )
        .unwrap()
    else {
        panic!("task")
    };
    let developer = client(&f, owning).await;
    let plain = client(&f, ordinary).await;
    let definition = |external: &str| GrantDefinition {
        task_id: task.id.clone(),
        binding: InvocationBinding {
            kind: InvocationKind::Native,
            adapter: "wave3-adapter".into(),
            external_id: external.into(),
        },
        operations: vec![TaskPermission::Inbox],
        expires_at,
    };

    // task.access.issue
    let issued = developer
        .issue_task_access(
            IssueTaskAccess {
                definition: definition("w3-binding"),
            },
            mutation("w3-grant"),
        )
        .await
        .unwrap();
    let TaskAccessOutcome::Issued(grant) = &issued else {
        panic!("issued")
    };
    assert_eq!(grant.grant.task_id, task.id);
    assert_eq!(grant.grant.binding, definition("w3-binding").binding);
    assert_eq!(grant.grant.operations, vec![TaskPermission::Inbox]);
    assert_eq!(grant.grant.expires_at, expires_at);
    assert!(!grant.grant.revoked);
    assert!(!grant.expose_secret().is_empty());
    let grant_id = grant.grant.id.clone();
    // An exact repeat under the same ID.
    let again = developer
        .issue_task_access(
            IssueTaskAccess {
                definition: definition("w3-binding"),
            },
            mutation("w3-grant"),
        )
        .await;
    let TaskAccessOutcome::Issued(again) = again.unwrap() else {
        panic!("issued")
    };
    assert_eq!(again.grant, grant.grant);
    assert!(again.expose_secret() == grant.expose_secret());
    // A changed body under the same ID.
    assert_refused(
        developer
            .issue_task_access(
                IssueTaskAccess {
                    definition: definition("w3-other-binding"),
                },
                mutation("w3-grant"),
            )
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("task-access.issue", "w3-grant")),
    );
    // Without the right to grant.
    assert_refused(
        plain
            .issue_task_access(
                IssueTaskAccess {
                    definition: definition("w3-plain-binding"),
                },
                mutation("w3-plain-grant"),
            )
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("task-access.issue", "w3-plain-grant")),
    );
    // Wrong input: a task that does not exist, and one the server never sees.
    let mut unknown = definition("w3-unknown-binding");
    unknown.task_id = "tsk_00000000000000000000000000".into();
    assert_refused(
        developer
            .issue_task_access(
                IssueTaskAccess {
                    definition: unknown,
                },
                mutation("w3-unknown"),
            )
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("task-access.issue", "w3-unknown")),
    );
    let mut empty = definition("w3-empty-binding");
    empty.operations.clear();
    assert_not_sent(
        developer
            .issue_task_access(IssueTaskAccess { definition: empty }, mutation("w3-empty"))
            .await,
        ErrorKind::Validation,
    );
    let mut extended = mutation("w3-extended");
    extended.extensions = Some(Default::default());
    assert_not_sent(
        developer
            .issue_task_access(
                IssueTaskAccess {
                    definition: definition("w3-extended-binding"),
                },
                extended,
            )
            .await,
        ErrorKind::Validation,
    );

    // The helper lines of Node and Python for the same calls.
    let issue = |id: &str, external: &str| json!({"type":"application_route","route":"task-access.issue","body":{"definition":definition(external)},"mutation":{"operation_id":id}});
    same(
        line(&developer, issue("w3-grant", "w3-binding")).await,
        &issued,
    );
    assert_refused(
        line(&plain, issue("w3-plain-line", "w3-plain-line-binding")).await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("task-access.issue", "w3-plain-line")),
    );
    same(
        line(
            &developer,
            json!({"type":"application_route","route":"discovery"}),
        )
        .await,
        &developer.discover_transports(options()).await.unwrap(),
    );
    line_refused(
        line(
            &developer,
            json!({"type":"application_route","route":"task-access"}),
        )
        .await,
    );
    line_refused(
        line(
            &developer,
            json!({"type":"application_route","route":"discovery","body":{}}),
        )
        .await,
    );
    line_refused(
        line(&developer, json!({"type":"application_route","route":"task-access.issue","body":{"definition":definition("w3-line-binding")}})).await,
    );
    // task.access.revoke
    assert_refused(
        plain
            .revoke_task_access(
                RevokeTaskAccess {
                    grant_id: grant_id.clone(),
                },
                mutation("w3-plain-revoke"),
            )
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("task-access.revoke", "w3-plain-revoke")),
    );
    assert_refused(
        developer
            .revoke_task_access(
                RevokeTaskAccess {
                    grant_id: "grt_00000000000000000000000000".into(),
                },
                mutation("w3-revoke-unknown"),
            )
            .await,
        401,
        "authentication_failed",
        ErrorKind::Authentication,
        Some(("task-access.revoke", "w3-revoke-unknown")),
    );
    assert_not_sent(
        developer
            .revoke_task_access(
                RevokeTaskAccess {
                    grant_id: String::new(),
                },
                mutation("w3-revoke-empty"),
            )
            .await,
        ErrorKind::Validation,
    );
    let revoked = developer
        .revoke_task_access(
            RevokeTaskAccess {
                grant_id: grant_id.clone(),
            },
            mutation("w3-revoke"),
        )
        .await
        .unwrap();
    assert!(matches!(&revoked, TaskAccessOutcome::Revoked { grant_id: id } if *id == grant_id));
    // A grant is revoked once; the same call again answers the same.
    let again = developer
        .revoke_task_access(
            RevokeTaskAccess {
                grant_id: grant_id.clone(),
            },
            mutation("w3-revoke"),
        )
        .await
        .unwrap();
    assert!(matches!(&again, TaskAccessOutcome::Revoked { grant_id: id } if *id == grant_id));
    same(
        line(&developer, json!({"type":"application_route","route":"task-access.revoke","body":{"grant_id":grant_id},"mutation":{"operation_id":"w3-revoke"}})).await,
        &again,
    );
    // A grant whose time has run out: what the route answers for it.
    let mut brief = definition("w3-brief-binding");
    brief.expires_at = chrono::Utc::now().timestamp() + 2;
    let issued = developer
        .issue_task_access(
            IssueTaskAccess {
                definition: brief.clone(),
            },
            mutation("w3-brief"),
        )
        .await
        .unwrap();
    let TaskAccessOutcome::Issued(brief_grant) = &issued else {
        panic!("issued")
    };
    let brief_id = brief_grant.grant.id.clone();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let late_repeat = developer
        .issue_task_access(IssueTaskAccess { definition: brief }, mutation("w3-brief"))
        .await;
    // The same issue again would ask for a grant that ends in the past: the
    // SDK refuses it before sending, as it refuses any such definition.
    assert_not_sent(late_repeat, ErrorKind::Validation);
    let late_revoke = developer
        .revoke_task_access(
            RevokeTaskAccess {
                grant_id: brief_id.clone(),
            },
            mutation("w3-brief-revoke"),
        )
        .await;
    // The route has no answer of its own for an expired grant: revoking it
    // is answered like any revocation, and nothing is granted by it.
    assert!(
        matches!(&late_revoke.unwrap(), TaskAccessOutcome::Revoked { grant_id } if *grant_id == brief_id)
    );
    developer.close(options()).await.unwrap();
    plain.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
