//! TX-023 and TX-026: who may act, tasks and records.
use super::*;
use connect_client::{application::ApplicationOperation, ClientError};
use connect_protocol::{
    credential_issuance::CredentialIssueRequest,
    record_mutations::{Action, Request},
    tasks::{TaskCommand, TaskDefinition, TaskOutcome, TaskPermission, TaskRequest, TaskScope},
    Operation, Outcome,
};

fn code<T>(result: Result<T, ClientError>) -> String {
    match result {
        Err(ClientError::Application(e)) => e.code,
        Err(other) => panic!("no answer: {other:?}"),
        Ok(_) => panic!("accepted what must be refused"),
    }
}

/// Each decision of an operator is one private row. That holds for a member who
/// is admitted or loses their identity too: the others see it when they read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_of_authority_is_one_append_and_its_replay_is_none() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let peer = f.peer.identity_id.clone();
    let member = person(&f, "member");
    let host_config = device(&f, &f.client.identity_id, 111);
    let member_config = device(&f, &member, 112);
    let host = connect(&host_config).await;
    let room = host
        .create_conversation(
            vec![peer.parse().unwrap(), member.parse().unwrap()],
            ConversationPolicy::Persistent,
            mutation("authority"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let mut admin = application(&f, &f.admin).await;
    let mut plain = application(&f, &host_config.credential).await;
    let guest = connect(&member_config).await;
    meter.calibrate(&f.server.store);

    let create = ProvisioningCommand::Identity {
        operation_id: "new-person".into(),
        alias: "new-person".into(),
        kind: IdentityKind::Human,
        display_name: None,
    };
    let created = meter
        .step(
            "TX-023/JRN-053 new identity",
            &[1],
            admin.provision(create.clone()),
        )
        .await
        .unwrap();
    let again = meter
        .step(
            "TX-023 replay of a new identity",
            &[],
            admin.provision(create.clone()),
        )
        .await
        .unwrap();
    assert!(again == created);
    let other = ProvisioningCommand::Identity {
        operation_id: "new-person".into(),
        alias: "somebody-else".into(),
        kind: IdentityKind::Human,
        display_name: None,
    };
    let refusal = meter
        .step(
            "TX-023 refusal of another intent",
            &[],
            admin.provision(other),
        )
        .await;
    assert_eq!(code(refusal), "conflict");
    let refusal = meter
        .step(
            "TX-023 refusal without the right",
            &[],
            plain.provision(ProvisioningCommand::Identity {
                operation_id: "no-right".into(),
                alias: "no-right".into(),
                kind: IdentityKind::Human,
                display_name: None,
            }),
        )
        .await;
    assert_eq!(code(refusal), "forbidden");
    let issue = CredentialIssueRequest {
        operation_id: "credential".into(),
        identity_id: peer.clone(),
        operations: vec!["conversation.get".into()],
        recipients: vec![peer.clone()],
        expires_at: chrono::Utc::now().timestamp() + 600,
    };
    let issued = meter
        .step_reading(
            "TX-023/JRN-053 new credential",
            &[1],
            1,
            admin.issue_scoped_credential(issue.clone()),
        )
        .await
        .unwrap();
    let again = meter
        .step_reading(
            "TX-023 replay of a new credential",
            &[],
            1,
            admin.issue_scoped_credential(issue.clone()),
        )
        .await
        .unwrap();
    assert!(again.credential_id == issued.credential_id && again.credential == issued.credential);
    let revoke = ProvisioningCommand::RevokeCredential {
        operation_id: "revoke-credential".into(),
        credential_id: issued.credential_id.clone(),
    };
    for (case, appends) in [
        ("TX-023/JRN-053 revoked credential", &[1][..]),
        ("TX-023 replay of a revoked credential", &[]),
    ] {
        meter
            .step_reading(case, appends, 2, admin.provision(revoke.clone()))
            .await
            .unwrap();
    }
    // Issuing it again tells what happened, and does not bring it back.
    let _ = meter
        .step_reading(
            "TX-023 replay of the credential after its end",
            &[],
            1,
            admin.issue_scoped_credential(issue.clone()),
        )
        .await;
    because(
        f.server.store.authenticate(&issued.credential),
        "unauthorized",
    );

    let newcomer = person(&f, "newcomer");
    let admit = ProvisioningCommand::Participant {
        operation_id: "admit".into(),
        conversation_id: room.id().as_str().into(),
        identity_id: newcomer,
        role: "member".into(),
    };
    for (case, appends, reads) in [
        ("TX-023/JRN-053 admitted member", &[1][..], 1),
        ("TX-023 replay of an admitted member", &[], 0),
    ] {
        meter
            .step_reading(case, appends, reads, admin.provision(admit.clone()))
            .await
            .unwrap_or_else(|e| panic!("{case} {e:?}"));
    }
    let revoke = ProvisioningCommand::RevokeIdentity {
        operation_id: "revoke-member".into(),
        identity_id: member.clone(),
        expected_revision: 0,
    };
    meter
        .step_reading(
            "TX-023/JRN-053 revoked member",
            &[1],
            4,
            admin.provision(revoke.clone()),
        )
        .await
        .unwrap();
    meter
        .step_reading(
            "TX-023 replay of a revoked member",
            &[],
            4,
            admin.provision(revoke.clone()),
        )
        .await
        .unwrap();
    // Gone everywhere, and the replay brought nothing back.
    because_told(
        guest
            .conversation_by_id(room.id().clone())
            .refresh(options())
            .await,
        "(Authentication, Refused, None)",
    );
    let left = room.refresh(options()).await.unwrap().participants;
    assert!(!left
        .iter()
        .any(|p| p.identity_id.as_str() == member && p.active));

    host.close(options()).await.unwrap();
    let f = restart(f).await;
    let mut admin = application(&f, &f.admin).await;
    meter
        .step_reading(
            "TX-023 replay of a revoked member after a restart",
            &[],
            4,
            admin.provision(revoke),
        )
        .await
        .unwrap();
    because(
        f.server.store.authenticate(&member_config.credential),
        "unauthorized",
    );
}

const TASKS: [&str; 3] = ["task_create", "task_get", "task_cancel"];
struct Tasks {
    app: ApplicationClient,
}
impl Tasks {
    async fn run(&mut self, command: TaskCommand) -> Result<TaskOutcome, ClientError> {
        let operation = Operation::Task {
            request: Box::new(TaskRequest::new(command)),
        };
        match self
            .app
            .execute(ApplicationOperation::try_from(operation).unwrap())
            .await?
        {
            Outcome::Task(value) => Ok(*value),
            other => panic!("{other:?}"),
        }
    }
}
fn record(outcome: TaskOutcome) -> connect_protocol::tasks::TaskRecord {
    match outcome {
        TaskOutcome::Record(value) => *value,
        other => panic!("{other:?}"),
    }
}

/// A task is private to its owner: one row per decision.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_decision_is_one_append_and_its_replay_is_none() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let peer = f.peer.identity_id.clone();
    let config = device_that_may(&f, &f.client.identity_id, 121, &TASKS);
    let host = connect(&config).await;
    let room = host
        .create_conversation(
            vec![peer.parse().unwrap()],
            ConversationPolicy::Persistent,
            mutation("tasks"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let peer_config = device_that_may(&f, &peer, 122, &TASKS);
    let mut mine = Tasks {
        app: application(&f, &config.credential).await,
    };
    let mut theirs = Tasks {
        app: application(&f, &peer_config.credential).await,
    };
    let cid = room.id().as_str().to_owned();
    mine.app
        .negotiate_tasks("connect:agent@local", Some(&cid))
        .await
        .unwrap();
    theirs
        .app
        .negotiate_tasks("connect:reviews@local", Some(&cid))
        .await
        .unwrap();
    meter.calibrate(&f.server.store);
    let create = TaskCommand::Create {
        request_id: "task".into(),
        definition: TaskDefinition {
            conversation_id: room.id().as_str().into(),
            scope: TaskScope {
                sms_enrollments: vec![],
                operations: vec![TaskPermission::Send],
                recipients: vec![peer.clone()],
            },
            expires_at: chrono::Utc::now().timestamp() + 300,
            initiating_event_id: None,
        },
    };
    let task = record(
        meter
            .step("TX-026/JRN-061 new task", &[1], mine.run(create.clone()))
            .await
            .unwrap(),
    );
    let again = record(
        meter
            .step("TX-026 replay of a new task", &[], mine.run(create))
            .await
            .unwrap(),
    );
    assert_eq!(again.id, task.id);
    let get = TaskCommand::Get {
        task_id: task.id.clone(),
    };
    meter
        .step("TX-026 read of a task", &[], mine.run(get.clone()))
        .await
        .unwrap();
    let cancel = |id: &str| TaskCommand::Cancel {
        request_id: id.into(),
        task_id: task.id.clone(),
        reason: Some("no longer needed".into()),
    };
    let refusal = meter
        .step(
            "TX-026 refusal of somebody else's cancel",
            &[],
            theirs.run(cancel("theirs")),
        )
        .await;
    assert_eq!(code(refusal), "forbidden");
    for (case, appends) in [
        ("TX-026/JRN-061 cancelled task", &[1][..]),
        ("TX-026 replay of a cancelled task", &[]),
    ] {
        meter
            .step(case, appends, mine.run(cancel("mine")))
            .await
            .unwrap();
    }
    host.close(options()).await.unwrap();
    let f = restart(f).await;
    let mut mine = Tasks {
        app: application(&f, &config.credential).await,
    };
    mine.app
        .negotiate_tasks("connect:agent@local", Some(&cid))
        .await
        .unwrap();
    let after = record(
        meter
            .step(
                "TX-026 replay of a cancelled task after a restart",
                &[],
                mine.run(cancel("mine")),
            )
            .await
            .unwrap(),
    );
    assert_eq!(after.id, task.id);
}

/// The record of an ended call is published with the end of the call. Erasing
/// it is one decision, told to the people who could read it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn erasing_a_record_is_one_append_and_its_replay_is_none() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let peer = f.peer.identity_id.clone();
    let config = device(&f, &f.client.identity_id, 131);
    let host = connect(&config).await;
    let room = host
        .create_conversation(
            vec![peer.parse().unwrap()],
            ConversationPolicy::Persistent,
            mutation("records"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let guest = participant(&room, &peer).await;
    let mut admin = application(&f, &f.admin).await;
    let mut plain = application(&f, &config.credential).await;
    meter.calibrate(&f.server.store);
    let session = ok(ok(room
        .invite(
            "recorded".parse().unwrap(),
            vec![guest],
            SessionMedium::Voice,
            "note".into(),
            capabilities(),
            mutation("recorded"),
        )
        .await)
    .wait(options())
    .await)
    .value;
    let topology = session.refresh(options()).await.unwrap().topology_revision;
    let pending = session
        .cancel_invitation(487, "not now".into(), topology, mutation("cancelled"))
        .await;
    ok(ok(pending).wait(options()).await);
    let uuid = published(&f, room.id().as_str(), session.id().as_str()).await;
    let revision = f
        .server
        .store
        .list_records(
            "tnt_default",
            room.id().as_str(),
            Some(session.id().as_str()),
        )
        .unwrap()
        .pop()
        .unwrap()
        .revision;
    let delete = |id: &str| Request {
        operation_id: id.into(),
        conversation_id: room.id().as_str().into(),
        session_id: session.id().as_str().into(),
        uuid: uuid.clone(),
        expected_revision: revision,
        action: Action::Delete,
    };
    let refusal = meter
        .step(
            "TX-026 refusal of an erasure without the right",
            &[],
            plain.mutate_record(delete("no-right")),
        )
        .await;
    assert_eq!(code(refusal), "forbidden");
    for (case, appends) in [
        ("TX-026/JRN-062 erased record", &[2][..]),
        ("TX-026 replay of an erased record", &[]),
    ] {
        let done = meter
            .step(case, appends, admin.mutate_record(delete("erase")))
            .await;
        done.unwrap_or_else(|e| panic!("{e:?}"));
    }
    host.close(options()).await.unwrap();
    let f = restart(f).await;
    let mut admin = application(&f, &f.admin).await;
    meter
        .step(
            "TX-026 replay of an erased record after a restart",
            &[],
            admin.mutate_record(delete("erase")),
        )
        .await
        .unwrap();
}

/// The public name of the record of an ended call, once it can be read.
async fn published(f: &Fixture, room: &str, session: &str) -> String {
    use connect_client::canonical::CanonicalHttpClient;
    use connect_protocol::events::RecordAvailability::Ready;
    use rvoip_uctp::v2::payloads::ConversationGet;
    let mut reader = CanonicalHttpClient::open(canonical_http_config(f))
        .await
        .unwrap();
    let all = ConversationGet {
        page: None,
        limit: Some(100),
    };
    loop {
        let page = reader
            .conversation_records(room, all.clone())
            .await
            .unwrap();
        for record in page.records {
            if record.session_id() == session {
                if let Ready { uuid, .. } = record {
                    return uuid;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
