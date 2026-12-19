//! Real Store Task -> Service Session owner -> shared durable writer.
use crate::{session_runtime::durable_open::TestStore, Service};
use connect_protocol::{
    tasks::{
        TaskCommand, TaskDefinition, TaskOutcome, TaskPermission, TaskRequest, TaskScope,
        TaskToolResult,
    },
    Operation, Outcome, Session,
};
use connect_store::Scope;

fn invoke(task: &str, operation: Operation) -> TaskRequest {
    TaskRequest::new(TaskCommand::Invoke {
        request_id: operation.request_id().unwrap().into(),
        step_id: "session".into(),
        task_id: task.into(),
        operation: Box::new(operation),
        reply_to: None,
        wait_for_reply: false,
    })
}

fn session(world: &TestStore, request: &TaskRequest) -> Session {
    let result = world.store.execute_task(&world.key, request).unwrap();
    let TaskOutcome::Tool(TaskToolResult::Completed { outcome, .. }) = result else {
        panic!("missing task result")
    };
    let Outcome::Session(result) = *outcome else {
        panic!("missing Session")
    };
    result
}

async fn mount(world: &TestStore) -> std::sync::Arc<Service> {
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    service
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_invites_and_replies_share_the_session_owner_and_recover_their_originals() {
    let dir = tempfile::tempdir().unwrap();
    let mut world = TestStore::create(&dir.path().join("task.sqlite"));
    let mut service = mount(&world).await;
    let room = world
        .store
        .runtime_session_directory(&world.conversation)
        .unwrap();
    let guest = room
        .members
        .iter()
        .find(|m| m.member.identity_id != world.owner)
        .unwrap();
    let peer = guest.member.identity_id.clone();
    let peer_k = guest.principal_k;
    let peer_key = world
        .store
        .issue(
            &peer,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let cid = world.conversation.clone();
    let create = TaskRequest::new(TaskCommand::Create {
        request_id: "create-task".into(),
        definition: TaskDefinition {
            conversation_id: cid.clone(),
            scope: TaskScope {
                recipients: vec![peer.clone()],
                operations: vec![
                    TaskPermission::SessionInvite,
                    TaskPermission::SessionAccept,
                    TaskPermission::SessionCancel,
                    TaskPermission::SessionReject,
                    TaskPermission::SessionEnd,
                ],
                sms_enrollments: Vec::new(),
            },
            expires_at: chrono::Utc::now().timestamp() + 600,
            initiating_event_id: None,
        },
    });
    let TaskOutcome::Record(task) = world.store.execute_task(&world.key, &create).unwrap() else {
        panic!("missing Task")
    };
    let invite = |media: &str| {
        invoke(
            &task.id,
            Operation::SessionInvite {
                request_id: "invite".into(),
                conversation_id: cid.clone(),
                participant_id: peer.clone(),
                media: vec![media.into()],
            },
        )
    };
    let request = invite("audio");
    let offered = session(&world, &request);
    assert_eq!(offered.initiator_id, world.owner);
    assert_eq!(offered.participant_id, peer);
    let entries = service
        .canonical_runtime
        .get()
        .unwrap()
        .durable
        .read(|r| r.session_recovery(0, 32))
        .await
        .unwrap()
        .value;
    let [.., parent, receipt] = entries.as_slice() else {
        panic!("missing pair")
    };
    assert_eq!(receipt.seq, parent.seq + 1);
    assert_eq!(parent.fact.subject_kind, 7);
    assert!(parent
        .fact
        .deliveries
        .iter()
        .any(|d| d.recipient_k == peer_k));
    assert!(connect_store::Store::is_task_session_receipt(receipt));
    assert!(receipt.fact.deliveries.is_empty());
    assert_eq!(parent.fact.subject_k, receipt.fact.subject_k);
    assert_eq!(parent.fact.conversation_k, receipt.fact.conversation_k);
    drop(room);
    for restart in [false, true] {
        if restart {
            service.drain_canonical_runtime().await.unwrap();
            drop(service);
            world = world.reopen();
            service = mount(&world).await;
        }
        assert_eq!(session(&world, &request), offered);
        assert_eq!(
            world
                .store
                .execute_task(&world.key, &invite("video"))
                .unwrap_err()
                .code,
            "request-conflict"
        );
        assert_eq!(
            world
                .store
                .execute_task(&peer_key, &request)
                .unwrap_err()
                .code,
            "forbidden"
        );
        let tail = receipt.seq;
        assert!(service
            .canonical_runtime
            .get()
            .unwrap()
            .durable
            .read(move |r| r.session_recovery(tail, 1))
            .await
            .unwrap()
            .value
            .is_empty());
    }
    let cancel = invoke(
        &task.id,
        Operation::SessionCancel {
            request_id: "cancel".into(),
            conversation_id: cid.clone(),
            session_id: offered.id.clone(),
        },
    );
    let cancelled = session(&world, &cancel);
    assert_eq!(cancelled.id, offered.id);
    assert_ne!(cancelled.state, offered.state);
    // The request reached the authoritative reducer. A second cancel
    // cannot apply. Its refusal claims only this Task's logical name.
    let late = invoke(
        &task.id,
        Operation::SessionCancel {
            request_id: "late".into(),
            conversation_id: cid.clone(),
            session_id: offered.id.clone(),
        },
    );
    let changed = invoke(
        &task.id,
        Operation::SessionCancel {
            request_id: "late".into(),
            conversation_id: cid.clone(),
            session_id: "another-session".into(),
        },
    );
    let refusal = world.store.execute_task(&world.key, &late).unwrap_err();
    assert_eq!(refusal.code, "conflict");
    assert_eq!(
        world.store.execute_task(&world.key, &late).unwrap_err(),
        refusal
    );
    assert_eq!(
        world
            .store
            .execute_task(&world.key, &changed)
            .unwrap_err()
            .code,
        "request-conflict"
    );
    let tail = receipt.seq;
    let following = service
        .canonical_runtime
        .get()
        .unwrap()
        .durable
        .read(move |r| r.session_recovery(tail, 8))
        .await
        .unwrap()
        .value;
    let [cancel_parent, cancel_receipt, rejected_task] = following.as_slice() else {
        panic!("expected one accepted pair and one private refusal")
    };
    assert_eq!(cancel_parent.fact.subject_kind, 7);
    assert!(connect_store::Store::is_task_session_receipt(
        cancel_receipt
    ));
    assert_eq!(
        rejected_task.fact.subject_kind,
        connect_durable::session_journal::SUBJECT_TASK_EFFECT
    );
    assert!(rejected_task.fact.deliveries.is_empty());
    connect_store::Store::check_task_effect_entry(rejected_task).unwrap();
    let inbound = |name: &str| {
        let Outcome::Session(s) = world
            .store
            .execute(
                &peer_key,
                &Operation::SessionInvite {
                    request_id: name.into(),
                    conversation_id: cid.clone(),
                    participant_id: world.owner.clone(),
                    media: vec!["audio".into()],
                },
            )
            .unwrap()
        else {
            panic!("missing inbound session")
        };
        s.id
    };
    let reject = invoke(
        &task.id,
        Operation::SessionReject {
            request_id: "reject".into(),
            conversation_id: cid.clone(),
            session_id: inbound("rejected-invite"),
            reason: None,
        },
    );
    let rejected = session(&world, &reject);
    let accept = invoke(
        &task.id,
        Operation::SessionAccept {
            request_id: "accept".into(),
            conversation_id: cid.clone(),
            session_id: inbound("accepted-invite"),
        },
    );
    let accepted = session(&world, &accept);
    assert_eq!(accepted.initiator_id, peer);
    assert_eq!(accepted.participant_id, world.owner);
    let end = invoke(
        &task.id,
        Operation::SessionEnd {
            request_id: "end".into(),
            conversation_id: cid,
            session_id: accepted.id.clone(),
            reason: None,
        },
    );
    let ended = session(&world, &end);
    assert_ne!(ended.state, accepted.state);
    service.drain_canonical_runtime().await.unwrap();
    drop(service);
    world = world.reopen();
    service = mount(&world).await;
    assert_eq!(
        world.store.execute_task(&world.key, &late).unwrap_err(),
        refusal
    );
    assert_eq!(
        world
            .store
            .execute_task(&world.key, &changed)
            .unwrap_err()
            .code,
        "request-conflict"
    );
    for (operation, original) in [
        (request, offered),
        (cancel, cancelled),
        (reject, rejected),
        (accept, accepted),
        (end, ended),
    ] {
        assert_eq!(session(&world, &operation), original);
    }
    service.drain_canonical_runtime().await.unwrap();
}
