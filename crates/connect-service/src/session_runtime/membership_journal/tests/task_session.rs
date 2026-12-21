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
    task_session(EndCase::Live).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_end_settles_after_expiry_without_disclosing_the_original() {
    task_session(EndCase::Expires).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_task_end_recovers_the_exact_pair_once() {
    task_session(EndCase::Interrupted).await;
}

enum EndCase {
    Live,
    Expires,
    Interrupted,
}

async fn task_session(case: EndCase) {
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
    // Credential issue can append an independent application fact. Establish
    // the cut after that setup so only the End transaction is measured.
    let short = matches!(&case, EndCase::Expires).then(|| {
        world
            .store
            .issue(
                &world.owner,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 3,
            )
            .unwrap()
            .id
    });
    let prefix = service
        .canonical_runtime
        .get()
        .unwrap()
        .durable
        .read(|r| r.session_recovery(0, 128))
        .await
        .unwrap()
        .value;
    assert!(
        prefix.len() < 128,
        "Task setup exceeded the captured prefix"
    );
    let after = prefix.last().unwrap().seq;
    let mut first = None;
    match case {
        EndCase::Live => first = Some(session(&world, &end)),
        EndCase::Expires => {
            let short = short.unwrap();
            let (hit, reached) = std::sync::mpsc::channel();
            connect_durable::fault::arm("task.end/expire-after-release", &accepted.id, hit);
            let refused = world.store.execute_task(&short, &end).unwrap_err();
            reached.try_recv().expect("release happened before expiry");
            assert_eq!(refused.code, "forbidden");
        }
        EndCase::Interrupted => {
            use sha2::{Digest, Sha256};
            let wire = serde_json::to_vec(&("effect-wire/1", &task.id, "session", "end")).unwrap();
            let id = format!("task-{}", hex::encode(Sha256::digest(wire)));
            let (hit, reached) = std::sync::mpsc::channel();
            connect_durable::fault::arm(super::super::host::END_AFTER_ISSUE, &id, hit);
            let store = world.store.clone();
            let key = world.key.clone();
            let attempt = end.clone();
            let running = tokio::task::spawn_blocking(move || store.execute_task(&key, &attempt));
            tokio::task::spawn_blocking(move || {
                reached.recv_timeout(std::time::Duration::from_secs(5))
            })
            .await
            .unwrap()
            .expect("private Task End attempt committed");
            service.canonical_runtime.get().unwrap().stop.cancel();
            assert!(running.await.unwrap().is_err());
            service.drain_canonical_runtime().await.unwrap();
            drop(service);
            world = world.reopen();
            service = mount(&world).await;
        }
    }
    // Inspect before retrying. A missing receipt must never be repaired by
    // running the Task again or by treating the public Session as its result.
    use connect_durable::session_journal::Phase;
    let journal = &service.canonical_runtime.get().unwrap().durable;
    let entries = journal
        .read(move |r| r.session_recovery(after, 5))
        .await
        .unwrap()
        .value;
    let [original, attempt, settled, private] = entries.as_slice() else {
        panic!(
            "expected only private issue and paired terminal receipt, got {} entries",
            entries.len()
        );
    };
    assert_eq!(original.seq, after + 1);
    assert_eq!(attempt.seq, original.seq + 1);
    assert_eq!(settled.seq, attempt.seq + 1);
    assert!(matches!(original.fact.phase, Phase::Admission { .. }));
    assert!(
        matches!(attempt.fact.phase, Phase::Attempt { original_seq } if original_seq == original.seq)
    );
    assert!(
        matches!(settled.fact.phase, Phase::Settlement { original_seq, attempt_seq, terminal: true }
        if original_seq == original.seq && attempt_seq == attempt.seq)
    );
    assert_eq!(private.seq, settled.seq + 1);
    assert!(connect_store::Store::is_task_session_receipt(private));
    assert!(original.fact.deliveries.is_empty() && attempt.fact.deliveries.is_empty());
    assert!(private.fact.deliveries.is_empty() && !settled.fact.deliveries.is_empty());
    let proof: serde_json::Value = serde_json::from_slice(&attempt.fact.body).unwrap();
    let draft = proof["task"].as_str().unwrap();
    let rebuild =
        |parent, draft| connect_store::RuntimeTaskSession::recover_end(journal, parent, draft);
    assert_eq!(rebuild(&settled.fact, draft).unwrap(), private.fact);
    assert!(rebuild(&original.fact, draft).is_err());
    let mut altered = settled.fact.clone();
    altered.actor_k += 1;
    assert!(rebuild(&altered, draft).is_err());
    let mut unsigned: serde_json::Value = serde_json::from_str(draft).unwrap();
    unsigned["decision"]["events"][0]["id"] = "reassigned".into();
    assert!(rebuild(&settled.fact, &unsigned.to_string()).is_err());
    assert_eq!(
        world.store.execute_task(&peer_key, &end).unwrap_err().code,
        "forbidden"
    );
    let tail = private.seq;
    let ended = session(&world, &end);
    if let Some(first) = first {
        assert_eq!(ended, first, "Task End replay changed the original result");
    }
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
    service.drain_canonical_runtime().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn connector_workers_route_task_invite_and_peer_accept_on_current_thread() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("connector.sqlite");
    let (service, owner_key, peer_key, peer, cid) = tokio::task::spawn_blocking(move || {
        let world = TestStore::create(&path);
        let (service, _core) = Service::connector_host(
            world.store.clone(),
            Default::default(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let room = world
            .store
            .runtime_session_directory(&world.conversation)
            .unwrap();
        let peer = room
            .members
            .iter()
            .find(|member| member.member.identity_id != world.owner)
            .unwrap()
            .member
            .identity_id
            .clone();
        let key = world
            .store
            .issue(
                &peer,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 3600,
            )
            .unwrap();
        (service, world.key, key.id, peer, world.conversation)
    })
    .await
    .unwrap();
    service.activate_session_journal().await.unwrap();
    let create = TaskRequest::new(TaskCommand::Create {
        request_id: "connector-task".into(),
        definition: TaskDefinition {
            conversation_id: cid.clone(),
            scope: TaskScope {
                recipients: vec![peer.clone()],
                operations: vec![TaskPermission::SessionInvite, TaskPermission::SessionGet],
                sms_enrollments: vec![],
            },
            expires_at: chrono::Utc::now().timestamp() + 600,
            initiating_event_id: None,
        },
    });
    let TaskOutcome::Record(task) = service
        .execute_task(owner_key.clone(), create)
        .await
        .unwrap()
    else {
        panic!("missing connector task")
    };
    let invite = invoke(
        &task.id,
        Operation::SessionInvite {
            request_id: "invite".into(),
            conversation_id: cid.clone(),
            participant_id: peer,
            media: vec!["audio".into()],
        },
    );
    let TaskOutcome::Tool(TaskToolResult::Completed { outcome, .. }) =
        service.execute_task(owner_key, invite).await.unwrap()
    else {
        panic!("missing completed task tool")
    };
    let Outcome::Session(offered) = *outcome else {
        panic!("missing Session")
    };
    let Outcome::Session(accepted) = service
        .execute(
            peer_key,
            Operation::SessionAccept {
                request_id: "accept".into(),
                conversation_id: cid,
                session_id: offered.id.clone(),
            },
        )
        .await
        .unwrap()
    else {
        panic!("missing peer acceptance")
    };
    assert_eq!(accepted.id, offered.id);
    assert!(matches!(
        accepted.state.as_str(),
        "accepted" | "ready" | "active"
    ));
    service.drain_canonical_runtime().await.unwrap();
}
