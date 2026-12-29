use super::{
    fixture::Fixture,
    recall_helpers::{grant, page, request},
    replies,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_protocol::{tasks::*, Artifact, Operation, Outcome};
use sha2::{Digest, Sha256};

fn artifact(f: &Fixture, id: &str, expires_at: Option<i64>) -> Artifact {
    let bytes = b"PRIVATE_BYTES";
    let Outcome::Artifact(artifact) = f
        .store
        .execute(
            &f.key.id,
            &Operation::ArtifactBegin {
                to: connect_protocol::messages::MessageAudience::all(),
                request_id: format!("begin-{id}"),
                conversation_id: f.cid.clone(),
                name: format!("{id}.bin"),
                media_type: "application/octet-stream".into(),
                size: bytes.len() as u64,
                sha256: hex::encode(Sha256::digest(bytes)),
                expires_at,
            },
        )
        .unwrap()
    else {
        panic!("artifact")
    };
    f.store
        .execute(
            &f.key.id,
            &Operation::ArtifactAppend {
                request_id: format!("append-{id}"),
                conversation_id: f.cid.clone(),
                artifact_id: artifact.id.clone(),
                offset: 0,
                data: STANDARD.encode(bytes),
            },
        )
        .unwrap();
    let Outcome::Artifact(ready) = f
        .store
        .execute(
            &f.key.id,
            &Operation::ArtifactFinish {
                request_id: format!("finish-{id}"),
                conversation_id: f.cid.clone(),
                artifact_id: artifact.id,
            },
        )
        .unwrap()
    else {
        panic!("ready")
    };
    ready
}

#[test]
fn artifact_recall_uses_current_state_and_never_returns_bytes_or_server_paths() {
    let f = Fixture::new();
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let ready = artifact(&f, "ready", None);
    let expired = artifact(&f, "expired", Some(f.now + 60));
    let deleted = artifact(&f, "deleted", None);
    let missing = artifact(&f, "missing", None);
    f.store
        .execute(
            &f.key.id,
            &Operation::ArtifactDelete {
                request_id: "delete".into(),
                conversation_id: f.cid.clone(),
                artifact_id: deleted.id.clone(),
            },
        )
        .unwrap();
    std::fs::remove_file(f.store.blob_directory.join(format!("{}.blob", missing.id))).unwrap();
    let task = f.task();
    let result = f
        .store
        .execute_task_at(&f.key.id, &request(&task, None, 100), f.now + 60)
        .unwrap();
    let (sources, _, omitted) = page(result);
    assert_eq!(omitted, 0);
    for (artifact, state) in [
        (&ready, "available"),
        (&expired, "expired"),
        (&deleted, "deleted"),
        (&missing, "unavailable"),
    ] {
        let selected: Vec<_> = sources
            .iter()
            .filter(|s| s.source_id == artifact.id)
            .collect();
        assert!(!selected.is_empty());
        for source in selected {
            assert_eq!(source.state, state);
            assert_eq!(source.created_at, Some(artifact.created_at));
            if state == "available" {
                let metadata: Artifact =
                    serde_json::from_str(source.body.as_ref().unwrap()).unwrap();
                assert_eq!(metadata.id, ready.id);
                assert!(!source.body.as_ref().unwrap().contains("PRIVATE_BYTES"));
                assert!(!source.body.as_ref().unwrap().contains(".blob"));
                assert!(!source
                    .body
                    .as_ref()
                    .unwrap()
                    .contains(f.store.blob_directory.to_str().unwrap()));
            } else {
                assert!(source.body.is_none());
            }
        }
    }
    let (_, invocation) = grant(&f, &task);
    let get = TaskRequest::new(TaskCommand::Invoke {
        request_id: "get".into(),
        task_id: task.id.clone(),
        step_id: "read".into(),
        reply_to: None,
        wait_for_reply: false,
        operation: Box::new(Operation::ArtifactGet {
            conversation_id: f.cid.clone(),
            artifact_id: ready.id,
            offset: 0,
            limit: 4,
        }),
    });
    assert_eq!(
        f.store
            .execute_task_invocation(&invocation, &get)
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn symlink_artifact_is_unavailable_without_following_the_file() {
    let f = Fixture::new();
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let a = artifact(&f, "symlink", None);
    let blob = f.store.blob_directory.join(format!("{}.blob", a.id));
    std::fs::remove_file(&blob).unwrap();
    let outside = f._dir.path().join("private.bin");
    std::fs::write(&outside, b"PRIVATE_BYTES").unwrap();
    std::os::unix::fs::symlink(&outside, &blob).unwrap();
    let task = f.task();
    let (sources, _, _) = page(f.run(&request(&task, None, 100)).unwrap());
    assert!(!sources.is_empty());
    assert!(sources
        .iter()
        .all(|s| s.source_id == a.id && s.state == "unavailable" && s.body.is_none()));
}

#[test]
fn session_recall_has_recorded_timestamp_and_current_ended_leg_metadata() {
    let (f, _, human) = replies::setup();
    let Outcome::Session(session) = f
        .store
        .execute(
            &f.key.id,
            &Operation::SessionInvite {
                request_id: "invite".into(),
                conversation_id: f.cid.clone(),
                participant_id: human.clone(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("session")
    };
    f.store
        .execute(
            &f.key.id,
            &Operation::SessionCancel {
                request_id: "end".into(),
                conversation_id: f.cid.clone(),
                session_id: session.id.clone(),
            },
        )
        .unwrap();
    let task = replies::task(&f, &human, "task");
    let (sources, _, omitted) = page(f.run(&request(&task, None, 100)).unwrap());
    assert_eq!(omitted, 0);
    assert_eq!(sources.len(), 2);
    for source in sources {
        assert_eq!(source.source_id, session.id);
        assert_eq!(source.created_at, Some(session.created_at));
        let metadata: connect_protocol::Session =
            serde_json::from_str(source.body.as_ref().unwrap()).unwrap();
        assert_eq!(metadata.state, "cancelled");
        assert_eq!(source.actor_id, f.owner);
    }
}

/// A file that the task itself published is a source of the task's recall,
/// for the owner's credential and for a grant of the task alike.
#[test]
fn file_published_through_the_task_is_recalled_by_owner_and_by_grant() {
    let f = Fixture::new();
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let mut create = f.create();
    let TaskCommand::Create { definition, .. } = &mut create.command else {
        unreachable!()
    };
    definition.scope.operations.extend([
        TaskPermission::ArtifactBegin,
        TaskPermission::ArtifactAppend,
        TaskPermission::ArtifactFinish,
        TaskPermission::ArtifactGet,
    ]);
    let task = Fixture::record(f.run(&create).unwrap());
    let invoke = |id: &str, operation| {
        TaskRequest::new(TaskCommand::Invoke {
            task_id: task.id.clone(),
            step_id: id.into(),
            request_id: id.into(),
            operation: Box::new(operation),
            reply_to: None,
            wait_for_reply: false,
        })
    };
    let artifact = |outcome: TaskOutcome| {
        let TaskOutcome::Tool(TaskToolResult::Completed { outcome, .. }) = outcome else {
            panic!("tool")
        };
        let Outcome::Artifact(artifact) = *outcome else {
            panic!("artifact")
        };
        artifact
    };
    let bytes = b"PRIVATE_BYTES";
    let begun = artifact(
        f.run(&invoke(
            "begin",
            Operation::ArtifactBegin {
                to: connect_protocol::messages::MessageAudience::all(),
                request_id: "begin".into(),
                conversation_id: f.cid.clone(),
                name: "task.bin".into(),
                media_type: "application/octet-stream".into(),
                size: bytes.len() as u64,
                sha256: hex::encode(Sha256::digest(bytes)),
                expires_at: None,
            },
        ))
        .unwrap(),
    );
    f.run(&invoke(
        "append",
        Operation::ArtifactAppend {
            request_id: "append".into(),
            conversation_id: f.cid.clone(),
            artifact_id: begun.id.clone(),
            offset: 0,
            data: STANDARD.encode(bytes),
        },
    ))
    .unwrap();
    let ready = artifact(
        f.run(&invoke(
            "finish",
            Operation::ArtifactFinish {
                request_id: "finish".into(),
                conversation_id: f.cid.clone(),
                artifact_id: begun.id.clone(),
            },
        ))
        .unwrap(),
    );
    let listed = |sources: &[TaskSource]| sources.iter().any(|s| s.source_id == ready.id);
    let (by_owner, _, _) = page(f.run(&request(&task, None, 100)).unwrap());
    let binding = super::grants::binding("files", InvocationKind::Native);
    f.store
        .register_task_binding(&f.key.id, &task.id, &binding)
        .unwrap();
    let issued = f
        .store
        .issue_task_grant(
            &f.key.id,
            "files-grant",
            &GrantDefinition {
                task_id: task.id.clone(),
                binding: binding.clone(),
                // History only: the reference is metadata; bytes need more.
                operations: vec![TaskPermission::History],
                expires_at: f.now + 120,
            },
        )
        .unwrap();
    let invocation = f
        .store
        .authenticate_task_grant(issued.expose_secret(), &binding)
        .unwrap();
    let (by_grant, _, _) = page(
        f.store
            .execute_task_invocation(&invocation, &request(&task, None, 100))
            .unwrap(),
    );
    assert_eq!(
        (listed(&by_owner), listed(&by_grant)),
        (true, true),
        "(owner, grant) see the file; owner sources {}, grant sources {}",
        by_owner.len(),
        by_grant.len()
    );
    // The owner and a history grant list the same references, in one order.
    let ids = |sources: &[TaskSource]| {
        sources
            .iter()
            .map(|s| (s.source_id.clone(), s.kind.clone(), s.state.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&by_owner), ids(&by_grant));
    // Metadata only: never the bytes and never a server path.
    for source in by_grant.iter().filter(|s| s.source_id == ready.id) {
        assert_eq!(source.state, "available");
        let body = source.body.as_ref().unwrap();
        let metadata: Artifact = serde_json::from_str(body).unwrap();
        assert_eq!(metadata.id, ready.id);
        assert!(!body.contains("PRIVATE_BYTES"));
        assert!(!body.contains(&STANDARD.encode(bytes)));
        assert!(!body.contains(".blob"));
        assert!(!body.contains(f.store.blob_directory.to_str().unwrap()));
        assert!(source.provenance.contains("bytes-require-artifact-get"));
    }
    // The bytes stay behind `artifact_get`, which this grant does not hold.
    assert_eq!(
        f.store
            .execute_task_invocation(
                &invocation,
                &invoke(
                    "read",
                    Operation::ArtifactGet {
                        conversation_id: f.cid.clone(),
                        artifact_id: ready.id.clone(),
                        offset: 0,
                        limit: 4,
                    },
                ),
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    // After the file is deleted the reference stays, with its current state.
    f.store
        .execute(
            &f.key.id,
            &Operation::ArtifactDelete {
                request_id: "delete".into(),
                conversation_id: f.cid.clone(),
                artifact_id: ready.id.clone(),
            },
        )
        .unwrap();
    let (after, _, _) = page(
        f.store
            .execute_task_invocation(&invocation, &request(&task, None, 100))
            .unwrap(),
    );
    let states: Vec<_> = after
        .iter()
        .filter(|s| s.source_id == ready.id)
        .map(|s| (s.state.as_str(), s.body.is_none()))
        .collect();
    assert!(!states.is_empty());
    assert!(states.iter().all(|state| *state == ("deleted", true)));
}

/// The narrowing of a grant's recall stays for everything else: without
/// history or context view no file reference is listed at all.
#[test]
fn a_grant_without_history_is_refused_recall_and_lists_no_file() {
    let f = Fixture::new();
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner]);
    let ready = artifact(&f, "ready", None);
    let mut create = f.create();
    let TaskCommand::Create { definition, .. } = &mut create.command else {
        unreachable!()
    };
    definition
        .scope
        .operations
        .push(TaskPermission::ArtifactGet);
    let task = Fixture::record(f.run(&create).unwrap());
    let binding = super::grants::binding("bytes-only", InvocationKind::Native);
    f.store
        .register_task_binding(&f.key.id, &task.id, &binding)
        .unwrap();
    let issued = f
        .store
        .issue_task_grant(
            &f.key.id,
            "bytes-only-grant",
            &GrantDefinition {
                task_id: task.id.clone(),
                binding: binding.clone(),
                operations: vec![TaskPermission::ArtifactGet],
                expires_at: f.now + 120,
            },
        )
        .unwrap();
    let invocation = f
        .store
        .authenticate_task_grant(issued.expose_secret(), &binding)
        .unwrap();
    assert_eq!(
        f.store
            .execute_task_invocation(&invocation, &request(&task, None, 100))
            .unwrap_err()
            .code,
        "forbidden"
    );
    let _ = ready;
}

/// A file addressed to somebody else is no source of this reader's recall,
/// by the owner's credential or by a history grant; one addressed to all is.
#[test]
fn file_addressed_to_another_member_is_not_listed() {
    let (f, _, human) = replies::setup();
    let _writer = crate::artifacts::bind_test_writer(&f.store, &[&f.owner, &human]);
    let publisher = f
        .store
        .issue(&human, crate::Scope::operator(), f.now + 3_600)
        .unwrap();
    let own = f
        .store
        .membership_snapshot(&f.key.id, &f.cid)
        .unwrap()
        .participants
        .iter()
        .find(|p| p.identity_id == human)
        .unwrap()
        .participant_id
        .clone();
    let publish = |id: &str, to: connect_protocol::messages::MessageAudience| {
        let bytes = b"PRIVATE_BYTES";
        let Outcome::Artifact(begun) = f
            .store
            .execute(
                &publisher.id,
                &Operation::ArtifactBegin {
                    to,
                    request_id: format!("begin-{id}"),
                    conversation_id: f.cid.clone(),
                    name: format!("{id}.bin"),
                    media_type: "application/octet-stream".into(),
                    size: bytes.len() as u64,
                    sha256: hex::encode(Sha256::digest(bytes)),
                    expires_at: None,
                },
            )
            .unwrap()
        else {
            panic!("artifact")
        };
        f.store
            .execute(
                &publisher.id,
                &Operation::ArtifactAppend {
                    request_id: format!("append-{id}"),
                    conversation_id: f.cid.clone(),
                    artifact_id: begun.id.clone(),
                    offset: 0,
                    data: STANDARD.encode(bytes),
                },
            )
            .unwrap();
        f.store
            .execute(
                &publisher.id,
                &Operation::ArtifactFinish {
                    request_id: format!("finish-{id}"),
                    conversation_id: f.cid.clone(),
                    artifact_id: begun.id.clone(),
                },
            )
            .unwrap();
        begun.id
    };
    let private = publish(
        "private",
        connect_protocol::messages::MessageAudience::Participants(vec![own]),
    );
    let shared = publish("shared", connect_protocol::messages::MessageAudience::all());
    let task = replies::task(&f, &human, "task");
    let (_, invocation) = grant(&f, &task);
    let (by_owner, _, _) = page(f.run(&request(&task, None, 100)).unwrap());
    let (by_grant, _, _) = page(
        f.store
            .execute_task_invocation(&invocation, &request(&task, None, 100))
            .unwrap(),
    );
    for sources in [&by_owner, &by_grant] {
        assert!(sources.iter().any(|s| s.source_id == shared));
        assert!(sources.iter().all(|s| s.source_id != private));
    }
}
