//! The in-process API must not write a terminal Session by another path.
use super::*;
use crate::{Service, StoreValidator};
use connect_protocol::transitions::OperationState;
use connect_store::{OperationStateChange, StoreChange, StoreChangeSignal};

fn verify_one_end(
    facts: &[connect_durable::session_journal::Entry],
    operation: &str,
    conversation: i64,
) {
    use connect_durable::session_journal::Phase;
    let [open, admission, attempt, ended] = facts else {
        panic!(
            "expected one invite, a private issue pair and one settlement, got {} facts",
            facts.len()
        )
    };
    assert!(
        matches!(&admission.fact.phase, Phase::Admission { mutation_id, .. } if mutation_id == operation)
    );
    assert_eq!(attempt.seq, admission.seq + 1);
    assert!(
        matches!(attempt.fact.phase, Phase::Attempt { original_seq } if original_seq == admission.seq)
    );
    assert!(admission.fact.deliveries.is_empty() && attempt.fact.deliveries.is_empty());
    assert!(
        matches!(ended.fact.phase, Phase::Settlement { original_seq, attempt_seq, terminal: true }
        if original_seq == admission.seq && attempt_seq == attempt.seq)
    );
    assert!(!ended.fact.deliveries.is_empty());
    for row in [admission, attempt, ended] {
        assert_eq!(row.fact.subject_k, open.fact.subject_k);
        assert_eq!(row.fact.conversation_k, Some(conversation));
        assert_eq!(row.fact.actor_k, open.fact.actor_k);
    }
}

struct Notices(std::sync::mpsc::SyncSender<OperationStateChange>);

impl StoreChangeSignal for Notices {
    fn changed(&self, change: &StoreChange) {
        if let StoreChange::Operation(notice) = change {
            self.0.try_send(notice.clone()).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_and_authenticated_session_end_share_one_runtime_record_without_a_store_bypass() {
    use connect_durable::session_journal::{Phase, SUBJECT_CREDENTIAL_GRANT};

    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("local.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    let keys = provision(&world.store, &runtime.durable, &world.owner)
        .await
        .unwrap();
    let invite = invitation(&world);
    service
        .canonical_session_held(world.key.clone(), invite.clone(), None, None, None)
        .await
        .unwrap();
    let view = || {
        world
            .store
            .session_view(&world.key, &world.conversation, &invite.session_id)
            .unwrap()
    };
    let before = view();
    let end = Request {
        operation_id: "same-end".into(),
        expected_revision: Some(before.topology_revision),
        action: Action::End {
            reason_code: 200,
            reason: "done".into(),
        },
        ..invite.clone()
    };
    let operation = Operation::SessionControl {
        request: end.clone(),
    };
    let cursor = world.cursor();
    let (send, notices) = std::sync::mpsc::sync_channel(4);
    let signal: Arc<dyn StoreChangeSignal> = Arc::new(Notices(send));
    world.store.register_store_changes(&signal).unwrap();
    // Store routes Session commands through the installed Rust owner.
    // A direct call with read authority cannot bypass command admission.
    let reader = world
        .store
        .issue(
            &world.owner,
            connect_store::Scope {
                operations: vec!["operation.get".into()],
                recipients: vec!["*".into()],
            },
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let refused = world.store.execute(&reader.id, &operation);
    assert!(
        matches!(&refused, Err(e) if e.code == "forbidden"),
        "{refused:?}"
    );
    assert!(runtime
        .session_operation(&world.owner, &end.operation_id)
        .is_none());
    assert_eq!(view(), before);
    assert!(world.operation_events(&cursor).is_empty());

    let token = world
        .store
        .issue(
            &world.owner,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let principal = StoreValidator::new(world.store.clone())
        .principal(world.store.revalidate(&token.id).unwrap())
        .unwrap();
    let result = service
        .execute_authenticated(principal, operation.clone())
        .await
        .unwrap();
    let Outcome::SessionControl(ref completed) = result else {
        panic!("expected a completed local end");
    };
    assert_eq!(completed.session.state, "ended");
    assert_eq!(
        completed.session.topology_revision,
        before.topology_revision + 1
    );
    assert_eq!(completed.session.ended_reason.as_deref(), Some("done"));
    let owner = durable::PrincipalKey::new(durable::TenantKey::new(keys.tenant), keys.principal);
    // The private issue pair precedes the single public settlement even for
    // a solo Session. There is no second operation-table original.
    let saved = runtime
        .session_operation(&world.owner, &end.operation_id)
        .unwrap();
    assert_eq!(saved.command_type, "session.end");
    assert_eq!(saved.state, OperationState::Completed);
    assert_eq!(
        saved.result.as_ref(),
        Some(&serde_json::to_value(&result).unwrap())
    );
    assert_eq!(
        saved.conversation_id.as_deref(),
        Some(world.conversation.as_str())
    );
    assert_eq!(
        saved.session_id.as_deref(),
        Some(invite.session_id.as_str())
    );
    let routed = world.store.execute(&world.key, &operation).unwrap();
    assert_eq!(routed, result);
    let retry = service
        .execute(world.key.clone(), operation.clone())
        .await
        .unwrap();
    assert_eq!(retry, result);
    let mut changed = end.clone();
    changed.action = Action::End {
        reason_code: 500,
        reason: "changed".into(),
    };
    let conflict = service
        .execute(
            world.key.clone(),
            Operation::SessionControl { request: changed },
        )
        .await;
    assert!(matches!(conflict, Err(error) if error.code == "conflict"));
    let admin = world.store.revalidate(&world.key).unwrap();
    world.store.revoke(&admin, &token.id).unwrap();
    assert!(service.execute(token.id.clone(), operation).await.is_err());
    assert!(
        notices.try_recv().is_err(),
        "a replay or refusal sent another notice"
    );
    let (legacy, facts) = runtime
        .durable
        .read(move |r| Ok((r.operation(owner, b"same-end")?, r.session_recovery(0, 16)?)))
        .await
        .unwrap()
        .value;
    assert!(legacy.is_none(), "second receipt in durable_operations");
    // Both credential issues and the final withdrawal share the journal.
    // Pin their positions so a refusal, retry or conflict cannot hide a write.
    let mut facts = TestStore::after_assignments(&facts).to_vec();
    assert_eq!(facts.len(), 7);
    for (index, credential, revision) in [
        (1_usize, &reader.id, 1),
        (2, &token.id, 1),
        (6, &token.id, 2),
    ] {
        let grant = &facts[index].fact;
        assert_eq!(grant.subject_kind, SUBJECT_CREDENTIAL_GRANT);
        assert_eq!(grant.tenant_k, keys.tenant);
        assert_eq!(grant.actor_k, keys.principal);
        assert_eq!(grant.revision, Some(revision));
        assert!(grant.conversation_k.is_none() && grant.session_k.is_none());
        assert!(grant.deliveries.is_empty());
        assert!(matches!(&grant.phase, Phase::Immediate { mutation_id, .. }
            if mutation_id == &format!("grant_{revision}_{credential}")));
    }
    facts.retain(|row| row.fact.subject_kind != SUBJECT_CREDENTIAL_GRANT);
    verify_one_end(&facts, &end.operation_id, world.conversation_k);
    assert_eq!(
        runtime
            .session_operation(&world.owner, &end.operation_id)
            .unwrap(),
        saved
    );
    assert!(world.operation_events(&cursor).is_empty());
    service.drain_canonical_runtime().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn losing_the_admitted_caller_before_the_end_fence_keeps_the_session_usable() {
    let tmp = tempfile::tempdir().unwrap();
    let world = TestStore::create(&tmp.path().join("before-fence.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    let invite = invitation(&world);
    service
        .canonical_session_held(world.key.clone(), invite.clone(), None, None, None)
        .await
        .unwrap();
    let view = || {
        world
            .store
            .session_view(&world.key, &world.conversation, &invite.session_id)
            .unwrap()
    };
    let before = view();
    let mut end = Request {
        operation_id: "withdrawn-before-fence".into(),
        expected_revision: Some(before.topology_revision),
        action: Action::End {
            reason_code: 200,
            reason: "done".into(),
        },
        ..invite.clone()
    };
    let result = service
        .runtime_session_command(world.key.clone(), end.clone(), None, None, || false)
        .await;
    assert!(matches!(result, Err(e) if e.code == "forbidden"));
    assert_eq!(view(), before);
    assert!(runtime
        .session_operation(&world.owner, &end.operation_id)
        .is_none());
    let facts = runtime
        .durable
        .read(|r| r.session_recovery(0, 16))
        .await
        .unwrap()
        .value;
    let facts = TestStore::after_assignments(&facts);
    assert_eq!(facts.len(), 1, "a refused physical fence recorded an end");
    // A distinct end demonstrates that the first request did not leave a
    // confirmed teardown or an in-flight fence hidden behind the old view.
    end.operation_id = "authorized-end".into();
    service
        .runtime_session_command(world.key.clone(), end, None, None, || true)
        .await
        .unwrap();
    assert_eq!(view().state, "ended");
    service.drain_canonical_runtime().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_commit_and_replay_do_not_disclose_after_the_caller_expires() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let tmp = tempfile::tempdir().unwrap();
    let world = TestStore::create(&tmp.path().join("expiry-after-commit.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    let invite = invitation(&world);
    service
        .canonical_session_held(world.key.clone(), invite.clone(), None, None, None)
        .await
        .unwrap();
    let end = Request {
        operation_id: "ends-before-expiry".into(),
        expected_revision: Some(0),
        action: Action::End {
            reason_code: 200,
            reason: "complete".into(),
        },
        ..invite
    };
    for checks_before_release in [2, 1] {
        // Fresh end checks the held pin on reservation and issue commit, its
        // one authorization (OPS-006); physical dispatch and the settlement
        // commit take no further check. Replay checks only the original.
        // Lose the same pin at disclosure in both cases.
        let calls = AtomicUsize::new(0);
        let answer = service
            .runtime_session_command(world.key.clone(), end.clone(), None, None, move || {
                calls.fetch_add(1, Ordering::SeqCst) < checks_before_release
            })
            .await;
        assert!(matches!(answer,Err(e) if e.code=="forbidden"));
        assert!(runtime
            .session_operation(&world.owner, &end.operation_id)
            .is_some());
        let facts = runtime
            .durable
            .read(|r| r.session_recovery(0, 16))
            .await
            .unwrap()
            .value;
        verify_one_end(
            TestStore::after_assignments(&facts),
            &end.operation_id,
            world.conversation_k,
        );
    }
    let (record, _) = service
        .runtime_session_command(world.key.clone(), end.clone(), None, None, || true)
        .await
        .unwrap();
    assert_eq!(record.operation_id, end.operation_id);
    service.drain_canonical_runtime().await.unwrap();
}
