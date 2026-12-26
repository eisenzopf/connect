//! A late contender must fail before it acquires its own durable original.
use super::*;

fn accept(world: &TestStore, end: &Value) -> Value {
    json!({"v":2,"type":"session.accept","id":"accept","ts":chrono::Utc::now(),
        "cid":world.conversation,"sid":"session","operation_id":"accept",
        "expected_revision":end["expected_revision"],
        "payload":{"capabilities_answer":{"audio":["g.711-mu"]}}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_acceptance_is_valid_before_an_end_fence() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("valid.sqlite"));
    let (service, peer, request) = setup(&world).await;
    let (_, guest) = issue(&world, &peer.identity_id, Scope::operator()).await;
    let response = http(&service, &guest, &accept(&world, &request), 200).await;
    assert_eq!(response["state"], "completed");
    // Session operation records are owned by the Rust runtime view.
    let saved = service
        .canonical_runtime
        .get()
        .unwrap()
        .session_operation(&peer.identity_id, "accept")
        .unwrap();
    assert_eq!(saved.command_type, "session.accept");
    let after = world
        .store
        .session_view(&world.key, &world.conversation, "session")
        .unwrap();
    assert_eq!(
        after.topology_revision,
        request["expected_revision"].as_u64().unwrap() + 1
    );
    service.canonical_runtime.get().unwrap().stop.cancel();
}

async fn contender(second_end: bool) {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("contended.sqlite"));
    let (service, peer, request) = setup(&world).await;
    let (_, issuer) = issue(&world, &world.owner, Scope::operator()).await;
    let (_, guest) = issue(&world, &peer.identity_id, Scope::operator()).await;
    let runtime = service.canonical_runtime.get().unwrap();
    let view = || {
        world
            .store
            .session_view(&world.key, &world.conversation, "session")
            .unwrap()
    };
    let before = view();
    let cursor = world.cursor();
    let (_, held, pending) = wait_for_fence(&service, &issuer, &request, 200).await;
    let (actor, identity, operation, competing) = if second_end {
        let mut another = request.clone();
        another["id"] = json!("competing");
        another["operation_id"] = json!("other-end");
        (issuer.clone(), &world.owner, "other-end", another)
    } else {
        (guest, &peer.identity_id, "accept", accept(&world, &request))
    };
    // The contender waits for the first decision. It cannot decide anything
    // while the fence is held.
    let mut contender = tokio::spawn({
        let service = service.clone();
        async move { refused(&service, &actor, &competing).await }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(250), &mut contender)
            .await
            .is_err(),
        "contender resolved before the end it depends on"
    );
    assert_eq!(
        before,
        view(),
        "contender changed topology despite an active end fence"
    );
    assert!(end_facts(&service, operation).await.is_empty());
    assert_issued(&end_facts(&service, "end").await);
    held.committed();
    let completed = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed["state"], "completed");
    let (code, body) = tokio::time::timeout(Duration::from_secs(5), contender)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(code, 403 | 409),
        "unexpected response {code} {body}"
    );
    // The refused contender never claimed an original of its own.
    assert!(runtime.session_operation(identity, operation).is_none());
    assert!(end_facts(&service, operation).await.is_empty());
    assert_eq!(http(&service, &issuer, &request, 200).await, completed);
    assert_eq!(end_facts(&service, "end").await.len(), 3);
    assert_eq!(view().topology_revision, before.topology_revision + 1);
    assert_eq!(view().state, "ended");
    assert_eq!(ended_events(&world, &cursor), 1);
    runtime.stop.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_fence_blocks_late_peer_acceptance_before_mutation() {
    contender(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_fence_blocks_a_distinct_end_before_mutation() {
    contender(true).await;
}
