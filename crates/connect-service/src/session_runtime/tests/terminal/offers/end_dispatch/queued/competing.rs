//! A late contender must fail before it acquires its own durable original.
use super::*;
use connect_protocol::transitions::OperationAction;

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
    let saved = world
        .store
        .execute_operation_action(
            guest.credential_id(),
            OperationAction::Get {
                operation_id: "accept".into(),
            },
        )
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
    let owner = runtime.session_owner.get().unwrap();
    let view = || {
        world
            .store
            .session_view(&world.key, &world.conversation, "session")
            .unwrap()
    };
    let before = view();
    let cursor = world.cursor();
    let (slot, ticket, pending) = wait_for_fence(&service, &issuer, &request, 200).await;
    let first = http(&service, &issuer, &request, 200).await;
    assert_eq!(first["state"], "committing");
    let (actor, competing) = if second_end {
        let mut another = request.clone();
        another["id"] = json!("competing");
        another["operation_id"] = json!("other-end");
        (&issuer, another)
    } else {
        (&guest, accept(&world, &request))
    };
    let (code, frames) = service
        .execute_canonical_http(actor.clone(), Envelope::from_value(competing).unwrap())
        .await
        .unwrap();
    assert_eq!(
        before,
        view(),
        "contender changed topology despite an active end fence"
    );
    if second_end {
        let keys = issuer.durable_keys.unwrap();
        let principal = connect_durable::PrincipalKey::new(
            connect_durable::TenantKey::new(keys.tenant),
            keys.principal,
        );
        let competing = runtime
            .durable
            .read(move |r| r.operation(principal, b"other-end"))
            .await
            .unwrap()
            .value;
        assert!(
            competing.is_none(),
            "competing end claimed a durable original"
        );
    } else {
        let absent = world
            .store
            .execute_operation_action(
                guest.credential_id(),
                OperationAction::Get {
                    operation_id: "accept".into(),
                },
            )
            .unwrap_err();
        assert_eq!(absent.code, "forbidden");
    }
    assert!(
        matches!(code, 403 | 409),
        "unexpected response {:?}",
        frames.envelopes
    );
    assert_eq!(frames.envelopes[0]["type"], "error");
    assert_eq!(http(&service, &issuer, &request, 200).await, first);
    let (_, held) = owner.release_for_record(slot, &ticket).unwrap();
    held.unwrap().committed();
    let completed = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed["record_id"], first["record_id"]);
    assert_eq!(completed["state"], "completed");
    assert_eq!(view().topology_revision, before.topology_revision + 1);
    assert_eq!(view().state, "ended");
    let events = world.operation_events(&cursor);
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|e| e["operation_id"] == "end"));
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
