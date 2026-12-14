//! Hold the exact physical worker until a concurrent command has completed.
use super::*;

fn change(world: &TestStore, id: &str, change: MembershipAction) {
    let revision = world
        .store
        .membership_snapshot(&world.key, &world.conversation)
        .unwrap()
        .revision;
    world
        .store
        .execute_membership(
            &world.key,
            MembershipRequest {
                operation_id: id.into(),
                conversation_id: world.conversation.clone(),
                expected_revision: revision,
                change,
            },
        )
        .unwrap();
}

async fn wait_for_fence(
    service: &Arc<Service>,
    issuer: &StoreCredentialBinding,
    request: &Value,
    response: u16,
) -> (SlotRef, Negotiation, tokio::task::JoinHandle<Value>) {
    let runtime = service.canonical_runtime.get().unwrap();
    let owner = runtime.session_owner.get().unwrap();
    let slot = owner
        .open(SessionKey {
            tenant: runtime.session_namespace.clone(),
            session: SessionId::new("session").unwrap(),
        })
        .unwrap();
    owner
        .turn(slot, |s| {
            s.project_permit(&p("alice"), 1).unwrap();
            s.project_permit(&p("bob"), 1).unwrap();
            s.attach(c("laptop"), p("alice")).unwrap();
            ((), Vec::new())
        })
        .unwrap();
    let stop = CancellationToken::new();
    let ticket = admit_with_stop(owner, slot, true, stop.clone());
    let mut pending = tokio::spawn({
        let (service, issuer, request) = (service.clone(), issuer.clone(), request.clone());
        async move { http(&service, &issuer, &request, response).await }
    });
    tokio::select! {
        early = &mut pending => panic!("end resolved before worker cancellation: {early:?}"),
        ready = tokio::time::timeout(Duration::from_secs(5), stop.cancelled()) => ready.unwrap(),
    }
    assert!(runtime.session_fenced("session").unwrap());
    (slot, ticket, pending)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_cannot_publish_after_issuer_removal_during_join() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("pending.sqlite"));
    let (service, peer, request) = setup(&world).await;
    let runtime = service.canonical_runtime.get().unwrap();
    let owner = runtime.session_owner.get().unwrap();
    let (_, issuer) = issue(&world, &peer.identity_id, Scope::operator()).await;
    let keys = issuer.durable_keys.unwrap();
    let principal = connect_durable::PrincipalKey::new(
        connect_durable::TenantKey::new(keys.tenant),
        keys.principal,
    );
    let (slot, ticket, pending) = wait_for_fence(&service, &issuer, &request, 403).await;
    let query = status(&world);
    let live = http(&service, &issuer, &query, 200).await;
    assert_eq!(live["state"], "committing");
    assert_eq!(
        http(&service, &issuer, &request, 200).await["record_id"],
        live["record_id"]
    );
    change(
        &world,
        "remove",
        MembershipAction::Remove {
            participant_id: peer.participant_id.clone(),
            reason: None,
        },
    );
    http(&service, &issuer, &query, 403).await;
    let (_, held) = owner.release_for_record(slot, &ticket).unwrap();
    held.unwrap().committed();
    tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    let row = runtime
        .durable
        .read(move |r| r.operation(principal, b"end"))
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(runtime.durable.ids().encode(row.op), live["record_id"]);
    assert_eq!(row.status().unwrap(), connect_durable::Status::Unknown);
    assert!(row.outcome.is_none());
    assert!(runtime.session_fenced("session").unwrap());
    change(
        &world,
        "rejoin",
        MembershipAction::Add {
            identity_id: peer.identity_id,
            kind: IdentityKind::Human,
            role: "guest".into(),
        },
    );
    http(&service, &issuer, &query, 403).await;
    http(&service, &issuer, &request, 403).await;
    runtime.stop.cancel();
}

mod competing;
