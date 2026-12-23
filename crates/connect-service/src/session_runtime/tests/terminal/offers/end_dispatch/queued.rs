//! Hold the exact physical worker until a concurrent command has completed.
use super::*;
use crate::session_runtime::terminal::Retirement;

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

pub(super) async fn wait_for_fence(
    service: &Arc<Service>,
    issuer: &StoreCredentialBinding,
    request: &Value,
    response: u16,
) -> (SlotRef, Retirement, tokio::task::JoinHandle<Value>) {
    wait_for_fence_with(service, issuer, request, move |status, body| {
        assert_eq!(status, response, "{body}");
    })
    .await
}

/// Start `request` and return once its Session fence is installed and the
/// physical join waits for the held worker.
pub(super) async fn wait_for_fence_with(
    service: &Arc<Service>,
    issuer: &StoreCredentialBinding,
    request: &Value,
    check: impl FnOnce(u16, &Value) + Send + 'static,
) -> (SlotRef, Retirement, tokio::task::JoinHandle<Value>) {
    let runtime = service.canonical_runtime.get().unwrap();
    let owner = runtime.session_owner.get().unwrap();
    // The invitation already opened this Session's one owner.
    let slot = owner
        .resolve(&SessionKey {
            tenant: runtime.session_namespace.clone(),
            session: SessionId::new("session").unwrap(),
        })
        .unwrap();
    let (stop, held) = owner.hold_recording_for_close_test(slot);
    let mut pending = tokio::spawn({
        let (service, issuer, request) = (service.clone(), issuer.clone(), request.clone());
        async move {
            let (status, response) = service
                .execute_canonical_http(issuer, Envelope::from_value(request).unwrap())
                .await
                .unwrap();
            check(status, &response.envelopes[0]);
            response.envelopes[0]["payload"].clone()
        }
    });
    tokio::select! {
        early = &mut pending => panic!("end resolved before worker cancellation: {early:?}"),
        ready = tokio::time::timeout(Duration::from_secs(5), stop.cancelled()) => ready.unwrap(),
    }
    assert!(runtime.session_fenced("session").unwrap());
    assert_issued(&end_facts(service, "end").await);
    (slot, held, pending)
}

/// Remove `peer` and return once the runtime has fenced its appearance in
/// this Session, while the end still waits for the held worker.
async fn remove_during_join(
    service: &Arc<Service>,
    world: &TestStore,
    slot: SlotRef,
    peer: &MemberView,
) {
    let owner = service
        .canonical_runtime
        .get()
        .unwrap()
        .session_owner
        .get()
        .unwrap();
    owner.runtime.read_membership(slot, |_| ()).unwrap();
    change(
        world,
        "remove",
        MembershipAction::Remove {
            participant_id: peer.participant_id.clone(),
            reason: None,
        },
    );
    // The roster is unreadable from the fence until its removal commits.
    tokio::time::timeout(Duration::from_secs(5), async {
        while owner.runtime.read_membership(slot, |_| ()).is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the removal never fenced the Session");
}

/// The end commits its one public result after a removal during its join.
async fn settled_once(service: &Arc<Service>, world: &TestStore, audience: &[(i64, i64)]) {
    let runtime = service.canonical_runtime.get().unwrap();
    // The removal commits behind the end. Read after both are published.
    let host = &runtime.membership_writer().unwrap().host;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !host.snapshot_ready(&world.conversation) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the removal never finished behind the end");
    assert_settled(&end_facts(service, "end").await, audience);
    // The finished Session gives its slot back without a restart.
    tokio::time::timeout(Duration::from_secs(5), async {
        while runtime.session_fenced("session").unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the ended Session never released its slot");
    let view = world
        .store
        .session_view(&world.key, &world.conversation, "session")
        .unwrap();
    assert_eq!(view.state, "ended");
}

/// Losing the issuer during the join cannot undo a physical end (OPS-006,
/// ALIGN-008). The one result is recorded for the audience signed at issue,
/// and is never disclosed to the removed issuer or its later appearance.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_cannot_publish_after_issuer_removal_during_join() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("pending.sqlite"));
    let (service, peer, request) = setup(&world).await;
    let runtime = service.canonical_runtime.get().unwrap();
    let (_, issuer) = issue(&world, &peer.identity_id, Scope::operator()).await;
    let audience = [
        address(&world, &peer),
        address(&world, &member(&world, &world.owner)),
    ];
    let cursor = world.cursor();
    let (slot, held, pending) = wait_for_fence(&service, &issuer, &request, 403).await;
    let query = status(&world);
    remove_during_join(&service, &world, slot, &peer).await;
    http(&service, &issuer, &query, 403).await;
    // Nothing is published while the physical join is outstanding.
    assert!(!pending.is_finished());
    assert_issued(&end_facts(&service, "end").await);
    assert!(runtime
        .session_operation(&peer.identity_id, "end")
        .is_none());
    held.committed();
    tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    settled_once(&service, &world, &audience).await;
    assert_eq!(ended_events(&world, &cursor), 1);
    let original = end_facts(&service, "end").await;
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
    assert_eq!(end_facts(&service, "end").await, original);
    // The removal finished too: this Conversation still accepts commands.
    let next = Request {
        operation_id: "open-next".into(),
        conversation_id: world.conversation.clone(),
        session_id: "next".into(),
        expected_revision: None,
        by_participant: None,
        action: Action::Invite {
            participants: vec![],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    service
        .canonical_session_held(world.key.clone(), next, None, None, None)
        .await
        .unwrap();
    service.drain_canonical_runtime().await.unwrap();
}

/// Removing somebody else cannot take a completed physical end away from a
/// caller whose own authority is still current. The waiting call was admitted
/// under the earlier roster, so it is refused; the same ID, admitted again,
/// returns the one original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_completes_after_another_member_is_removed_during_join() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("bystander.sqlite"));
    let (service, peer, request) = setup(&world).await;
    let (_, issuer) = issue(&world, &world.owner, Scope::operator()).await;
    let audience = [
        address(&world, &peer),
        address(&world, &member(&world, &world.owner)),
    ];
    let (slot, held, pending) = wait_for_fence(&service, &issuer, &request, 403).await;
    remove_during_join(&service, &world, slot, &peer).await;
    held.committed();
    tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    settled_once(&service, &world, &audience).await;
    let original = end_facts(&service, "end").await;
    let answer = http(&service, &issuer, &request, 200).await;
    assert_eq!(answer["state"], "completed");
    assert_eq!(http(&service, &issuer, &request, 200).await, answer);
    assert_eq!(end_facts(&service, "end").await, original);
    service.drain_canonical_runtime().await.unwrap();
}

mod competing;
