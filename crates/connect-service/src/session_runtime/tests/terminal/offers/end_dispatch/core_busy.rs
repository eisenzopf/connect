//! An end that cannot read Core before its issue records nothing. An end
//! whose physical release is lost after its issue stays unknown: fenced,
//! never dispatched again, and without effect on a sibling Session.
use super::*;
use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
use rvoip_core::ids::SessionId as CoreId;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_retains_an_unknown_before_the_first_slot_and_allows_siblings() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("busy.sqlite"));
    let (service, peer, request) = setup(&world).await;
    let runtime = service.canonical_runtime.get().unwrap();
    let sid = CoreId::from_string("session");
    let original = runtime.core.session(&sid).unwrap();
    let state = original.try_read().unwrap().state;
    let mut core = runtime.core.subscribe_events();
    let (_, issuer) = issue(&world, &world.owner, Scope::operator()).await;
    let cursor = world.cursor();
    let view = || {
        world
            .store
            .session_view(&world.key, &world.conversation, "session")
            .unwrap()
    };
    let initial = view();

    // Core is busy before the issue: refuse at once and record nothing.
    let (acquired, locked) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let session = original.clone();
    let holder = std::thread::spawn(move || {
        let _guard = session.write().unwrap();
        acquired.send(()).unwrap();
        released.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    locked.await.unwrap();
    let answer =
        tokio::time::timeout(Duration::from_secs(5), refused(&service, &issuer, &request)).await;
    release.send(()).unwrap();
    holder.join().unwrap();
    answer.expect("the Core lock must not block a Session end");
    assert!(end_facts(&service, "end").await.is_empty());
    assert!(!runtime.session_fenced("session").unwrap());
    assert_eq!(original.try_read().unwrap().state, state);
    assert_eq!(view(), initial);

    // The refused ID was never claimed. Issue it now, then lose the witness
    // of its physical release: the outcome is unknown, not a clean end.
    let (slot, held, pending) =
        queued::wait_for_fence_with(&service, &issuer, &request, |status, _| {
            assert!(status >= 400, "an unproven release was reported as an end");
        })
        .await;
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    let unknown = end_facts(&service, "end").await;
    assert_issued(&unknown);
    assert_eq!(core_ends(&mut core, "session"), 1);

    // Acquire the same writer scopes afterwards. The retained denial must
    // not rely on a pinned Store authority guard.
    let scopes = [
        AuthorityScope::conversation(&world.conversation, AuthorityMode::Write).unwrap(),
        AuthorityScope::identity(&world.owner, AuthorityMode::Write).unwrap(),
        AuthorityScope::identity(&peer.identity_id, AuthorityMode::Write).unwrap(),
    ];
    let wait = AuthorityWait::new(Duration::from_secs(2));
    drop(world.store.acquire_authority(&scopes, &wait).unwrap());
    refused(&service, &issuer, &request).await;
    let mut competing = request.clone();
    competing["id"] = json!("other-id");
    competing["operation_id"] = json!("another-end");
    refused(&service, &issuer, &competing).await;
    let retained = |facts: Vec<Entry>| {
        assert_eq!(facts, unknown, "the original attempt changed");
        assert!(runtime.session_operation(&world.owner, "end").is_none());
        assert!(runtime.session_fenced("session").unwrap());
        assert_eq!(view(), initial);
        assert_eq!(ended_events(&world, &cursor), 0);
        let owner = runtime.session_owner.get().unwrap();
        assert!(!owner.read(slot, |s| s.can_release()).unwrap());
    };
    retained(end_facts(&service, "end").await);
    assert!(end_facts(&service, "another-end").await.is_empty());
    assert_eq!(core_ends(&mut core, "session"), 0, "dispatched twice");

    // The refused operation ID is reusable for a sibling under the same
    // issuer and Conversation. Its actual dispatch must run to completion.
    let sibling = Request {
        operation_id: "open-sibling".into(),
        session_id: "sibling".into(),
        conversation_id: world.conversation.clone(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    service
        .canonical_session_held(world.key.clone(), sibling, None, None, None)
        .await
        .unwrap();
    let sibling = world
        .store
        .session_view(&world.key, &world.conversation, "sibling")
        .unwrap();
    competing["id"] = json!("sibling-close");
    competing["sid"] = json!(sibling.id);
    competing["expected_revision"] = json!(sibling.topology_revision);
    let completed = http(&service, &issuer, &competing, 200).await;
    assert_eq!(completed["state"], "completed");
    assert_eq!(end_facts(&service, "another-end").await.len(), 3);
    assert_eq!(core_ends(&mut core, "sibling"), 1);
    refused(&service, &issuer, &request).await;
    retained(end_facts(&service, "end").await);
    runtime.stop.cancel();
}
