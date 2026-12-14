//! Force the first metadata read to fail after the original DeviceSignal
//! commits but before a Rust Session slot can be fenced.
use super::*;
use connect_durable::{EffectState, Provider};
use connect_store::{AuthorityMode, AuthorityScope, AuthorityWait};
use rvoip_core::ids::SessionId as CoreId;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_retains_an_unknown_before_the_first_slot_and_allows_siblings() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("busy.sqlite"));
    let (service, peer, request) = setup(&world).await;
    let runtime = service.canonical_runtime.get().unwrap();
    let slots = runtime.session_owner.get().unwrap();
    let key = SessionKey {
        tenant: runtime.session_namespace.clone(),
        session: SessionId::new("session").unwrap(),
    };
    assert_eq!(slots.resolve(&key), Err(RuntimeError::UnknownSession));
    let sid = CoreId::from_string("session");
    let original = runtime.core.session(&sid).unwrap();
    let state = original.try_read().unwrap().state;
    let (_, issuer) = issue(&world, &world.owner, Scope::operator()).await;
    let cursor = world.cursor();
    let view = || {
        world
            .store
            .session_view(&world.key, &world.conversation, "session")
            .unwrap()
    };
    let initial = view();

    let first = Envelope::from_value(request.clone()).unwrap();
    let (acquired, locked) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let session = original.clone();
    let holder = std::thread::spawn(move || {
        let _guard = session.write().unwrap();
        acquired.send(()).unwrap();
        released.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    locked.await.unwrap();
    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        service.execute_canonical_http(issuer.clone(), first),
    )
    .await;
    release.send(()).unwrap();
    holder.join().unwrap();
    let (code, frames) = answer
        .expect("the Core lock must not block a Session end")
        .unwrap();
    assert_eq!(code, 200, "{:?}", frames.envelopes);
    assert_eq!(frames.envelopes[0]["type"], "operation.updated");
    let answer = frames.envelopes[0]["payload"].clone();
    assert_eq!(answer["state"], "unknown");
    assert!(answer.get("result").is_none());

    // Acquire the same writer scopes after the lock has gone away.
    // The retained denial must not rely on a pinned Store authority guard.
    let scopes = [
        AuthorityScope::conversation(&world.conversation, AuthorityMode::Write).unwrap(),
        AuthorityScope::identity(&world.owner, AuthorityMode::Write).unwrap(),
        AuthorityScope::identity(&peer.identity_id, AuthorityMode::Write).unwrap(),
    ];
    let wait = AuthorityWait::new(Duration::from_secs(2));
    drop(world.store.acquire_authority(&scopes, &wait).unwrap());
    #[cfg(feature = "test-support")]
    let issued = runtime.issued_control_polls_for_test();
    assert_eq!(http(&service, &issuer, &request, 200).await, answer);
    let observed = http(&service, &issuer, &status(&world), 200).await;
    assert_eq!(observed["record_id"], answer["record_id"]);
    assert_eq!(observed["state"], "unknown");
    let writer = &runtime.durable;
    let effects = writer.read(|r| r.unfinished_effects()).await.unwrap().value;
    let [effect] = effects.as_slice() else {
        panic!("expected one outstanding DeviceSignal")
    };
    assert_eq!(effect.provider, Provider::DeviceSignal);
    assert_eq!(effect.state, EffectState::Unknown);
    assert_eq!(writer.ids().encode(effect.op), answer["record_id"]);
    let before = writer.counters().live_operations;
    let mut competing = request.clone();
    competing["id"] = json!("other-id");
    competing["operation_id"] = json!("another-end");
    let (code, batch) = service
        .execute_canonical_http(
            issuer.clone(),
            Envelope::from_value(competing.clone()).unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(code, 403 | 409), "{:?}", batch.envelopes);
    assert_eq!(batch.envelopes[0]["type"], "error");
    #[cfg(feature = "test-support")]
    assert_eq!(runtime.issued_control_polls_for_test(), issued);
    assert_eq!(writer.counters().live_operations, before);
    assert_eq!(
        writer.read(|r| r.unfinished_effects()).await.unwrap().value,
        effects
    );
    assert_eq!(view(), initial);
    assert_eq!(slots.resolve(&key), Err(RuntimeError::UnknownSession));
    assert!(runtime.session_fenced("session").unwrap());
    assert!(Arc::ptr_eq(&original, &runtime.core.session(&sid).unwrap()));
    assert_eq!(original.try_read().unwrap().state, state);
    let entries = world.operation_events(&cursor);
    assert_eq!(entries.len(), 2);
    assert!(entries.iter().all(|e| e["operation_id"] == "end"));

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
    assert_ne!(completed["record_id"], answer["record_id"]);
    #[cfg(feature = "test-support")]
    assert!(runtime.issued_control_polls_for_test() > issued);
    assert_eq!(http(&service, &issuer, &request, 200).await, answer);
    assert_eq!(view(), initial);
    assert!(runtime.session_fenced("session").unwrap());
    service.drain_canonical_runtime().await.unwrap();
}
