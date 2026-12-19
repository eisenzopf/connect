//! Refusal after the end's private attempt is appended must discard it with
//! no physical teardown. The original ID must remain available without a
//! repair. Routed runtime end: the issue transaction appends the admission
//! and attempt pair, then its precommit check refuses before COMMIT.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_signal_rolls_back_end_acceptance_and_allows_the_same_id() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("rollback.sqlite"));
    let (service, invite) = routed(&world).await;
    let runtime = service.canonical_runtime.get().unwrap();
    let sid = rvoip_core::ids::SessionId::from_string(invite.session_id.clone());
    let room = runtime.core.session(&sid).expect("projected Core Session");
    let mut core = runtime.core.subscribe_events();
    let view = || {
        world
            .store
            .session_view(&world.key, &world.conversation, &invite.session_id)
            .unwrap()
    };
    let before = view();
    let opened = session_facts(runtime).await;
    assert_eq!(opened.len(), 1);
    let command = end_request(&invite, "rollback", before.topology_revision);
    // The fresh end checks the caller at the staged reservation (call 0) and
    // inside the issue transaction after its append (call 1). Refuse there.
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let refused = service
        .runtime_session_command(world.key.clone(), command.clone(), None, None, move || {
            counted.fetch_add(1, Ordering::SeqCst) < 1
        })
        .await;
    assert!(
        matches!(&refused, Err(e) if e.code == "forbidden"),
        "{:?}",
        refused.as_ref().err()
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "refused at the issue commit"
    );
    // Nothing committed: no private pair, no receipt and no teardown.
    assert_eq!(session_facts(runtime).await, opened);
    assert!(runtime
        .session_operation(&world.owner, &command.operation_id)
        .is_none());
    assert_eq!(view(), before);
    assert!(!runtime.session_fenced(&invite.session_id).unwrap());
    assert_eq!(core_ends(&mut core, &invite.session_id), 0);
    assert!(Arc::ptr_eq(&room, &runtime.core.session(&sid).unwrap()));
    assert!(matches!(
        room.try_read().unwrap().state,
        rvoip_core::SessionState::Initiating | rvoip_core::SessionState::Active
    ));

    // The same ID is a fresh original: one end, one teardown.
    let (record, projection) = service
        .runtime_session_command(world.key.clone(), command.clone(), None, None, || true)
        .await
        .unwrap();
    assert_eq!(record.operation_id, command.operation_id);
    assert_eq!(projection.session.state, "ended");
    assert_eq!(view().state, "ended");
    assert_eq!(view().topology_revision, before.topology_revision + 1);
    assert_eq!(core_ends(&mut core, &invite.session_id), 1);
    one_routed_end(&session_facts(runtime).await, &command.operation_id);
    service.drain_canonical_runtime().await.unwrap();
}
