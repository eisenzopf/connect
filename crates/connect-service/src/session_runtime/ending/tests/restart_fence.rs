//! Lose the process after an end's private attempt commits but before any
//! physical teardown. Routed runtime end with in-process Core media: the
//! restart itself proves release, so recovery settles the attempt once,
//! before any admission, on the first boot. The second boot changes nothing.
//! The attempt is never dispatched again (OPS-004) and the Session is not
//! left fenced forever (OPS-007). A refused issue on a sibling leaves nothing
//! to recover: its end is admitted once afterwards.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn sibling(world: &TestStore) -> Request {
    Request {
        operation_id: "open-sibling".into(),
        session_id: "sibling".into(),
        ..invitation(world)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_dispatch_recovers_its_fence_before_admission_across_two_restarts() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("restart.sqlite"));
    let (service, invite) = routed(&world).await;
    let runtime = service.canonical_runtime.get().unwrap().clone();
    service
        .canonical_session_held(world.key.clone(), sibling(&world), None, None, None)
        .await
        .unwrap();
    let view = |world: &TestStore, sid: &str| {
        world
            .store
            .session_view(&world.key, &world.conversation, sid)
            .unwrap()
    };
    let before = view(&world, "solo");
    let sibling_before = view(&world, "sibling");

    // Counter-case: the sibling's issue is refused inside its transaction.
    let calls = AtomicUsize::new(0);
    let sibling_end = end_request(&sibling(&world), "end-sibling", 0);
    let refused = service
        .runtime_session_command(
            world.key.clone(),
            sibling_end.clone(),
            None,
            None,
            move || calls.fetch_add(1, Ordering::SeqCst) < 1,
        )
        .await;
    assert!(
        matches!(&refused, Err(e) if e.code == "forbidden"),
        "{:?}",
        refused.as_ref().err()
    );
    // Only the two openings: the refused issue left no private pair.
    assert_eq!(session_facts(&runtime).await.len(), 2);
    drop(runtime);

    // The solo end's issue commits; the process stops before dispatch.
    let command = end_request(&invite, "end", before.topology_revision);
    let issued = interrupt_after_issue(&service, &world, &command).await;
    let sid = rvoip_core::ids::SessionId::from_string("solo");

    let (mut service, mut world) = (service, world);
    for _ in 0..2 {
        (service, world) = restart(service, world).await;
        let runtime = service.canonical_runtime.get().unwrap().clone();
        let mut core = runtime.core.subscribe_events();
        // Resolved before admission: activation alone settled the attempt
        // once, released the fence and published the end.
        recovered_end(&session_facts(&runtime).await, &issued);
        assert!(!runtime.session_fenced("solo").unwrap());
        let ended = view(&world, "solo");
        assert_eq!(ended.state, "ended");
        assert_eq!(ended.topology_revision, before.topology_revision + 1);
        // A competing end is refused against the ended Session and appends
        // nothing; no command reaches Core again.
        let mut other = command.clone();
        other.operation_id = "another-end".into();
        let refused = service
            .runtime_session_command(world.key.clone(), other, None, None, || true)
            .await;
        assert!(
            matches!(&refused, Err(e) if e.code == "conflict"),
            "{:?}",
            refused.as_ref().err()
        );
        recovered_end(&session_facts(&runtime).await, &issued);
        assert!(runtime
            .session_operation(&world.owner, "another-end")
            .is_none());
        assert_eq!(core_ends(&mut core, "solo"), 0);
        assert!(runtime.core.session(&sid).is_none());
        assert!(!runtime.session_fenced("sibling").unwrap());
        drop(runtime);
    }
    // The refused sibling issue left no fence: its end is admitted once.
    let runtime = service.canonical_runtime.get().unwrap().clone();
    let settled = session_facts(&runtime).await;
    let (record, projection) = service
        .runtime_session_command(world.key.clone(), sibling_end.clone(), None, None, || true)
        .await
        .unwrap();
    assert_eq!(record.operation_id, "end-sibling");
    assert_eq!(projection.session.state, "ended");
    assert_eq!(
        view(&world, "sibling").topology_revision,
        sibling_before.topology_revision + 1
    );
    assert_eq!(session_facts(&runtime).await.len(), settled.len() + 3);
    drop(runtime);
    service.drain_canonical_runtime().await.unwrap();
}
