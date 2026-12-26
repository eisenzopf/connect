//! Exercise an actual Core projection through the routed runtime end. The
//! fenced slot is kept from the physical teardown through the terminal
//! journal transaction; only that commit releases it and reads ended.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retain_the_fenced_slot_through_the_terminal_journal_transaction() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("end.sqlite"));
    let (service, invite) = routed(&world).await;
    let runtime = service.canonical_runtime.get().unwrap().clone();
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
    let command = end_request(&invite, "end", before.topology_revision);

    // At the issue commit (the caller's second check), queue a journal job
    // that holds the single durable writer. It runs right after the issue
    // commits, so the terminal Settlement cannot commit until released.
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (holding, started) = tokio::sync::oneshot::channel::<()>();
    let gate = std::sync::Mutex::new(Some((held, holding)));
    let journal = runtime.durable.clone();
    let calls = AtomicUsize::new(0);
    let end = tokio::spawn({
        let service = service.clone();
        let (key, command) = (world.key.clone(), command.clone());
        async move {
            service
                .runtime_session_command(key, command, None, None, move || {
                    if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                        let (held, holding) = gate.lock().unwrap().take().unwrap();
                        journal
                            .try_write_observed(
                                move |_| {
                                    let _ = holding.send(());
                                    held.recv_timeout(std::time::Duration::from_secs(10))
                                        .unwrap();
                                    Ok(())
                                },
                                |_| {},
                            )
                            .unwrap();
                    }
                    true
                })
                .await
        }
    });
    // The holder runs only after the issue committed. Then wait for the
    // actual Core teardown event, emitted after the fence was installed.
    started.await.unwrap();
    let ended = loop {
        match core.recv().await.unwrap() {
            rvoip_core::Event::SessionEnded { session_id, .. }
                if session_id.as_str() == invite.session_id =>
            {
                break session_id
            }
            _ => {}
        }
    };
    assert_eq!(ended.as_str(), invite.session_id);
    assert_eq!(
        room.try_read().unwrap().state,
        rvoip_core::SessionState::Ended
    );
    // Physically ended, terminal transaction not committed: the slot stays
    // fenced, nothing reads ended and no receipt or settlement exists.
    assert!(runtime.session_fenced(&invite.session_id).unwrap());
    assert!(runtime
        .require_open_session_turn(&invite.session_id)
        .is_err());
    assert_eq!(view(), before);
    assert!(runtime
        .session_operation(&world.owner, &command.operation_id)
        .is_none());
    assert!(!end.is_finished());

    release.send(()).unwrap();
    let (record, projection) = tokio::time::timeout(std::time::Duration::from_secs(5), end)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(projection.session.state, "ended");
    // The commit published the end and released the fence exactly once.
    let after = view();
    assert_eq!(after.state, "ended");
    assert_eq!(after.topology_revision, before.topology_revision + 1);
    assert!(!runtime.session_fenced(&invite.session_id).unwrap());
    one_routed_end(&session_facts(&runtime).await, &command.operation_id);
    // A replay reports the same original without another Core teardown.
    let (replayed, _) = service
        .runtime_session_command(world.key.clone(), command.clone(), None, None, || true)
        .await
        .unwrap();
    assert_eq!(replayed, record);
    assert_eq!(core_ends(&mut core, &invite.session_id), 0);
    one_routed_end(&session_facts(&runtime).await, &command.operation_id);
    drop(runtime);
    service.drain_canonical_runtime().await.unwrap();
}
