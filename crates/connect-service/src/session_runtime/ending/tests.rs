//! Use a real shared Store and durable file, then reopen with a different
//! process epoch. The client event reader must see just the original facts.
use super::*;
use crate::session_runtime::{
    durable_keys::provision,
    durable_open::{test_config, TestStore},
};
use connect_protocol::{Operation, Outcome};
use serde_json::json;

fn open(path: &std::path::Path, epoch: u64) -> durable::Durable {
    durable::Durable::open(path, test_config(epoch)).unwrap()
}

mod event_order;
mod local;
mod physical;
#[cfg(feature = "test-support")]
mod receipt;
mod restart_fence;
mod rollback;
mod session_history;
mod withdrawn;

fn invitation(world: &TestStore) -> Request {
    Request {
        operation_id: "open".into(),
        conversation_id: world.conversation.clone(),
        session_id: "solo".into(),
        expected_revision: None,
        by_participant: None,
        action: Action::Invite {
            participants: vec![],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    }
}

/// The routed Session host on `world`, with the solo Session opened and
/// projected into Core. Session commands run in the Rust runtime.
async fn routed(world: &TestStore) -> (Arc<crate::Service>, Request) {
    let service = crate::Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    runtime.ensure_session_owner();
    provision(&world.store, &runtime.durable, &world.owner)
        .await
        .unwrap();
    let invite = invitation(world);
    service
        .canonical_session_held(world.key.clone(), invite.clone(), None, None, None)
        .await
        .unwrap();
    (service, invite)
}

/// Stop this process's runtime, reopen the same files and recover.
async fn restart(
    service: Arc<crate::Service>,
    world: TestStore,
) -> (Arc<crate::Service>, TestStore) {
    let epoch = service
        .canonical_runtime
        .get()
        .unwrap()
        .durable
        .owner_epoch();
    service.drain_canonical_runtime().await.unwrap();
    drop(service);
    let world = world.reopen();
    let service = crate::Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    assert_ne!(runtime.durable.owner_epoch(), epoch, "a new process epoch");
    runtime.ensure_session_owner();
    runtime.activate_memberships().await.unwrap();
    (service, world)
}

fn end_request(invite: &Request, operation: &str, revision: u64) -> Request {
    Request {
        operation_id: operation.into(),
        expected_revision: Some(revision),
        action: Action::End {
            reason_code: 200,
            reason: "cleared".into(),
        },
        ..invite.clone()
    }
}

/// Every Session journal fact after the two identity assignments.
async fn session_facts(
    runtime: &crate::canonical_runtime::Runtime,
) -> Vec<connect_durable::session_journal::Entry> {
    let facts = runtime
        .durable
        .read(|r| r.session_recovery(0, 64))
        .await
        .unwrap()
        .value;
    TestStore::after_assignments(&facts).to_vec()
}

/// The routed end's exact journal shape: the Session opening, then one
/// private admission and attempt pair, then the single terminal settlement.
fn one_routed_end(facts: &[connect_durable::session_journal::Entry], operation: &str) {
    use connect_durable::session_journal::Phase;
    let [open, admission, attempt, ended] = facts else {
        panic!(
            "expected one opening and one end, got {} facts",
            facts.len()
        )
    };
    assert!(
        matches!(&open.fact.phase, Phase::Immediate { mutation_id, .. } if mutation_id == "open")
    );
    assert!(
        matches!(&admission.fact.phase, Phase::Admission { mutation_id, .. } if mutation_id == operation)
    );
    assert!(
        matches!(attempt.fact.phase, Phase::Attempt { original_seq } if original_seq == admission.seq)
    );
    assert!(
        matches!(ended.fact.phase, Phase::Settlement { original_seq, attempt_seq, terminal: true }
        if original_seq == admission.seq && attempt_seq == attempt.seq)
    );
}

/// Count the Core teardowns (physical dispatches) of `session` so far.
fn core_ends(
    events: &mut tokio::sync::broadcast::Receiver<rvoip_core::Event>,
    session: &str,
) -> usize {
    let mut ended = 0;
    loop {
        match events.try_recv() {
            Ok(rvoip_core::Event::SessionEnded { session_id, .. })
                if session_id.as_str() == session =>
            {
                ended += 1
            }
            Ok(_) => {}
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => return ended,
            Err(error) => panic!("Core event stream {error:?}"),
        }
    }
}

/// Commit an end's private issue pair, then stop this process before any
/// physical teardown: an issued but unsettled end. Returns every Session
/// fact after the issue.
async fn interrupt_after_issue(
    service: &Arc<crate::Service>,
    world: &TestStore,
    command: &Request,
) -> Vec<connect_durable::session_journal::Entry> {
    use connect_durable::session_journal::Phase;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let runtime = service.canonical_runtime.get().unwrap().clone();
    let mut core = runtime.core.subscribe_events();
    let before = session_facts(&runtime).await;
    // The second caller check runs inside the issue transaction. Stopping
    // there commits the attempt and refuses every later turn and dispatch.
    let stop = runtime.stop.clone();
    let calls = AtomicUsize::new(0);
    let interrupted = service
        .runtime_session_command(world.key.clone(), command.clone(), None, None, move || {
            if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                stop.cancel();
            }
            true
        })
        .await;
    assert!(
        interrupted.is_err(),
        "the interrupted end reported an outcome"
    );
    let issued = session_facts(&runtime).await;
    let [prior @ .., admission, attempt] = issued.as_slice() else {
        panic!("expected the private issue pair")
    };
    assert_eq!(prior, before.as_slice());
    assert!(
        matches!(&admission.fact.phase, Phase::Admission { mutation_id, .. } if *mutation_id == command.operation_id)
    );
    assert!(
        matches!(attempt.fact.phase, Phase::Attempt { original_seq } if original_seq == admission.seq)
    );
    // Never dispatched: Core still holds the live Session.
    assert_eq!(core_ends(&mut core, &command.session_id), 0);
    let sid = rvoip_core::ids::SessionId::from_string(command.session_id.clone());
    assert!(matches!(
        runtime
            .core
            .session(&sid)
            .unwrap()
            .try_read()
            .unwrap()
            .state,
        rvoip_core::SessionState::Initiating | rvoip_core::SessionState::Active
    ));
    issued
}

/// The recovery resolver's end state for in-process Core media: the restart
/// itself proves release, so the issued attempt is settled exactly once
/// (OPS-007) with no new admission or attempt and no re-dispatch (OPS-004).
fn recovered_end(
    facts: &[connect_durable::session_journal::Entry],
    issued: &[connect_durable::session_journal::Entry],
) {
    use connect_durable::session_journal::Phase;
    let [.., admission, attempt] = issued else {
        unreachable!()
    };
    assert!(
        facts.len() == issued.len() + 1 && facts[..issued.len()] == *issued,
        "the issued in-process end was not settled once at recovery: {} facts after the issue pair, expected 1",
        facts.len().saturating_sub(issued.len())
    );
    assert!(
        matches!(facts[issued.len()].fact.phase, Phase::Settlement { original_seq, attempt_seq, terminal: true }
        if original_seq == admission.seq && attempt_seq == attempt.seq)
    );
}

/// Restart report (routed end). An issued but unsettled in-process end is
/// settled by recovery, and its bound original then reports that outcome on
/// both later boots: the same record, no new journal fact and no Core
/// teardown. A changed command under that ID still conflicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_reports_the_bound_end_original_without_another_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("ending.sqlite"));
    let (service, invite) = routed(&world).await;
    let before = world
        .store
        .session_view(&world.key, &world.conversation, "solo")
        .unwrap();
    let end = end_request(&invite, "end-original", before.topology_revision);
    let issued = interrupt_after_issue(&service, &world, &end).await;
    let sid = rvoip_core::ids::SessionId::from_string("solo");
    let (mut service, mut world) = (service, world);
    let mut reported = None;
    for _ in 0..2 {
        (service, world) = restart(service, world).await;
        let runtime = service.canonical_runtime.get().unwrap().clone();
        let mut core = runtime.core.subscribe_events();
        recovered_end(&session_facts(&runtime).await, &issued);
        let (record, projection) = service
            .runtime_session_command(world.key.clone(), end.clone(), None, None, || true)
            .await
            .unwrap();
        assert_eq!(record.operation_id, "end-original");
        assert_eq!(projection.session.state, "ended");
        if let Some(previous) = reported.replace(record.clone()) {
            assert_eq!(previous, record);
        }
        assert!(runtime
            .session_operation(&world.owner, "end-original")
            .is_some());
        let mut changed = end.clone();
        changed.action = Action::End {
            reason_code: 486,
            reason: "different".into(),
        };
        let conflict = service
            .runtime_session_command(world.key.clone(), changed, None, None, || true)
            .await;
        assert!(matches!(conflict, Err(e) if e.code == "conflict"));
        recovered_end(&session_facts(&runtime).await, &issued);
        assert_eq!(core_ends(&mut core, "solo"), 0);
        assert!(runtime.core.session(&sid).is_none());
        let view = world
            .store
            .session_view(&world.key, &world.conversation, "solo")
            .unwrap();
        assert_eq!(view.state, "ended");
        assert_eq!(view.topology_revision, before.topology_revision + 1);
    }
    service.drain_canonical_runtime().await.unwrap();
}
