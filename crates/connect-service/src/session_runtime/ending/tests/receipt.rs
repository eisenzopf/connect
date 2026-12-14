//! Stop the registered control worker after the writer publishes its receipt
//! and before its original continuation can install any physical fence.
use super::*;
use crate::{session_runtime::durable_sink::OperationKey, Service};
use std::{
    future::Future,
    sync::mpsc,
    task::{Context, Waker},
    time::Duration,
};
use tokio::time::{timeout, Instant};

const LIMIT: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "current_thread")]
async fn end_dispatch_lost_commit_receiver_keeps_one_undelivered_signal_fenced() {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("lost-receipt.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    let runtime = service.canonical_runtime.get().unwrap();
    runtime.ensure_session_owner();
    let writer = &runtime.durable;
    let keys = provision(&world.store, writer, &world.owner).await.unwrap();
    let invite = invitation(&world);
    service
        .canonical_session_held(world.key.clone(), invite.clone(), None, None, None)
        .await
        .unwrap();
    let before = world
        .store
        .session_view(&world.key, &world.conversation, "solo")
        .unwrap();
    let request = Request {
        operation_id: "end".into(),
        expected_revision: Some(before.topology_revision),
        action: Action::End {
            reason_code: 200,
            reason: "cleared".into(),
        },
        ..invite
    };
    let key = OperationKey {
        operation: request.operation_id.clone(),
        owner: world.owner.clone(),
        tenant: world
            .store
            .identity_durable_keys(&world.owner)
            .unwrap()
            .tenant_id,
        keys,
    };
    let cursor = world.cursor();
    let grant = world
        .store
        .session_end_projection(&world.key, request.clone(), None)
        .unwrap();
    let principal = grant.principal();
    let job = dispatch::Dispatch {
        key: key.clone(),
        credential: world.key.clone(),
        request: request.clone(),
        peer: None,
        cutoff: Instant::now() + LIMIT * 3,
    };

    // Park the ordered writer so the worker's first poll must leave its
    // acceptance queued with the original control future pending.
    let (blocked, parked) = tokio::sync::oneshot::channel();
    let (resume, resumed) = mpsc::channel();
    let gate = writer
        .try_write(move |_| {
            blocked.send(()).unwrap();
            resumed.recv_timeout(LIMIT * 2).unwrap();
            Ok(())
        })
        .unwrap();
    timeout(LIMIT, parked).await.unwrap().unwrap();
    let first = runtime.issued_control_polls_for_test() + 1;
    let mut response = Box::pin(job.submit(runtime, grant));
    assert!(response
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
    timeout(LIMIT, async {
        while runtime.issued_control_polls_for_test() != first
            || runtime
                .operational_resources()
                .is_none_or(|r| r.owned_tasks != 1)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(runtime.work.lock().unwrap().len(), 1);

    // Queue an independent read behind the acceptance. Until abort_all
    // there is no await on this single-thread scheduler, so only the
    // dedicated writer can advance, including delivery of its receipt.
    let (sent, committed) = mpsc::channel();
    let mut witness = Box::pin(writer.read(move |reads| {
        sent.send(reads.operation(principal, b"end")?).unwrap();
        Ok(())
    }));
    assert!(witness
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
    resume.send(()).unwrap();
    let original = committed.recv_timeout(LIMIT).unwrap().unwrap();
    assert_eq!(original.state, durable::OperationState::Committing);
    runtime.work.lock().unwrap().abort_all();
    assert!(timeout(LIMIT, response).await.unwrap().is_err());
    witness.await.unwrap();
    gate.wait().await.unwrap();
    assert_eq!(runtime.issued_control_polls_for_test(), first);
    assert!(!runtime.stop.is_cancelled());

    // A dropped grant must free the Store authority. Original replay still
    // resolves after the drop, while a fresh ID must not see a live turn.
    let owner = runtime.clone();
    let store = world.store.clone();
    let credential = world.key.clone();
    let record = tokio::task::spawn_blocking(move || {
        let replay = admit(&owner, &key, "solo", || {
            store.session_end_projection(&credential, request.clone(), None)
        })
        .unwrap();
        let Input::Replay(saved) = replay else {
            panic!("committed Session end lost its identity")
        };
        let other = OperationKey {
            operation: "competing".into(),
            ..key
        };
        let next = Request {
            operation_id: other.operation.clone(),
            ..request
        };
        let fresh = store
            .session_end_projection(&credential, next, None)
            .unwrap();
        assert!(admit(&owner, &other, "solo", || Ok(fresh)).is_err());
        saved.record
    })
    .await
    .unwrap();
    assert_eq!(record.record_id, writer.ids().encode(original.op));
    assert_eq!(
        record.state,
        connect_protocol::transitions::OperationState::Committing
    );
    assert!(runtime.session_fenced("solo").unwrap());
    let effects = writer.read(|r| r.unfinished_effects()).await.unwrap().value;
    let [effect] = effects.as_slice() else {
        panic!("expected only the original DeviceSignal")
    };
    assert_eq!(effect.op, original.op);
    assert_eq!(effect.provider, durable::Provider::DeviceSignal);
    assert_eq!(effect.state, durable::EffectState::Submitting);
    assert_eq!(world.operation_events(&cursor).len(), 1);
    assert_eq!(
        world
            .store
            .session_view(&world.key, &world.conversation, "solo")
            .unwrap(),
        before
    );
    assert!(
        service.drain_canonical_runtime().await.is_err(),
        "worker loss must fail the drain"
    );
}
