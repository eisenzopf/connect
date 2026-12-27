//! Stop the registered control worker after the writer commits an end's
//! private issue and before its original continuation can fence or dispatch.
use super::*;
use std::{
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Waker},
    time::Duration,
};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "current_thread")]
async fn end_dispatch_lost_commit_receiver_keeps_one_undelivered_signal_fenced() {
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("lost-receipt.sqlite"));
    let (service, invite) = routed(&world).await;
    let runtime = service.canonical_runtime.get().unwrap();
    let writer = &runtime.durable;
    let mut core = runtime.core.subscribe_events();
    let view = || {
        world
            .store
            .session_view(&world.key, &world.conversation, "solo")
            .unwrap()
    };
    let before = view();
    let request = end_request(&invite, "end", before.topology_revision);
    let opened = session_facts(runtime).await;
    let owned = || runtime.operational_resources().map(|r| r.owned_tasks);
    let idle = owned().unwrap();

    // Park the ordered writer so the worker's first poll must leave its
    // issue queued with the original control future pending.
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
    // The reservation takes the first caller check, the issue commit the
    // second. After the first, only the queued issue can suspend the worker.
    let checks = Arc::new(AtomicUsize::new(0));
    let count = checks.clone();
    let mut response = Box::pin(service.runtime_session_command(
        world.key.clone(),
        request.clone(),
        None,
        None,
        move || {
            count.fetch_add(1, Ordering::SeqCst);
            true
        },
    ));
    timeout(LIMIT, async {
        loop {
            assert!(response
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending());
            if checks.load(Ordering::SeqCst) == 1 && owned() == Some(idle + 1) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let polls = runtime.issued_control_polls_for_test();
    assert_eq!(runtime.work.lock().unwrap().len(), 1);

    // Queue an independent read behind the issue. Until abort_all there is
    // no await on this single-thread scheduler, so only the dedicated writer
    // can advance, including delivery of its receipt.
    let (sent, committed) = mpsc::channel();
    let mut witness = Box::pin(writer.read(move |reads| {
        sent.send(reads.session_recovery(0, 64)?).unwrap();
        Ok(())
    }));
    assert!(witness
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending());
    resume.send(()).unwrap();
    let issued = committed.recv_timeout(LIMIT).unwrap();
    let issued = TestStore::after_assignments(&issued).to_vec();
    runtime.work.lock().unwrap().abort_all();
    assert!(timeout(LIMIT, response).await.unwrap().is_err());
    witness.await.unwrap();
    gate.wait().await.unwrap();
    assert_eq!(runtime.issued_control_polls_for_test(), polls);
    assert_eq!(checks.load(Ordering::SeqCst), 2);
    assert!(!runtime.stop.is_cancelled());
    {
        use connect_durable::session_journal::Phase;
        let [prior @ .., admission, attempt] = issued.as_slice() else {
            panic!("expected the private issue pair")
        };
        assert_eq!(prior, opened.as_slice());
        assert!(
            matches!(&admission.fact.phase, Phase::Admission { mutation_id, .. } if mutation_id == "end")
        );
        assert!(
            matches!(attempt.fact.phase, Phase::Attempt { original_seq } if original_seq == admission.seq)
        );
    }

    // The committed issue keeps its Session. Neither the same ID nor another
    // end can issue again, no device can attach and nothing reads ended.
    let mut other = request.clone();
    other.operation_id = "competing".into();
    for command in [request, other] {
        let refused = timeout(
            LIMIT,
            service.runtime_session_command(world.key.clone(), command, None, None, || true),
        )
        .await
        .unwrap();
        assert!(refused.is_err(), "a lost end was issued again");
    }
    let owner = runtime.session_owner.get().unwrap();
    let slot = owner
        .resolve(&connect_session_runtime::SessionKey {
            tenant: runtime.session_namespace.clone(),
            session: connect_session_runtime::SessionId::new("solo").unwrap(),
        })
        .unwrap();
    assert!(owner.read(slot, |s| s.end_reserved()).unwrap());
    assert_eq!(session_facts(runtime).await, issued);
    assert!(runtime.session_operation(&world.owner, "end").is_none());
    assert_eq!(view(), before);
    assert_eq!(core_ends(&mut core, "solo"), 0);
    assert!(
        service.drain_canonical_runtime().await.is_err(),
        "worker loss must fail the drain"
    );
}
