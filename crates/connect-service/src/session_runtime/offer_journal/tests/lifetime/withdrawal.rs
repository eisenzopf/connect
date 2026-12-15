//! Pause the writer *after* the caller has resolved the real audience.
//! A withdrawn Session can still record facts, never another admission or IO.
use super::*;
use std::future::{poll_fn, Future};
use std::task::Poll;
use std::time::Duration;

async fn withdraw_queued<T>(world: &TestStore, db: &Arc<durable::Durable>, mut job: Pending<T>) {
    let before = db.read(|r| r.session_recovery(0, 32)).await.unwrap().value;
    assert!(before.len() < 32);
    let (started, parked) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let prior = db
        .try_write(move |_| {
            started.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })
        .unwrap();
    parked.await.unwrap();
    {
        let mut submit = Box::pin(job.wait());
        poll_fn(|cx| {
            assert!(submit.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    world.store.withdraw_runtime_roster("session").unwrap();
    release.send(()).unwrap();
    prior.wait().await.unwrap();
    assert!(matches!(
        job.wait().await,
        Err(durable::Error::Forbidden("withdrawn Session commit"))
    ));
    assert_eq!(
        db.read(|r| r.session_recovery(0, 32)).await.unwrap().value,
        before
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_signed_offer_cannot_reserve_or_issue_after_roster_withdrawal() {
    for issue in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let world = TestStore::create(&dir.path().join("withdraw.sqlite"));
        let store = world.store.clone();
        let db = Arc::new(durable_open::open_for_store(&store, true).unwrap());
        store.bind_session_writer(&db).unwrap();
        let (prepared, proof, _, _) = planned(&world, &db).await;
        let input = Admission::from_signed(&prepared, proof.expires_at()).unwrap();
        let owner = input.owner;
        let mut pending = input.acceptance(&db, store.clone());
        if !issue {
            withdraw_queued(&world, &db, pending).await;
            assert!(db
                .read(move |r| r.operation(owner, b"offer-1"))
                .await
                .unwrap()
                .value
                .is_none());
            continue;
        }
        let Reservation::New(open) = pending.wait().await.unwrap().value else {
            panic!("expected a fresh offer");
        };
        let _active = readiness::register_for(&open, prepared.session_tenant().unwrap());
        withdraw_queued(&world, &db, open.begin()).await;
        assert!(open.begun().is_err());
        // A refused attempt never left the process. The committed original
        // can still be closed definitively after authority was lost.
        let result = open
            .settle(store, OfferOutcome::Refused)
            .unwrap()
            .wait()
            .await
            .unwrap()
            .value;
        assert_eq!(
            result.status().unwrap(),
            durable::Status::Failed(durable::FailureCode::Refused)
        );
        assert_eq!(result.revision, 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_signed_control_cannot_issue_after_roster_withdrawal() {
    use connect_protocol::native_streams::{Command, Intent};
    let dir = tempfile::tempdir().unwrap();
    let world = TestStore::create(&dir.path().join("withdraw-control.sqlite"));
    let store = world.store.clone();
    let db = Arc::new(durable_open::open_for_store(&store, true).unwrap());
    store.bind_session_writer(&db).unwrap();
    let (lease, mut signed) = publication::activate(&world, &db).await;
    signed.command = PeerCommand::NativeStream(Intent {
        command: Command::Update,
        operation_id: "withdraw-quality".into(),
        conversation_id: world.conversation.clone(),
        session_id: "session".into(),
        connection_id: lease.origin().connection_id().into(),
        by_participant: None,
        expected_revision: Some(2),
        payload: json!({"action":"quality","quality_interval_ms":900}),
    });
    let proof = store
        .admit_session_control_peer(&signed, &AuthorityWait::new(Duration::from_secs(2)), None)
        .unwrap()
        .unwrap();
    let plan = store.prepare_session_control(&proof).unwrap();
    let _slot = plan.reserve(&store, &proof).unwrap();
    let input = Admission::control(&plan).unwrap();
    let Reservation::New(open) = input.reserve(&db, store.clone()).await.unwrap().value else {
        panic!("expected a fresh control");
    };
    let _active = readiness::register_for(&open, plan.tenant());
    withdraw_queued(&world, &db, open.begin()).await;
    assert!(open.begun().is_err());
    assert!(!open.issued_control());
    assert!(!proof.current());
}
