use super::*;
use std::future::{poll_fn, Future};
use std::task::Poll;

/// Force cancellation after submission but before the worker can answer.
/// An ordered read proves that the transaction has committed while nobody
/// is waiting. The original task alone can still receive that exact result.
async fn disconnect<T>(db: &durable::Durable, job: &mut Pending<T>) {
    let (go, released) = std::sync::mpsc::channel();
    let previous = db
        .try_write(move |_| {
            released
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            Ok(())
        })
        .unwrap();
    {
        let mut listener = Box::pin(job.wait());
        poll_fn(|cx| {
            assert!(listener.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    go.send(()).unwrap();
    previous.wait().await.unwrap();
    db.read(|_| Ok(())).await.unwrap();
}

#[test]
fn cancelled_waiter_preserves_the_exact_issuer_and_one_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("member.sqlite");
    let other = dir.path().join("foreign.sqlite");
    let world = TestStore::create(&path);
    let foreign = TestStore::create(&other);
    let request = setup(&world);
    let alternate = setup(&foreign);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let writer = |path: &std::path::Path, owner: &str| {
        let db = Arc::new(durable::Durable::open(path, durable_open::test_config(7)).unwrap());
        durable_open::test_provision_as(&db, &rt, owner);
        db
    };
    let db = writer(&path, &world.owner);
    let second = writer(&other, &foreign.owner);
    let before = world.cursor();
    rt.block_on(async {
        let mut issued = request.clone().acceptance(&db, world.store.clone());
        disconnect(&db, &mut issued).await;
        let duplicate = request
            .acceptance(&db, world.store.clone())
            .wait()
            .await
            .unwrap();
        assert!(matches!(duplicate.value, Reservation::Replay(_)));
        let Reservation::New(open) = issued.wait().await.unwrap().value else {
            panic!()
        };
        assert!(issued.wait().await.is_err());
        let Reservation::New(there) = alternate
            .acceptance(&second, foreign.store.clone())
            .wait()
            .await
            .unwrap()
            .value
        else {
            panic!()
        };
        assert_eq!(there.op(), open.op());
        assert!(matches!(
            open.finish(&second, foreign.store.clone(), finish::Answer::Cancelled)
                .await,
            Err(durable::Error::Conflict(_))
        ));
        let active = readiness::register(&open);
        let mut begin = open.begin();
        disconnect(&db, &mut begin).await;
        assert!(open.begun().is_err());
        begin.wait().await.unwrap();
        readiness::claim(&db, &open);
        active.committing().unwrap();
        let mut finish = open
            .ready(
                world.store.clone(),
                &readiness::observation(&open),
                &readiness::bindings(),
            )
            .unwrap();
        disconnect(&db, &mut finish).await;
        assert_eq!(
            finish.wait().await.unwrap().value.status().unwrap(),
            durable::Status::Succeeded
        );
        assert!(finish.wait().await.is_err());
    });
    assert_eq!(
        durable_open::test_stored(&second, &rt, "offer-1")
            .status()
            .unwrap(),
        durable::Status::Accepted
    );
    assert_eq!(world.operation_events(&before).len(), 2);
    Arc::try_unwrap(db).ok().unwrap().close();
    Arc::try_unwrap(second).ok().unwrap().close();
}
