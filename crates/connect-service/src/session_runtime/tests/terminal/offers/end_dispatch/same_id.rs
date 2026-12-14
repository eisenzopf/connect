//! Stage the losing caller precisely between its first classification and
//! its acquisition of live authority. The winner uses the HTTP dispatcher.
use super::*;
use crate::session_runtime::{ending, replace_submit::Caller};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_id_waiter_recovers_the_original_when_the_session_closes_during_admission() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("same-id.sqlite"));
    let (service, _, request) = setup(&world).await;
    let (_, issuer) = issue(&world, &world.owner, Scope::operator()).await;
    let cursor = world.cursor();
    let runtime = service.canonical_runtime.get().unwrap().clone();
    let waiter = runtime.clone();
    let caller = Caller::of(issuer.credential_id(), &issuer);
    let operation = caller.key("end").unwrap();
    let command =
        crate::canonical_sessions::command(&Envelope::from_value(request.clone()).unwrap())
            .unwrap()
            .unwrap();
    let (arrived, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let pending = tokio::task::spawn_blocking(move || {
        ending::admit(&waiter, &operation, &command.session_id, || {
            arrived.send(()).unwrap();
            released.blocking_recv().unwrap();
            waiter
                .media
                .store
                .session_end_projection(&caller.credential, command.clone(), None)
        })
    });
    waiting.await.unwrap();
    let answer = http(&service, &issuer, &request, 200).await;
    assert_eq!(answer["state"], "completed");
    release.send(()).unwrap();
    let ending::Input::Replay(saved) = pending.await.unwrap().unwrap() else {
        panic!("a second dispatch was admitted");
    };
    assert_eq!(answer["record_id"], saved.scope.record);
    assert_eq!(http(&service, &issuer, &request, 200).await, answer);
    assert_eq!(world.operation_events(&cursor).len(), 2);
    runtime.stop.cancel();
}
