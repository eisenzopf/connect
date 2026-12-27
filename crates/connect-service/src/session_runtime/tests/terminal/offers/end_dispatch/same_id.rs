//! A second caller of the same end arrives while the first one is still
//! joining its physical release. Both use the HTTP dispatcher.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_id_waiter_recovers_the_original_when_the_session_closes_during_admission() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("same-id.sqlite"));
    let (service, _, request) = setup(&world).await;
    let (_, issuer) = issue(&world, &world.owner, Scope::operator()).await;
    let cursor = world.cursor();
    let runtime = service.canonical_runtime.get().unwrap();
    let mut core = runtime.core.subscribe_events();
    let (_, held, pending) = queued::wait_for_fence(&service, &issuer, &request, 200).await;
    let mut waiter = tokio::spawn({
        let (service, issuer, request) = (service.clone(), issuer.clone(), request.clone());
        async move { http(&service, &issuer, &request, 200).await }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(250), &mut waiter)
            .await
            .is_err(),
        "the waiter resolved before the original end"
    );
    assert_issued(&end_facts(&service, "end").await);
    held.committed();
    let answer = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer["state"], "completed");
    let recovered = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered, answer);
    assert_eq!(http(&service, &issuer, &request, 200).await, answer);
    // One admission, one dispatch and one result for all three calls.
    assert_eq!(end_facts(&service, "end").await.len(), 3);
    assert_eq!(ended_events(&world, &cursor), 1);
    assert_eq!(core_ends(&mut core, "session"), 1);
    runtime.stop.cancel();
}
