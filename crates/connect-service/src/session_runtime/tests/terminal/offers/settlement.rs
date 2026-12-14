use super::*;
use connect_session_runtime::membership::EndFrom;

#[tokio::test]
async fn the_last_physical_release_is_not_the_last_retirement_commit() {
    for ready in [false, true] {
        for before in [false, true] {
            for lost in [false, true] {
                let root = CancellationToken::new();
                let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), root.clone());
                let slot = two_party(&owner);
                conversation(&owner, slot);
                let ticket = admit(&owner, slot, ready);
                let turn = owner
                    .read(slot, |s| {
                        s.model()
                            .session_end(EndFrom::Active, true, Some(1), 1)
                            .unwrap()
                    })
                    .unwrap();
                let release = || {
                    let (observed, held) = owner.release_for_record(slot, &ticket).unwrap();
                    assert!(matches!(observed, Observed::Applied(_)));
                    held.unwrap()
                };
                let pending = before.then(release);
                let (fence, joined) = owner.fence_for_record(slot, "room", 1, &turn).unwrap();
                let pending = pending.unwrap_or_else(release);
                assert!(owner.read(slot, |s| s.awaiting_terminal_commit()).unwrap());
                assert_eq!(owner.close(slot), Err(RuntimeError::Stale));
                let wait = joined.joined();
                tokio::pin!(wait);
                tokio::select! {biased;
                    result=&mut wait=>panic!("journal still held, got {result:?}"),
                    _=std::future::ready(())=>{}
                }
                if lost {
                    drop(pending)
                } else {
                    pending.committed()
                }
                let result = tokio::time::timeout(Duration::from_secs(1), &mut wait)
                    .await
                    .unwrap();
                if lost {
                    assert_eq!(result, Err(RuntimeError::Stale));
                    assert_eq!(owner.resolve(&key("s1")), Ok(slot));
                } else {
                    result.unwrap();
                    fence.commit().unwrap();
                    assert_eq!(owner.resolve(&key("s1")), Err(RuntimeError::UnknownSession));
                }
                root.cancel();
            }
        }
    }
}
