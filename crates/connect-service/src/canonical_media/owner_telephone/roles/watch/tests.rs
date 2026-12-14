use super::*;
use std::{
    pin::pin,
    task::{Context, Waker},
};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn release_after_old_retry_budget_projects_only_the_still_live_direction() {
    let scope = Arc::new(Mutex::new(()));
    let held = scope.clone().lock_owned().await;
    let veto = CancellationToken::new();
    let live = CancellationToken::new();
    let attempts = std::cell::Cell::new(0);
    let mut retained = pin!(serialized(scope.clone(), live.cancelled(), async {
        assert!(scope.try_lock().is_err());
        attempts.set(attempts.get() + 1);
    }));
    let mut revoked = pin!(serialized(scope.clone(), veto.cancelled(), async {
        panic!("a revoked waiter projected after release");
    }));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(retained.as_mut().poll(&mut cx).is_pending());
    assert!(revoked.as_mut().poll(&mut cx).is_pending());
    // Hold beyond the former 8+16+...+1024 ms retry budget. Neither waiter
    // needs another role notification in order to make progress on release.
    tokio::time::sleep(Duration::from_millis(2100)).await;
    assert_eq!(attempts.get(), 0);
    veto.cancel();
    drop(held);
    let (retained, revoked) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(retained, revoked)
    })
    .await
    .unwrap();
    assert!(retained.is_some() && revoked.is_none());
    assert_eq!(attempts.get(), 1);
    assert!(scope.try_lock().is_ok());
}

#[test]
fn dormant_watch_does_not_embed_a_projection_per_direction() {
    fn bytes<F: Future>(_: impl FnOnce(&'static Arc<Line>) -> F) -> usize {
        std::mem::size_of::<F>()
    }
    let dormant = bytes(follow);
    let active = bytes(|line| async move {
        let role = line.membership.telephone_role(true).unwrap();
        reissue(line, true, &role).await
    });
    eprintln!("dormant watcher {dormant} bytes, active projection {active} bytes");
    assert!(dormant < 1024 && dormant < active);
}
