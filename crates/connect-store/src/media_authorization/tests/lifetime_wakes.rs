use super::*;
use event_listener::Listener;

#[test]
fn original_lifetime_wakes_on_publish_withdraw_and_refresh_but_not_delivery() {
    let f = Fixture::new();
    let handle = f.register_hinted_for(
        &f.scope,
        std::slice::from_ref(&f.scope),
        Instant::now() + Duration::from_secs(10),
    );
    let published = handle.changes();
    let mut watcher = f.start();
    assert!(published.wait_timeout(Duration::from_secs(1)).is_some());
    let stamp = admit(&handle).stamp();
    let quiet = handle.changes();
    for _ in 0..1000 {
        assert!(handle.admit_original(stamp).unwrap().current());
    }
    assert!(quiet.wait_timeout(Duration::from_millis(20)).is_none());
    let withdrawn = handle.changes();
    let guard = f
        .manager
        .acquire(
            &[f.scope.write_scope()],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    assert!(withdrawn.wait_timeout(Duration::from_secs(1)).is_some());
    assert!(handle.admit_original(stamp).is_err());
    let renewed = handle.changes();
    f.revision.store(2, Ordering::Release);
    drop(guard);
    assert!(renewed.wait_timeout(Duration::from_secs(1)).is_some());
    let current = admit(&handle);
    assert_eq!(current.facts().revision, 2);
    assert!(handle.admit_original(stamp).is_err());
    drop(current);
    watcher.shutdown().unwrap();
}
