use super::*;
#[test]
fn same_slot_reopen_always_rederives_despite_equal_sql_counters() {
    let mut f = Fixture::new();
    let calls = std::cell::Cell::new(0);
    let latest = std::cell::Cell::new(None);
    let read = |f: &Fixture| {
        acquire_at(
            &f.store,
            |c, stamp| {
                calls.set(calls.get() + 1);
                latest.set(Some(stamp));
                f.derive(c)
            },
            |_| Ok(()),
        )
    };
    drop(read(&f).unwrap());
    let first = latest.get().unwrap();
    let old_address = {
        let c = f.store.packet_connections[0].lock().unwrap();
        &**c as *const Connection as usize
    };
    drop(f.packet_scope.take());
    assert!(f.store.reap_idle_packet_observers().unwrap());
    f.packet_scope = Some(f.store.retain_packet_observers().unwrap());
    let new_address = {
        let c = f.store.packet_connections[0].lock().unwrap();
        &**c as *const Connection as usize
    };
    assert_eq!(
        old_address, new_address,
        "same fixed slot stores the reopened Connection at the same address"
    );
    let before = calls.get();
    drop(read(&f).unwrap());
    let second = latest.get().unwrap();
    assert_eq!(
        first.database, second.database,
        "reopening an observer commits nothing"
    );
    assert_eq!(first.changes, second.changes);
    assert_ne!(
        first.connection, second.connection,
        "address/counter reuse cannot restore old observer identity"
    );
    assert!(
        calls.get() > before,
        "reopened observer must derive fresh current facts"
    );
    let writer = f.store.try_acquire_authority(&[f.write.clone()]).unwrap();
    assert!(matches!(acquire(&f.store,|c|f.derive(c)),Err(e) if e.code=="authority-busy"));
    drop(writer);
}
#[test]
fn last_scope_drop_during_file_admission_preserves_original_observer_until_reseal() {
    let mut f = Fixture::new();
    let scope = f.packet_scope.take().unwrap();
    let mut scope = Some(scope);
    let captured = std::cell::Cell::new(None);
    let (value, held) = acquire_with(
        &f.store,
        |c, version| {
            captured.set(Some(version.connection));
            f.derive(c)
        },
        |_| Ok(()),
        |scopes| {
            drop(scope.take());
            assert!(!f.store.reap_idle_packet_observers().unwrap());
            assert!(
                f.store.packet_connections.observe().is_err(),
                "a new operation cannot prolong an unowned generation"
            );
            f.store.try_acquire_authority(scopes)
        },
    )
    .unwrap();
    assert_eq!(value, 1);
    assert!(captured.get().is_some());
    // Actual resource close is driven only outside the returned fresh interval.
    drop(held);
    assert!(f.store.reap_idle_packet_observers().unwrap());
    assert!(f.store.try_acquire_authority(&[f.write]).is_ok());
}
