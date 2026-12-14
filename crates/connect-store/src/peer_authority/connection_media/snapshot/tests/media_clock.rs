use super::*;

#[test]
fn snapshot_seals_only_the_original_observer_and_clock() {
    let f = Fixture::new();
    let observation = f.store.packet_connections.observe().unwrap();
    let c = f.store.try_packet_connection(&observation).unwrap();
    let captured = version(&c, c.id()).unwrap();
    let another = f.store.try_packet_connection(&observation).unwrap();
    assert!(
        captured
            != Version {
                second: captured.second + 1,
                ..captured
            }
    );
    for changed in [
        Version {
            database: captured.database + 1,
            ..captured
        },
        Version {
            schema: captured.schema + 1,
            ..captured
        },
        Version {
            changes: captured.changes + 1,
            ..captured
        },
        Version {
            setup: captured.setup + 1,
            ..captured
        },
        Version {
            connection: another.id(),
            ..captured
        },
    ] {
        assert!(!captured.same_database(changed));
    }
    assert!(!Arc::ptr_eq(&new_metadata(), &new_metadata()));
    let real = crate::now();
    let clock = crate::test_clock::Clock::at(100);
    assert_eq!(crate::now(), 100);
    let panic = std::panic::catch_unwind(|| {
        let _nested = crate::test_clock::Clock::at(200);
        assert_eq!(crate::now(), 200);
        panic!("controlled scope unwinding");
    });
    assert!(panic.is_err());
    assert_eq!(crate::now(), 100);
    std::thread::scope(|scope| {
        scope
            .spawn(|| assert!(crate::now() >= real))
            .join()
            .unwrap()
    });
    drop(clock);
    assert!(crate::now() >= real);
}

#[test]
fn clock_edge_rejects_unsealed_pending_handoff_refusal_without_caching_authority() {
    let f = Fixture::new();
    let now = crate::now();
    let clock = crate::test_clock::Clock::at(now);
    let pending = || Error::new("handoff-pending", "The original handoff is unresolved");

    let unsealed = acquire::<usize>(&f.store, |_| {
        clock.set(now + 1);
        Err(pending())
    })
    .unwrap_err();
    assert_eq!(unsealed.code, "authority-busy");
    assert_eq!(
        unsealed.message,
        "Current packet state changed during refused resolution"
    );
    drop(f.store.try_acquire_authority(&[f.write]).unwrap());

    let sealed = acquire::<usize>(&f.store, |_| Err(pending())).unwrap_err();
    assert_eq!(sealed.code, "handoff-pending");
}
