//! Independent Store coverage for the last public route. Replacement
//! settlement runs only in the installed server tests RTEST-1049/1050.
use super::*;

struct Retired<'a>(&'a crate::NativeOfferLease);
impl crate::NativeOfferRuntimeObservation for Retired<'_> {
    fn observe(&self) -> connect_protocol::Result<crate::NativeOfferObservation> {
        Ok(crate::NativeOfferObservation::Retired {
            runtime_connection_id: self.0.runtime_connection_id().into(),
            generation: self.0.generation(),
        })
    }
}

#[test]
fn a_last_native_appearance_keeps_its_lease_until_the_departure_writer_can_enter() {
    let (f, _, _, _, sources) = fixture_with_sources();
    let store = &f.store;
    let [sibling, departing] = sources.as_slice() else {
        panic!("native pair")
    };
    let appearance = appearance::Appearance::new(store, departing, true);
    let settle_departure = || {
        let leases = f.offers.lock().unwrap();
        let lease = leases
            .iter()
            .find(|lease| lease.runtime_connection_id() == departing.runtime_connection_id())
            .unwrap();
        assert_eq!(lease.generation(), departing.generation());
        store.try_settle_native_offer_cleanup(lease, &Retired(lease))
    };
    let held = store.try_native_media_read(sibling, None).unwrap();
    let before = Store::inspect_snapshot(store.path()).unwrap();
    assert_eq!(settle_departure().unwrap_err().code, "authority-busy");
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), before);
    assert!(held.current());
    assert!(appearance.active());
    drop(held);
    settle_departure().unwrap();
    appearance.retire(store, departing);
    assert!(!appearance.active());
    assert!(store
        .try_native_media_read(sibling, None)
        .unwrap()
        .current());
    let after = Store::inspect_snapshot(store.path()).unwrap();
    settle_departure().unwrap();
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), after);
}

/// The lease of one public connection, taken out of the fixture.
fn with_lease(
    f: &Fixture,
    origin: &crate::NativeMediaOrigin,
    run: impl FnOnce(&crate::NativeOfferLease),
) {
    let leases = f.offers.lock().unwrap();
    run(leases
        .iter()
        .find(|lease| lease.runtime_connection_id() == origin.runtime_connection_id())
        .unwrap());
}

/// A lease belongs to the Store that gave it. Another Store on the same file
/// can neither read the person's media nor end their connection with it.
#[test]
fn another_store_can_neither_read_the_media_nor_clean_up_the_offer_of_a_connection() {
    let (f, _, _, _, sources) = fixture_with_sources();
    let store = &f.store;
    let [sibling, departing] = sources.as_slice() else {
        panic!("native pair")
    };
    let other = Store::open_administration(store.path(), store.limits().clone()).unwrap();
    let before = Store::inspect_snapshot(store.path()).unwrap();
    assert!(other.try_native_media_read(departing, None).is_err());
    assert!(other
        .try_native_media_read(departing, Some(sibling))
        .is_err());
    with_lease(&f, departing, |lease| {
        let wait = || crate::AuthorityWait::new(std::time::Duration::from_millis(20));
        assert!(other
            .try_settle_native_offer_cleanup(lease, &Retired(lease))
            .is_err());
        assert!(other
            .settle_native_offer_cleanup_with_wait(lease, &Retired(lease), &wait())
            .is_err());
        assert!(other
            .settle_native_offer_cleanup(lease, &Retired(lease))
            .is_err());
        assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), before);
        assert!(store
            .try_native_media_read(departing, Some(sibling))
            .unwrap()
            .current());
        // The Store that gave the lease can.
        store
            .settle_native_offer_cleanup(lease, &Retired(lease))
            .unwrap();
    });
    assert_ne!(Store::inspect_snapshot(store.path()).unwrap(), before);
    assert!(store.try_native_media_read(departing, None).is_err());
}

/// Cleaning up after a connection waits for nobody who only reads another
/// conversation.
#[test]
fn cleaning_up_an_offer_does_not_wait_for_a_reader_of_another_conversation() {
    let (f, _, _, _, sources) = fixture_with_sources();
    let store = &f.store;
    let [sibling, departing] = sources.as_slice() else {
        panic!("native pair")
    };
    let connect_protocol::Outcome::Conversation(other) = store
        .execute(
            &f.keys[0],
            &Operation::Create {
                request_id: "another-conversation".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![]),
            },
        )
        .unwrap()
    else {
        panic!("a conversation")
    };
    let mut request = f.enrolled_request(0, "reader-of-another-conversation");
    request.command = crate::PeerCommand::Snapshot {
        conversation_id: other.id.clone(),
        query: connect_protocol::events::SnapshotQuery::default(),
    };
    let reader = f.admit(&request);
    with_lease(&f, departing, |lease| {
        store
            .try_settle_native_offer_cleanup(lease, &Retired(lease))
            .unwrap();
    });
    assert!(reader.current());
    assert!(store
        .conversation_snapshot_with_peer(
            &f.keys[0],
            &other.id,
            connect_protocol::events::SnapshotQuery::default(),
            Some(&reader),
        )
        .is_ok());
    assert!(store.try_native_media_read(departing, None).is_err());
    assert!(store
        .try_native_media_read(sibling, None)
        .unwrap()
        .current());
}
