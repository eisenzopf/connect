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
