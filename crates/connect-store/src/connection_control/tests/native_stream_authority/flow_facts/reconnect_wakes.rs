use super::*;
use crate::{Reconnect, StoreChange, StoreChangeSignal};

#[test]
fn seed_and_later_loss_are_targeted_and_duplicate_wakes_are_read_only() {
    let (f, _, leases) = signal_fixture::native_pair();
    let origin = leases[0].origin();
    let sid = origin.session_id();
    let seeded = |after: &str| {
        let seed = f.store.reconnect_seed(after).unwrap();
        seed.iter().any(|id| id == sid)
    };
    assert!(seeded(""));
    assert!(!seeded(sid));
    let before = f.store.connection().unwrap().total_changes();
    for _ in 0..2 {
        assert_eq!(f.store.reconnect_turn(sid).unwrap(), Reconnect::Idle);
    }
    assert_eq!(
        f.store.reconnect_observation("absent").unwrap(),
        (Reconnect::Idle, None)
    );

    struct Input(std::sync::mpsc::Sender<String>);
    impl StoreChangeSignal for Input {
        fn changed(&self, change: &StoreChange) {
            if let StoreChange::SessionInput(s) = change {
                self.0.send(s.clone()).unwrap();
            }
        }
    }
    let (send, receive) = std::sync::mpsc::channel();
    let listener: std::sync::Arc<dyn StoreChangeSignal> = std::sync::Arc::new(Input(send));
    f.store.register_store_changes(&listener).unwrap();
    let wakes = || receive.try_iter().collect::<Vec<_>>();
    // The service hands a recorded flow straight to the Session owner, so the
    // Store wakes nobody for it. The exact connection's loss wakes the owner.
    let read = f.store.try_native_media_read(origin, None).unwrap();
    for _ in 0..2 {
        f.store
            .record_native_connection_flow(origin, &read, &observed(origin))
            .unwrap();
        assert!(wakes().is_empty());
        assert_eq!(ready(&f).len(), 1);
    }
    drop(read);
    leases[0].retire();
    assert_eq!(wakes(), [sid]);
    leases[0].retire();
    assert!(wakes().is_empty());
    assert_eq!(before, f.store.connection().unwrap().total_changes());
}
