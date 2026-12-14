use super::*;
use crate::{Reconnect, StoreChange, StoreChangeSignal};

#[test]
fn seed_and_later_loss_are_targeted_and_duplicate_wakes_are_read_only() {
    let (f, _, origin) = started_fixture();
    let sid = origin.session_id();
    assert!(f
        .store
        .reconnect_seed("")
        .unwrap()
        .iter()
        .any(|id| id == sid));
    assert!(!f
        .store
        .reconnect_seed(sid)
        .unwrap()
        .iter()
        .any(|id| id == sid));
    let before = f.store.connection().unwrap().total_changes();
    for _ in 0..2 {
        assert_eq!(f.store.reconnect_turn(sid).unwrap(), Reconnect::Idle);
    }
    assert_eq!(before, f.store.connection().unwrap().total_changes());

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
    grace_loss(&f, &origin, false);
    assert!(receive.try_iter().any(|id| id == sid));
    let timer = f.store.reconnect_turn(sid).unwrap();
    assert!(
        matches!(timer,Reconnect::At { millis, claim: false } if millis>chrono::Utc::now().timestamp_millis())
    );
    let after = f.store.connection().unwrap().total_changes();
    assert_eq!(f.store.reconnect_turn(sid).unwrap(), timer);
    assert_eq!(after, f.store.connection().unwrap().total_changes());
}

#[test]
fn expired_grace_waits_only_for_a_current_negotiation_and_restart_cannot_reuse_its_authority() {
    let (mut f, request, origin) = started_fixture();
    let sid = origin.session_id();
    pending_offer(&f, &request);
    grace_loss(&f, &origin, true);
    assert!(
        matches!(f.store.reconnect_turn(sid).unwrap(),Reconnect::At{millis,claim:true} if millis>chrono::Utc::now().timestamp_millis())
    );
    // Another fresh offer cannot use the old negotiation's authority.
    let c = f.store.connection().unwrap();
    assert_eq!(
        crate::session_reconnect::permit_offer(&c, &f.store, sid)
            .unwrap_err()
            .code,
        "conflict"
    );
    drop(c);
    f.store.runtime_epoch = "controlled-new-runtime".into();
    assert!(f
        .store
        .reconnect_seed("")
        .unwrap()
        .iter()
        .any(|id| id == sid));
    assert_eq!(
        f.store.reconnect_turn(sid).unwrap(),
        Reconnect::Ended {
            conversation: origin.conversation_id().into()
        }
    );
    assert_eq!(f.store.reconnect_turn(sid).unwrap(), Reconnect::Idle);
    let before = f.store.connection().unwrap().total_changes();
    assert_eq!(
        f.store.reconnect_observation(sid).unwrap(),
        (Reconnect::Idle, Some(origin.conversation_id().into()))
    );
    assert_eq!(
        f.store.reconnect_observation("absent").unwrap(),
        (Reconnect::Idle, None)
    );
    assert_eq!(f.store.connection().unwrap().total_changes(), before);
    assert_eq!(f.count("session_terminal_facts"), 1);
}
