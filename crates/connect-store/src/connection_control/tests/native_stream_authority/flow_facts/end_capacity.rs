//! The controlled Store observation creates an immutable join audience.
//! It does not assert that a physical adapter produced packets.
use super::*;
use crate::session_control::ending::budget::delivery_cost;

#[test]
fn teardown_reserves_every_left_delivery_and_the_departure_receipt() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let cost = |limit| {
        delivery_cost(
            &f.store.connection().unwrap(),
            origin.conversation_id(),
            origin.session_id(),
            limit,
        )
    };
    let (base, facts) = cost(u64::MAX).unwrap();
    assert!(base >= 2);
    assert_eq!(facts, 0);
    let read = f.store.try_native_media_read(&origin, None).unwrap();
    f.store
        .record_native_connection_flow(&origin, &read, &observed(&origin))
        .unwrap();
    let recipients=f.store.connection().unwrap().query_row("SELECT json_array_length(audience_json) FROM session_participant_facts WHERE session_id=?1 AND kind='session_participant_joined'",[origin.session_id()],|r|r.get::<_,u64>(0)).unwrap();
    assert!(recipients > 0);
    assert!(matches!(cost(1), Err(connect_durable::Error::Busy)));
    assert_eq!(cost(2).unwrap(), (base + recipients, 1));
}
