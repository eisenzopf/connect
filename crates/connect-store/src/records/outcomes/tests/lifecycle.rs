//! Session terminal facts and record readiness have separate owners. Supply
//! confirmed terminal rosters, then read the durable record feed on restart.
use super::*;
use connect_protocol::{
    events::RecordAvailability,
    session_control::{Action, Request},
};
use std::collections::BTreeSet;

#[test]
fn invalid_terminal_snapshot_refuses_the_whole_append_instead_of_losing_the_fact() {
    let f = Fixture::new();
    let mut request = Request {
        operation_id: "end".into(),
        conversation_id: f.room.scope.conversation_id.clone(),
        session_id: "sess_record".into(),
        by_participant: None,
        expected_revision: Some(1),
        action: Action::End {
            reason_code: 200,
            reason: "x".repeat(513),
        },
    };
    assert!(request.normalize().is_err());
    let mut invalid = f.room.roster(&f.store, "ended", "finished");
    invalid.members[1].member.membership_epoch = 0;
    assert!(f.store.publish_runtime_roster(invalid).is_err());
    assert_eq!(f.store.record_ready_watermark().unwrap(), 0);
    assert!(f.store.pending_record_intents(1).unwrap().is_empty());
    f.end("ended", "finished");
    let original = f.pending();
    assert_eq!(original.snapshot["reason"], "finished");
    assert_eq!(original.snapshot["audience_count"], 2);
    assert_eq!(f.store.record_ready_watermark().unwrap(), 0);
    assert!(f.finalize(&original).unwrap());
    assert_eq!(f.store.record_ready_notices(0).unwrap().len(), 1);
}

#[test]
fn terminal_and_record_ready_cross_a_page_and_reopen_with_their_original_keys() {
    let mut f = Fixture::new();
    let mut originals = Vec::new();
    let mut previous = 0;
    for i in 0..18 {
        let sid = format!("sess_order_{i}");
        f.room.scope.session_id = sid.clone();
        f.end("ended", "finished");
        let original = f.pending();
        assert_eq!(original.scope.session_id, sid);
        assert_eq!(original.snapshot["state"], "ended");
        assert_eq!(original.snapshot["ended_at"], 200);
        assert_eq!(f.store.record_ready_watermark().unwrap(), previous);
        assert!(f.finalize(&original).unwrap());
        let seq = f.store.record_ready_watermark().unwrap();
        assert!(seq > previous);
        originals.push((seq, sid, original.uuid));
        previous = seq;
    }
    let after = originals[0].0;
    let before = f.store.record_ready_notices(after).unwrap();
    assert_eq!(before.len(), Store::LIFECYCLE_PAGE_SIZE);
    assert_eq!(before.last().unwrap().0, originals[16].0);
    let path = f.store.path().to_owned();
    drop(f.store);
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let mut rows = store.record_ready_notices(after).unwrap();
    assert_eq!(rows, before);
    rows.extend(store.record_ready_notices(originals[16].0).unwrap());
    assert!(store.record_ready_notices(previous).unwrap().is_empty());
    assert_eq!(store.record_ready_watermark().unwrap(), previous);
    assert_eq!(rows.len(), 17);
    let people = BTreeSet::from([f.room.owner, f.room.peer]);
    for ((seq, room, event, audience), (expected, sid, id)) in
        rows.into_iter().zip(originals.into_iter().skip(1))
    {
        assert_eq!(seq, expected);
        assert_eq!(room, f.room.scope.conversation_id);
        assert_eq!(BTreeSet::from_iter(audience), people);
        assert_eq!(
            event,
            RecordAvailability::Ready {
                session_id: sid,
                uuid: id,
                revision: 1,
            }
        );
    }
}
