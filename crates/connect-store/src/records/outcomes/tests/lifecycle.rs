//! Session terminal facts and record readiness have separate owners. Supply
//! confirmed terminal rosters, then read the durable record feed on restart.
use super::*;
use connect_protocol::{
    events::RecordAvailability,
    session_control::{Action, Request, SessionView},
};

fn installed() -> (Fixture, std::sync::Arc<connect_durable::Durable>) {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
            .unwrap();
    {
        let c = crate::records::record_fixture_writer(&store, "conv_one", &["id_a", "id_b"]);
        c.execute_batch(
            "INSERT INTO identities(id,alias,capabilities) VALUES('id_a','a','[]'),('id_b','b','[]');
             INSERT INTO conversations(id) VALUES('conv_one');
             INSERT INTO participants(conversation_id,identity_id,participant_id,role)
             VALUES('conv_one','id_a','part_a','participant'),('conv_one','id_b','part_b','participant');",
        )
        .unwrap();
    }
    let writer = crate::artifacts::bind_test_writer(&store, &["id_a", "id_b"]);
    store.load_runtime_memberships().unwrap();
    (Fixture { _dir: dir, store }, writer)
}

fn terminal(
    f: &Fixture,
    sid: &str,
    reason: &str,
) -> connect_protocol::Result<crate::RuntimeRoster> {
    let mut request = Request {
        operation_id: format!("end_{sid}"),
        conversation_id: "conv_one".into(),
        session_id: sid.into(),
        by_participant: None,
        expected_revision: Some(1),
        action: Action::End {
            reason_code: 200,
            reason: reason.into(),
        },
    };
    request.normalize()?;
    let c = f.store.connection()?;
    let (conversation_k, conversation_revision) = c
        .query_row(
            "SELECT conversation_k,revision FROM conversations WHERE id='conv_one'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let members = ["id_a", "id_b"]
        .into_iter()
        .map(|id| crate::RuntimeRosterMember {
            member: crate::audience::member(&c, id, "conv_one", true).unwrap(),
            state: "left".into(),
            role: "participant".into(),
            invitation: None,
            accepted: None,
        })
        .collect();
    Ok(crate::RuntimeRoster {
        closed: false,
        codec_policy: None,
        record_retention: None,
        terminal_reason_code: Some(200),
        record_connections: Vec::new(),
        counterpart_identity: "id_b".into(),
        session: SessionView {
            id: sid.into(),
            conversation_id: "conv_one".into(),
            state: "ended".into(),
            media: vec!["audio".into()],
            intent: None,
            capabilities_offer: None,
            codec_preferences: Vec::new(),
            is_main: true,
            revision: 2,
            topology_revision: 1,
            created_at: 100,
            updated_at: 200,
            ended_reason: Some(reason.into()),
        },
        reconnect_deadline: None,
        initiator_identity: "id_a".into(),
        conversation_k,
        conversation_revision,
        tenant: "tnt_default".into(),
        members,
    })
}

#[test]
fn invalid_terminal_snapshot_refuses_the_whole_append_instead_of_losing_the_fact() {
    let (f, _writer) = installed();
    assert!(terminal(&f, "sess_one", &"x".repeat(513)).is_err());
    let mut invalid = terminal(&f, "sess_one", "finished").unwrap();
    invalid.members[1].member.membership_epoch = 0;
    assert!(f.store.publish_runtime_roster(invalid).is_err());
    assert_eq!(f.store.record_ready_watermark().unwrap(), 0);
    assert!(f.store.pending_record_intents(1).unwrap().is_empty());
    let roster = terminal(&f, "sess_one", "finished").unwrap();
    f.store.publish_runtime_roster(roster).unwrap();
    let original = f.pending();
    assert_eq!(original.snapshot["reason"], "finished");
    assert_eq!(original.snapshot["audience_count"], 2);
    assert_eq!(f.store.record_ready_watermark().unwrap(), 0);
    assert!(f
        .store
        .finalize_record_intent(&original.uuid, |i| Ok(encoded(i)))
        .unwrap());
    assert_eq!(f.store.record_ready_notices(0).unwrap().len(), 1);
}

#[test]
fn terminal_and_record_ready_cross_a_page_and_reopen_with_their_original_keys() {
    let (f, writer) = installed();
    let mut originals = Vec::new();
    let mut previous = 0;
    for i in 0..18 {
        let sid = format!("sess_order_{i}");
        f.store
            .publish_runtime_roster(terminal(&f, &sid, "finished").unwrap())
            .unwrap();
        let original = f.pending();
        assert_eq!(original.scope.session_id, sid);
        assert_eq!(original.snapshot["state"], "ended");
        assert_eq!(original.snapshot["ended_at"], 200);
        assert_eq!(f.store.record_ready_watermark().unwrap(), previous);
        assert!(f
            .store
            .finalize_record_intent(&original.uuid, |i| Ok(encoded(i)))
            .unwrap());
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
    drop(writer);
    drop(f.store);
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let _writer = crate::artifacts::bind_test_writer(&store, &[]);
    let mut rows = store.record_ready_notices(after).unwrap();
    assert_eq!(rows, before);
    rows.extend(store.record_ready_notices(originals[16].0).unwrap());
    assert!(store.record_ready_notices(previous).unwrap().is_empty());
    assert_eq!(store.record_ready_watermark().unwrap(), previous);
    assert_eq!(rows.len(), 17);
    for ((seq, room, event, audience), (expected, sid, id)) in
        rows.into_iter().zip(originals.into_iter().skip(1))
    {
        assert_eq!(seq, expected);
        assert_eq!(room, "conv_one");
        assert_eq!(audience, ["id_a", "id_b"]);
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
