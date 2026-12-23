//! Unchanged tests of the Session start and reconnect writes that left the
//! Store. They fail, and are proposed for removal: see
//! docs/developer/store-test-port-streams.md for the test that covers each.
use super::*;
use crate::changed_rows::Changed as _;
use crate::Reconnect;

// Reconnect tests below mutate ordinary established state only after their
// actual packet/peer readers have dropped. Bind the exact fixture Conversation
// and original issuer Writes for one short SQL unit, never across later reads.
fn reconnect_fixture_change<T>(f: &Fixture, change: impl FnOnce(&rusqlite::Connection) -> T) -> T {
    let scopes = {
        let c = f.store.connection().unwrap();
        let identity: String = c
            .query_row(
                "SELECT identity_id FROM credentials WHERE id=?1",
                [&f.keys[0]],
                |row| row.get(0),
            )
            .unwrap();
        vec![
            crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap(),
            crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write).unwrap(),
        ]
    };
    let writer = f.store.try_acquire_authority(&scopes).unwrap();
    let c = f.store.connection_with_authority(&writer).unwrap();
    change(&c)
}

fn grace_loss(f: &Fixture, origin: &crate::NativeMediaOrigin, expired: bool) {
    reconnect_fixture_change(f, |c| {
        c.execute(
            "UPDATE connections SET state='retired',generation=generation+1 WHERE id=?1",
            [origin.connection_id()],
        )
        .changed();
        crate::session_reconnect::observe_loss(
            c,
            &f.store,
            origin.session_id(),
            chrono::Utc::now().timestamp_millis() - if expired { 31_000 } else { 0 },
        )
        .unwrap();
    });
}

fn started_fixture() -> (
    Fixture,
    crate::PeerAuthorityRequest,
    std::sync::Arc<crate::NativeMediaOrigin>,
) {
    let (f, request, _, origin) = parent_permissions_origin(true, true, true, false, true);
    for actor in 1..4 {
        let peer = completed_peer(&f, actor);
        record(&f, &peer);
    }
    let read = f.store.try_native_media_read(&origin, None).unwrap();
    f.store
        .record_native_connection_flow(&origin, &read, &observed(&origin))
        .unwrap();
    drop(read);
    // This fixture begins after the other participants have left, so settle
    // both their physical retirement and the resulting public presence.
    reconnect_fixture_change(&f, |c| {
        let tx = c.unchecked_transaction().unwrap();
        tx.execute("UPDATE connections SET state='retired',generation=generation+1 WHERE session_id='session' AND id!=?1",[origin.connection_id()]).changed();
        crate::session_participant_lifecycle::reconcile(
            &tx,
            &f.store,
            &f.cid,
            origin.session_id(),
            None,
        )
        .unwrap();
        tx.commit().unwrap();
    });
    (f, request, origin)
}

fn pending_offer(f: &Fixture, request: &crate::PeerAuthorityRequest) -> String {
    let mut request = request.clone();
    request.command =
        crate::PeerCommand::NativeConnectionOffer(f.request(0, "grace-pending").intent);
    let proof = f.admit(&request);
    let record = f
        .store
        .prepare_native_offer_with_peer(
            &f.keys[0],
            &proof,
            Some(connect_protocol::provisioning::EndpointTransport::Quic),
        )
        .unwrap();
    record.record_id
}

fn completed_peer(f: &Fixture, actor: usize) -> std::sync::Arc<crate::NativeMediaOrigin> {
    let request = f.native_request_for(actor, 600, &format!("activation-{actor}"));
    completed_request(f, actor, &request)
}

fn completed_request(
    f: &Fixture,
    actor: usize,
    request: &crate::PeerAuthorityRequest,
) -> std::sync::Arc<crate::NativeMediaOrigin> {
    f.observed_offer(actor, request).1
}

#[test]
fn session_activation_waits_for_each_accepted_participant_and_keeps_one_original_start() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    assert_eq!(
        f.store
            .session_presence(&f.keys[0], &f.cid, "session")
            .unwrap()
            .iter()
            .filter(|p| p.state == "present")
            .count(),
        4
    );
    record(&f, &origin);
    assert_eq!(
        state(&f, &origin),
        "accepted",
        "one observed public Connection cannot make every accepted Participant ready"
    );
    assert_eq!(f.count("session_started_facts"), 0);
    let peers = (1..4)
        .map(|actor| completed_peer(&f, actor))
        .collect::<Vec<_>>();
    // Negotiation/ready JSON alone is not a sealed public flow observation.
    assert_eq!(state(&f, &origin), "accepted");
    for peer in &peers[..2] {
        record(&f, peer);
        assert_eq!(state(&f, &origin), "accepted");
        assert_eq!(f.count("session_started_facts"), 0);
    }
    record(&f, &peers[2]);
    assert_eq!(state(&f, &origin), "active");
    let original = f
        .store
        .session_started_template(&f.cid, "session")
        .unwrap()
        .0;
    assert_eq!(original.active_connections.len(), 4);
    assert_eq!(original.participants_present.len(), 4);
    record(&f, &origin);
    assert_eq!(
        f.store
            .session_started_template(&f.cid, "session")
            .unwrap()
            .0,
        original
    );
    assert_eq!(f.count("session_started_facts"), 1);
}

#[test]
fn session_activation_requires_participant_coverage_not_just_ready_connection_count() {
    let (f, request, _, origin) = parent_permissions_origin(true, true, false, false, true);
    record(&f, &origin);
    for index in 0..3 {
        let mut request = request.clone();
        request.command =
            PeerCommand::NativeConnectionOffer(f.request(0, &format!("extra-{index}")).intent);
        let extra = completed_request(&f, 0, &request);
        record(&f, &extra);
    }
    assert_eq!(f.count("native_connection_flow_facts"), 4);
    assert_eq!(state(&f, &origin), "accepted");
    assert_eq!(f.count("session_started_facts"), 0);
}

#[test]
fn session_activation_does_not_require_expired_parent_intent_or_reconstruct_an_origin() {
    let (f, _, parent_record, origin) = parent_permissions_origin(true, true, false, false, true);
    let peers = (1..4)
        .map(|actor| completed_peer(&f, actor))
        .collect::<Vec<_>>();
    record(&f, &origin);
    assert_eq!(
        f.change_fixture()
            .execute(
                "UPDATE operations SET intent_json=NULL,tombstoned=1 WHERE record_id=?1",
                [parent_record]
            )
            .unwrap(),
        1
    );
    for peer in &peers {
        record(&f, peer);
    }
    assert_eq!(state(&f, &origin), "active");
    assert_eq!(
        f.store
            .session_started_template(&f.cid, "session")
            .unwrap()
            .0
            .active_connections
            .len(),
        4
    );
}

#[test]
fn connected_reconnect_boundary_clearing_still_waits_for_original_media_readers() {
    let (f, _, origin) = started_fixture();
    let at = chrono::Utc::now().timestamp_millis() - 40_000;
    reconnect_fixture_change(&f, |c| {
        c.execute("UPDATE session_reconnect_boundaries SET lost_at_millis=?2,deadline_millis=?2+grace_seconds*1000 WHERE session_id=?1", params![origin.session_id(), at]).changed();
    });
    let held = f.store.try_native_media_read(&origin, None).unwrap();
    let store = &f.store;
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let origin = &origin;
        scope.spawn(move || {
            send.send(
                store.reconcile_session_reconnect(origin.conversation_id(), origin.session_id()),
            )
            .unwrap()
        });
        let blocked = receive.recv_timeout(Duration::from_millis(100));
        drop(held);
        assert!(matches!(
            blocked,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        assert!(!receive
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap());
    });
    assert_eq!(state(&f, &origin), "active");
    let boundary: (Option<i64>, Option<i64>) = f.store.connection().unwrap().query_row("SELECT lost_at_millis,deadline_millis FROM session_reconnect_boundaries WHERE session_id=?1", [origin.session_id()], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    assert_eq!(boundary, (None, None));
}

#[test]
fn reconnect_expiry_storage_failure_rolls_back_terminal_state_and_retry_keeps_one_fact() {
    let (f, _, origin) = started_fixture();
    grace_loss(&f, &origin, true);
    let c = f.store.connection().unwrap();
    c.execute_batch("CREATE TRIGGER reject_end BEFORE INSERT ON session_terminal_facts BEGIN SELECT RAISE(ABORT,'controlled failure'); END;").unwrap();
    drop(c);
    assert_eq!(
        f.store
            .reconcile_session_reconnect(origin.conversation_id(), origin.session_id())
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    assert_eq!(state(&f, &origin), "active");
    assert_eq!(f.count("session_terminal_facts"), 0);
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER reject_end")
        .unwrap();
    f.store
        .reconcile_session_reconnect(origin.conversation_id(), origin.session_id())
        .unwrap();
    assert_eq!(state(&f, &origin), "ended");
    assert_eq!(f.count("session_terminal_facts"), 1);
}

#[test]
fn reconnect_connected_native_activation_preserves_started_session_without_requiring_new_packets() {
    let (f, request, origin) = started_fixture();
    reconnect_fixture_change(&f, |c| {
        c.execute("UPDATE session_reconnect_boundaries SET lost_at_millis=?2,deadline_millis=?2+30000 WHERE session_id=?1",params![origin.session_id(),chrono::Utc::now().timestamp_millis()-31_000]).changed();
    });
    // The actual activation was independently committed by the sealed adapter.
    // Historical flow is not re-inferred from packet arrival or packet silence.
    f.store
        .reconcile_session_reconnect(origin.conversation_id(), origin.session_id())
        .unwrap();
    assert_eq!(state(&f, &origin), "active");
    assert!(f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT deadline_millis FROM session_reconnect_boundaries WHERE session_id=?1",
            [origin.session_id()],
            |r| r.get::<_, Option<i64>>(0)
        )
        .unwrap()
        .is_none());
    let _ = request;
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

fn record(f: &Fixture, origin: &crate::NativeMediaOrigin) {
    let read = f.store.try_native_media_read(origin, None).unwrap();
    f.store
        .record_native_connection_flow(origin, &read, &observed(origin))
        .unwrap();
}
