//! The last unchanged test of the reconnect writes that left the Store. It
//! fails, and goes once the server tests of a refused final save are merged:
//! see docs/developer/store-test-port-streams.md.
use super::*;
use crate::changed_rows::Changed as _;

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

fn record(f: &Fixture, origin: &crate::NativeMediaOrigin) {
    let read = f.store.try_native_media_read(origin, None).unwrap();
    f.store
        .record_native_connection_flow(origin, &read, &observed(origin))
        .unwrap();
}
