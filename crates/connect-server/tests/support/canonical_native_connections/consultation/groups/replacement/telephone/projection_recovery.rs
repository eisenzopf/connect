//! Original confirmed SIP cut with the private route projection unavailable.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_sip_cut_recovers_original_projection_after_unrelated_writer_outage() {
    ringing_case(Stop::ProjectionRecovery).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_sip_cut_revoked_during_projection_outage_retires_without_programme() {
    ringing_case(Stop::ProjectionRevocation).await;
}

pub(super) fn hold_original(f: &Fixture, operation: &str) -> rusqlite::Connection {
    let connection = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
    )
    .unwrap();
    // E-e: was "the replace's Store operation row with a recorded commit
    // observation and audience". A runtime replace has neither under D6;
    // the route publication is projected only after the owner committed, so
    // hold the publication of the operation that has no Store row (the
    // runtime replace). DEPENDS ON E-d keeping this Store projection write.
    let _ = operation;
    connection
        .execute_batch(
        "CREATE TRIGGER hold_original_sip_projection BEFORE INSERT ON telephone_route_publications
         WHEN NEW.operation_record_id NOT IN (SELECT record_id FROM operations)
         BEGIN SELECT RAISE(ABORT,'original SIP projection writer temporarily unavailable'); END;",
    )
        .unwrap();
    connection
}

pub(super) async fn release_after_expiry(
    f: &Fixture,
    db: &rusqlite::Connection,
    held: rusqlite::Connection,
    operation: &str,
    controller: &str,
    route: &str,
    peer: &PeerSip,
    revoke: bool,
) {
    wait_for_original_expiry(f, db, operation, controller, peer).await;
    if revoke {
        revoke_route(f, route).await;
    }
    restore_projection(held);
}

pub(super) async fn revoke_route(f: &Fixture, route: &str) {
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap();
    let route = route.to_owned();
    tokio::task::spawn_blocking(move || store.revoke(&admin, &route))
        .await
        .unwrap()
        .unwrap();
}

pub(super) fn restore_projection(held: rusqlite::Connection) {
    held.execute_batch("DROP TRIGGER hold_original_sip_projection")
        .unwrap();
}

pub(super) async fn wait_for_original_expiry(
    f: &Fixture,
    db: &rusqlite::Connection,
    operation: &str,
    controller: &str,
    peer: &PeerSip,
) {
    // E-e: was "the commit observation and audience are recorded and 8
    // Store effects are confirmed at attempt 1". The effects are the owner's
    // committed programme plus the confirmed dial and cut begins in
    // connect-durable; the commit observation/audience row is the owner's
    // committed programme and resolved recipients.
    let _ = db;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let view = inspect(f, controller, operation).await;
            // E-e: the commit row's observation is the owner's committed
            // programme; its audience is the owner's resolved recipients.
            if phase_count(&view, "TelephoneProgrammeCommitted") == 1
                && view
                    .owner
                    .as_ref()
                    .is_some_and(|o| !o.recipients.is_empty())
                && begins(&view) == [Begin::Dial, Begin::Cut]
                && view.durable_effects.iter().all(|e| e.state == "confirmed")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let captured = inspect(f, controller, operation).await;
    assert_telephone_once(&captured, TELEPHONE_COMMITTED, true);
    // E-e: the replacement's expiry is the owner's admission expiry.
    let expiry: i64 = captured
        .owner
        .as_ref()
        .and_then(|o| o.expires_at)
        .map(|ms| ms / 1000)
        .unwrap_or_else(|| panic!("owner holds no expiry: {captured:?}"));
    let first = status(f, controller, operation).await;
    let original = first.record_id;
    assert_eq!(peer.unique(), 1);
    // Outlive both the old five-second metadata retry and the preparation lease.
    let from_capture = tokio::time::Instant::now() + Duration::from_millis(6500);
    let mut premature_unknown = false;
    tokio::time::timeout(Duration::from_secs(16), async {
        loop {
            let pending = status(f, controller, operation).await;
            assert_eq!(pending.record_id, original);
            assert!(pending.result.is_none());
            // E-e: was 8 confirmed Store effects at attempt 1, unchanged.
            let view = inspect(f, controller, operation).await;
            assert_eq!(effects_of(&view), effects_of(&captured));
            premature_unknown |= pending.state == OperationState::Unknown;
            if tokio::time::Instant::now() >= from_capture
                && chrono::Utc::now().timestamp() > expiry
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(peer.unique(), 1);
    assert!(
        !premature_unknown,
        "confirmed original was abandoned before the journal writer returned"
    );
}

pub(super) async fn verify_refused(
    f: &Fixture,
    db: &rusqlite::Connection,
    operation: &str,
    controller: &str,
    peer: &PeerSip,
    adapter: &SipAdapter,
) {
    // E-e: the candidate runtime is owner memory.
    let held = inspect(f, controller, operation).await;
    let runtime: String = held
        .owner
        .as_ref()
        .and_then(|o| o.candidate.as_ref())
        .map(|c| c.runtime_connection_id.clone())
        .unwrap_or_else(|| panic!("owner names no candidate: {held:?}"));
    let candidate = rvoip_core::ids::ConnectionId::from_string(runtime);
    until(|| {
        peer.methods.lock().unwrap().contains(&Method::Bye)
            && !adapter.is_connection_live(&candidate)
    })
    .await;
    // The physical BYE and the journal transaction are separate observations.
    // Wait for settlement on this record before inspecting the signed result.
    // E-e: a runtime replace has no Store operations row (D6); its settled
    // state is the one operation dispatch's (connect-durable).
    tokio::time::timeout(Duration::from_secs(15), async {
        while status(f, controller, operation).await.state != OperationState::Unknown {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let result = status(f, controller, operation).await;
    assert_eq!(result.state, OperationState::Unknown);
    assert!(result.result.is_none());
    // E-e: was 8 confirmed Store effects at attempt 1.
    let settled = inspect(f, controller, operation).await;
    assert_eq!(
        settled.durable_state.as_deref(),
        Some("unknown"),
        "{settled:?}"
    );
    assert_eq!(begins(&settled), [Begin::Dial, Begin::Cut], "{settled:?}");
    assert!(
        settled
            .durable_effects
            .iter()
            .all(|e| e.state == "confirmed"),
        "{settled:?}"
    );
    if settled.owner.is_some() {
        assert_telephone_once(&settled, TELEPHONE_COMMITTED, true);
    }
    let live: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM telephone_connection_lifetimes l JOIN operations o
         ON l.operation_record_id=o.record_id WHERE o.operation_id=?1 AND l.retired=0)",
            [operation],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!live);
    assert_eq!(peer.unique(), 1);
}
