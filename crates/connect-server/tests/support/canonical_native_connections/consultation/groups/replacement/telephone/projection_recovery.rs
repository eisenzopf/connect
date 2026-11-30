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
    let quoted: String = connection
        .query_row("SELECT quote(?1)", [operation], |r| r.get(0))
        .unwrap();
    connection
        .execute_batch(&format!(
        "CREATE TRIGGER hold_original_sip_projection BEFORE INSERT ON telephone_route_publications
         WHEN EXISTS(SELECT 1 FROM operations o JOIN telephone_replacement_commits t
              ON t.operation_record_id=o.record_id WHERE o.operation_id={quoted}
              AND o.command_type='connection.replace' AND o.record_id=NEW.operation_record_id
              AND t.observation_json IS NOT NULL AND t.audience_json IS NOT NULL)
         BEGIN SELECT RAISE(ABORT,'original SIP projection writer temporarily unavailable'); END;"
    ))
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
    until(|| db.query_row(
        "SELECT EXISTS(SELECT 1 FROM operations o JOIN telephone_replacement_commits t
         ON t.operation_record_id=o.record_id WHERE o.operation_id=?1 AND t.observation_json IS NOT NULL
         AND t.audience_json IS NOT NULL AND (SELECT count(*) FROM operation_effects e
         WHERE e.operation_record_id=o.record_id AND e.state='confirmed' AND e.attempt=1)=8)",
        [operation], |r| r.get::<_, bool>(0),
    ).unwrap()).await;
    let expiry: i64 = db.query_row(
        "SELECT n.expires_at FROM native_replacements n JOIN operations o ON n.operation_record_id=o.record_id
         WHERE o.operation_id=?1", [operation], |r| r.get(0),
    ).unwrap();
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
            assert_eq!(pending.effects.len(), 8);
            assert!(pending
                .effects
                .iter()
                .all(|e| e.state == EffectState::Confirmed && e.attempt == 1));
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
    let runtime: String = db.query_row(
        "SELECT n.candidate_runtime_id FROM native_replacements n JOIN operations o ON o.record_id=n.operation_record_id WHERE o.operation_id=?1",
        [operation], |r| r.get(0),
    ).unwrap();
    let candidate = rvoip_core::ids::ConnectionId::from_string(runtime);
    until(|| {
        peer.methods.lock().unwrap().contains(&Method::Bye)
            && !adapter.is_connection_live(&candidate)
    })
    .await;
    // The physical BYE and the journal transaction are separate observations.
    // Wait for settlement on this record before inspecting the signed result.
    until(|| db.query_row(
        "SELECT state='unknown' FROM operations WHERE operation_id=?1 AND command_type='connection.replace'",
        [operation], |r| r.get::<_, bool>(0),
    ).unwrap()).await;
    let result = status(f, controller, operation).await;
    assert_eq!(result.state, OperationState::Unknown);
    assert!(result.result.is_none());
    assert_eq!(result.effects.len(), 8);
    assert!(result
        .effects
        .iter()
        .all(|e| e.state == EffectState::Confirmed && e.attempt == 1));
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
