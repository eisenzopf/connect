//! A successor retains uncertainty when no captured local fact survived shutdown.
use super::*;
use rvoip_uctp::v2::{payloads::OperationState, Scope as WireScope};

fn assert_signal_rows(db: &rusqlite::Connection, expected: u64) {
    let counts: (u64, u64, u64) = db
        .query_row(
            signal_evidence!(
                "SELECT (SELECT count(*) FROM signals),
                    (SELECT count(*) FROM received_signals),
                    (SELECT count(*) FROM received_targets)"
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(counts, (expected, expected, expected));
}

pub(in super::super) async fn before_native_offer(peer: &PeerSip, db: &rusqlite::Connection) {
    assert_signal_rows(db, 0);
    let packet = peer.digit("8").await;
    let status = peer
        .info_response(std::str::from_utf8(&packet).unwrap())
        .await;
    assert_eq!(status, format!("{:?}", StatusCode::Ok));
    assert_signal_rows(db, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_sip_received_restart_preserves_attempted_output_as_unknown_without_redelivery(
) {
    for algorithm in ["EdDSA", "ES256"] {
        initial_selected_signal_case(
            false,
            algorithm,
            EndpointTransport::Telephone,
            "participant",
            false,
            Some("received-outcome-restart"),
        )
        .await;
    }
}
pub(in super::super) async fn exercise(
    mut f: Fixture,
    peer: PeerSip,
    mut native: [Peer; 1],
    cid: &str,
    algorithm: &str,
) {
    let db = rusqlite::Connection::open(&f.config.database).unwrap();
    // Registration and actual duplex traffic have now completed. Neither
    // may turn the earlier passive tone into an outbound operation.
    assert_signal_rows(&db, 0);
    db.execute_batch("CREATE TRIGGER stop_received_restart_fact BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=15 AND NEW.kind IN (3,5,6,7) BEGIN SELECT RAISE(ABORT,'controlled received restart cutoff'); END;").unwrap();
    let key = f
        .server
        .store
        .issue(
            &f.peer.identity_id,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let source_token = key.token;
    let mut config = canonical_http_config(&f);
    config.credential = source_token.clone();
    let mut http = CanonicalHttpClient::open(config).await.unwrap();
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        ..Default::default()
    };
    let (request, _) = send_info(&peer).await;
    let (status, delivered) = tokio::join!(
        peer.info_response(&request),
        tokio::time::timeout(Duration::from_secs(5), async {
            for _ in 0..128 {
                let frame = native[0].client.receive().await.unwrap();
                if frame.kind() == "dtmf.received" {
                    return frame;
                }
            }
            panic!("received restart output missing")
        })
    );
    assert_eq!(status, format!("{:?}", StatusCode::Ok));
    let frame = delivered.unwrap_or_else(|_| {
        let (admissions, attempts): (u64, u64) = db
            .query_row(
                signal_evidence!(
                    "SELECT (SELECT count(*) FROM received_signals),
                            (SELECT count(*) FROM received_targets WHERE attempted=1)"
                ),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        panic!("{algorithm} acknowledged SIP INFO but no native frame arrived, admissions={admissions} attempts={attempts}");
    });
    assert_eq!(
        frame.scope(WireScope::Connection),
        Some(native[0].id.as_str())
    );
    assert_eq!(frame.original()["payload"]["source"], "sip-info");
    assert_eq!(frame.original()["payload"]["digits"], "5");
    assert_eq!(frame.original()["payload"]["duration_ms"], 237);
    let operation = frame.scope(WireScope::Operation).unwrap().to_owned();
    let before = http.operation_get(&operation, scope.clone()).await.unwrap();
    assert_eq!(before.state, OperationState::Preparing);
    let expiry: i64 = db
        .query_row(
            signal_evidence!("SELECT expires_at FROM signals WHERE operation_id=?1"),
            [&operation],
            |r| r.get(0),
        )
        .unwrap();
    let epoch = f.server.store.runtime_epoch().to_owned();
    drop(native);
    drop(http);
    f.server.shutdown().await.unwrap();
    assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
    assert_signal_rows(&db, 1);
    assert_eq!(
        db.query_row(
            signal_evidence!(
                "SELECT count(*) FROM received_targets WHERE disposition IS NULL AND attempted=1"
            ),
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    // No original callback can settle after this barrier. The successor must
    // recover only the attempted-frame reservation, never replay physical IO.
    db.execute_batch("DROP TRIGGER stop_received_restart_fact")
        .unwrap();
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    assert_ne!(f.server.store.runtime_epoch(), epoch);
    f.client.endpoint = f.server.address;
    let mut config = canonical_http_config(&f);
    config.credential = source_token;
    let mut http = CanonicalHttpClient::open(config).await.unwrap();
    let recovered = http.operation_get(&operation, scope.clone()).await.unwrap();
    assert_eq!(recovered.state, OperationState::Unknown);
    assert_eq!(recovered.record_id, before.record_id);
    let summary = &recovered.problem.as_ref().unwrap()["signal"];
    assert_eq!(summary["signal_source"], "sip-info");
    assert_eq!(
        summary["received_at"],
        frame.original()["payload"]["received_at"]
    );
    assert_eq!(summary["recipients"][0]["disposition"], "outcome_unknown");
    assert_eq!(summary["recipients"][0]["frame_id"], frame.id());
    assert_eq!(
        serde_json::to_value(http.operation_get(&operation, scope.clone()).await.unwrap()).unwrap(),
        serde_json::to_value(&recovered).unwrap()
    );
    assert_eq!(
        db.query_row(
            signal_evidence!("SELECT expires_at FROM signals WHERE operation_id=?1"),
            [&operation],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        expiry
    );
    let mut observer = CanonicalClient::open(f.client.clone()).await.unwrap();
    negotiate_named(
        &mut observer,
        cid,
        "received-restart-observer-offer",
        "received-restart-observer",
        "received-restart-observer-audio",
    )
    .await;
    wait_native_operation(
        &f,
        &f.client.credential,
        cid,
        "received-restart-observer-offer",
    )
    .await;
    let mut next = Box::pin(async {
        for _ in 0..128 {
            let frame = observer.receive().await.unwrap();
            if frame.kind() == "dtmf.received" {
                return frame;
            }
        }
        panic!("restart observer exceeded lifecycle bound")
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(400), next.as_mut())
            .await
            .is_err()
    );
    drop(next);
    drop(observer);
    // Restart projects the missing local outcome as unknown. It cannot
    // manufacture a physical outcome or a second attempt in the journal.
    assert_eq!(summary["recipients"][0]["disposition"], "outcome_unknown");
    assert_signal_rows(&db, 1);
    assert_eq!(
        db.query_row(
            signal_evidence!("SELECT count(*) FROM received_signals WHERE closed=0"),
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(db.query_row(signal_evidence!("SELECT count(*) FROM received_targets WHERE attempted=1 AND disposition IS NULL AND frame_id IS NOT NULL"),[],|r|r.get::<_,u64>(0)).unwrap(),1);
    assert_eq!(db.query_row(signal_evidence!("SELECT count(*) FROM originals o JOIN evidence a ON a.original_seq=o.seq AND a.kind=4 WHERE o.operation_id=?1"),[&operation],|r|r.get::<_,u32>(0)).unwrap(),1);
    assert_eq!(peer.unique(), 1);
    f.server.shutdown().await.unwrap();
    if let Some(path) = std::env::var_os("CONNECT_RECEIVED_DTMF_RESTART_OBSERVATIONS") {
        use std::io::Write;
        let path = std::path::PathBuf::from(path);
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join(".local/gate-6");
        assert!(path.is_absolute() && path.starts_with(root));
        let mut bytes=serde_json::to_vec(&json!({"algorithm":algorithm,"before":before,"recovered":recovered,"frame_before_restart":frame.original(),"calls":peer.unique(),"attempts":1,"original_expiry":expiry,"final_expiry":expiry,"new_runtime":true,"new_observer_no_redelivery":true})).unwrap();
        bytes.push(b'\n');
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
    }
}
