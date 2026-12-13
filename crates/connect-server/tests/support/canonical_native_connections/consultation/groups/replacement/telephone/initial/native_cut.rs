//! Actual TLS/QUIC device move with one unchanged physical loopback SIP leg.
use super::*;

// A failed original replacement can never produce another negotiation callback.
// Retain its actual failure instead of hiding it behind the outer test timeout.
async fn original_callback(
    client: &mut CanonicalClient,
    db: &rusqlite::Connection,
    record: &str,
    cutoff: tokio::time::Instant,
    expected: &str,
) -> Envelope {
    let observed = tokio::time::timeout_at(cutoff, client.receive_control()).await;
    let receive = match observed {
        Ok(Ok(frame)) if frame.kind() == expected => return frame,
        Ok(Ok(frame)) => format!("unexpected signed kind {}", frame.kind()),
        Ok(Err(_)) => "control receive failed".into(),
        Err(_) => "original cutoff elapsed".into(),
    };
    let original = db
        .query_row(
            "SELECT state,revision,problem_json FROM operations WHERE record_id=?1",
            [record],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .map(|(state, revision, problem)| {
            let problem = problem.and_then(|value| serde_json::from_str::<Value>(&value).ok());
            let code = problem
                .as_ref()
                .and_then(|value| value.get("code"))
                .and_then(Value::as_str)
                .map(|value| value.chars().take(128).collect::<String>());
            (state, revision, code)
        });
    panic!(
        "original SIP/native replacement did not deliver {expected} within its existing cutoff: record={record}, original_state_revision_code={original:?}, receive={receive}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_device_cut_preserves_unchanged_sip_duplex_before_ready_receipt() {
    initial_selected_signal_case(
        false,
        "ES256",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some("native-cut-held-ready"),
    )
    .await;
}

pub(super) async fn exercise(f: &Fixture, phone: &PeerSip, old: &mut Peer, cid: &str) {
    let mut retained = enroll(f, &mut old.client, cid, "sip-cut-retained", 460, true).await;
    stream_control(
        &mut old.client,
        cid,
        &old.id,
        "sip-cut-select-old",
        stream_revision(f, &old.id),
        "stream.subscribe",
        json!({
            "subscriptions":[
                {"strm_id":"telephone-audio"},
                {"strm_id":"sip-cut-retained-voice"}
            ]
        }),
    )
    .await;
    stream_control(
        &mut retained.client,
        cid,
        &retained.id,
        "sip-cut-select-retained",
        stream_revision(f, &retained.id),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"initial-native-audio"}]}),
    )
    .await;
    let db = rusqlite::Connection::open(&f.config.database).unwrap();
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let key = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token;
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let mut target_scope = Scope::collaboration(vec!["*".into()]);
    target_scope.operations.push("stream.subscribe".into());
    let target = party_with_scope(f, &old.identity, 461, vec!["audio".into()], target_scope);
    let endpoint: String = db
        .query_row(
            "SELECT id FROM endpoints WHERE device_id=?1",
            [&target.device_id],
            |row| row.get(0),
        )
        .unwrap();
    let command = TransitionCommand {
        operation_id: "sip-cut-native-g2".into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(old.id.clone()),
        expected_revision: revision(f),
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            retained_connid: retained.id.clone(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let root = controller.transition(command.clone()).await.unwrap();
    let root_record = root
        .record_id
        .as_ref()
        .expect("the accepted SIP/native replacement must carry its original record ID")
        .as_str();
    let prepared = wait_prepared(f, &key.id, &command.operation_id).await;
    assert_eq!(prepared.record_id.as_str(), root_record);
    let cutoff = decoded_readiness::original_cutoff(&prepared);
    // E-e: the planned candidate is owner memory.
    let candidate: String = inspect(f, &key.id, &command.operation_id)
        .await
        .owner
        .and_then(|o| o.candidate)
        .map(|c| c.connection_id)
        .expect("owner names the SIP-cut candidate");
    let offer = json!({
        "substrate":"quic", "capabilities":capabilities(),
        "streams_offered":[{"id":"sip-cut-candidate-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],
        "replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":prepared.record_id},
    });
    let mut client = CanonicalClient::open(target.clone()).await.unwrap();
    client
        .allocate_native_replacement_target(
            &command,
            &root,
            serde_json::from_value(offer.clone()).unwrap(),
        )
        .await
        .unwrap();
    let (request, scope) = client
        .begin_native_replacement_media(&command, &root, serde_json::from_value(offer).unwrap())
        .await
        .unwrap();
    let answer =
        original_callback(&mut client, &db, root_record, cutoff, "connection.answer").await;
    assert_eq!(answer.original()["in_reply_to"], request);
    let callback =
        original_callback(&mut client, &db, root_record, cutoff, "connection.offer").await;
    let readiness = decoded_readiness::answer(&mut client, &callback, &scope, cutoff).await;
    let mut selected = Peer {
        client,
        config: Some(target),
        identity: old.identity.clone(),
        participant: old.participant.clone(),
        id: candidate.clone(),
        handle: handle(&answer),
        clock: tokio::time::Instant::now(),
        sequence: 0,
        live: true,
    };
    let pause = f
        .server
        .service
        .pause_canonical_replacement_projection_for_test(root_record)
        .unwrap();
    first_sip_markers(phone, old, 8, 32).await;
    decoded_readiness::confirm(
        &mut selected,
        readiness,
        None,
        &mut controller,
        &command,
        &prepared,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), pause.entered())
        .await
        .unwrap();
    let candidate_missing = || {
        db.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM connections WHERE id=?1 AND state IN ('ready','active'))",
        [&candidate], |row| row.get::<_, bool>(0),
    ).unwrap()
    };
    assert!(
        candidate_missing(),
        "Core candidate is selected before durable Ready proof"
    );
    let sql = rusqlite::Connection::open(&f.config.database).unwrap();
    sql.execute_batch("BEGIN IMMEDIATE").unwrap();
    pause.release();
    use futures_util::FutureExt;
    let observed = std::panic::AssertUnwindSafe(async {
        tokio::time::timeout(Duration::from_secs(2), pause.left())
            .await
            .unwrap();
        first_sip_markers(phone, &mut selected, 4, 20).await;
        assert!(
            candidate_missing(),
            "held SQLite writer still excludes the original Ready write"
        );
    })
    .catch_unwind()
    .await;
    sql.execute_batch("ROLLBACK").unwrap();
    drop(sql);
    if let Err(failure) = observed {
        std::panic::resume_unwind(failure);
    }
    let completed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let observed = status(f, &key.id, &command.operation_id).await;
            if observed.state == OperationState::Completed {
                break observed;
            }
            assert!(!matches!(
                observed.state,
                OperationState::Failed | OperationState::Cancelled
            ));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(completed.record_id.as_str(), root_record);
    assert_eq!(
        completed.result.as_ref().unwrap()["connection_id"],
        candidate
    );
    let sibling = f
        .server
        .store
        .authenticate(&retained.config.as_ref().unwrap().credential)
        .unwrap();
    f.server
        .store
        .revoke(&admin, &sibling.credential_id)
        .unwrap();
    let sibling_runtime: String = db
        .query_row(
            "SELECT runtime_connection_id FROM connection_offers WHERE connection_id=?1",
            [&retained.id],
            |row| row.get(0),
        )
        .unwrap();
    let session = f
        .server
        .service
        .canonical_session_metadata_for_test("native-session")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        let sibling = rvoip_core::ids::ConnectionId::from_string(sibling_runtime);
        while session.read().unwrap().connections.contains_key(&sibling) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("exact revoked sibling must leave the Core");
    first_sip_markers(phone, &mut selected, 10, 40).await;
    selected.client.shutdown().await.unwrap();
    retained.client.close();
    assert_eq!(
        phone.unique(),
        1,
        "the selected SIP dialog must remain the original call"
    );
}
