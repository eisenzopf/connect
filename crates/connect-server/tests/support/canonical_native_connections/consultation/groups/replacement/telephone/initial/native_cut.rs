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
    let original = movement(db, "sip-cut-native-g2");
    panic!(
        "original SIP/native replacement did not deliver {expected} within its existing cutoff: record={record}, original_checkpoints={original:?}, receive={receive}"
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

pub(super) async fn exercise(
    f: &Fixture,
    phone: &PeerSip,
    old: &mut Peer,
    mut retained: Peer,
    cid: &str,
) {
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
    // Each sendrecv binding must carry traffic in both directions. The
    // initial SIP duplex probe ended before the retained selector existed.
    // Continue each peer's own RTP timeline until the owner has published
    // all three first flows, before signing against the active topology.
    let cutoff = tokio::time::Instant::now() + Duration::from_secs(5);
    let activation = f
        .server
        .service
        .session_activation_for_test(cid, "native-session", 3);
    let retained_audio = decoded_readiness::while_retained_audio_from(
        &retained.client,
        retained.handle,
        &mut retained.sequence,
        retained.clock,
        audio_probe_ssrc(1),
        cutoff,
        activation,
    );
    let (session, flows, started) = decoded_readiness::while_retained_audio(
        &old.client,
        old.handle,
        &mut old.sequence,
        old.clock,
        cutoff,
        retained_audio,
    )
    .await
    .expect("installed Session owner");
    assert_eq!(session.state, "active");
    assert!(started.is_some());
    assert_eq!(flows.len(), 3);
    for leg in [&*old, &retained] {
        assert!(flows
            .iter()
            .any(|flow| flow.connid == leg.id && flow.participant_id == leg.participant));
    }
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
    let endpoint = endpoint_of(f, &target.device_id);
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
    let prepared = operation_watch::observe(
        f,
        &key.id,
        &command.operation_id,
        operation_watch::Need::State(OperationState::Preparing),
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(prepared.record_id.as_str(), root_record);
    let cutoff = decoded_readiness::original_cutoff(&prepared);
    let steps = movement(&db, &command.operation_id);
    assert_eq!(
        steps.len(),
        3,
        "one accepted, prepared and confirmed target"
    );
    assert_eq!(steps[1]["Setup"]["step"], "Prepare");
    assert_eq!(
        steps[1]["Setup"]["endpoint"],
        endpoint_of(f, &target.device_id)
    );
    // Setup binds the Session attachment after the two native originals
    // and the SIP leg. The moved participant's physical generation is
    // independently reported by the confirmed Core result below.
    assert_eq!(steps[1]["Setup"]["generation"], 4);
    assert_eq!(steps[2], "Prepared");
    // The journal pins Core's private target. The signed SDK, projection
    // and receipt all name the separate public replacement Connection.
    let physical = steps[1]["Setup"]["target"].as_str().unwrap();
    let candidate = format!("replacement_{root_record}");
    assert!(physical.starts_with("replace-target-"));
    assert_ne!(candidate, physical);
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
    assert_eq!(scope.connection_id.as_deref(), Some(candidate.as_str()));
    let answer =
        original_callback(&mut client, &db, root_record, cutoff, "connection.answer").await;
    assert_eq!(answer.original()["in_reply_to"], request);
    let callback =
        original_callback(&mut client, &db, root_record, cutoff, "connection.offer").await;
    let readiness = decoded_readiness::answer(&mut client, &callback, &scope, cutoff).await;
    // The candidate starts its own RTP source during decoded preparation.
    // Keep that SSRC, sequence and clock through the cut and later revocation.
    let selected_ssrc = readiness.input_ssrc;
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
        let steps = movement(&db, &command.operation_id);
        assert_eq!(steps.iter().filter(|s| s.get("Issue").is_some()).count(), 1);
        !steps.iter().any(|s| s.get("Finish").is_some())
    };
    assert_eq!(
        pause.pending_public_target_current(root_record, &candidate, false),
        Some(true)
    );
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
        first_sip_markers_from(phone, &mut selected, selected_ssrc, 4, 20).await;
        assert!(
            candidate_missing(),
            "held SQLite writer still excludes the original Ready write"
        );
    })
    .catch_unwind()
    .await;
    if observed.is_err() {
        eprintln!(
            "retained SIP before Ready: {:?}",
            pause.retained_sip_evidence(root_record)
        );
    }
    sql.execute_batch("ROLLBACK").unwrap();
    drop(sql);
    if let Err(failure) = observed {
        std::panic::resume_unwind(failure);
    }
    let completed = operation_watch::observe(
        f,
        &key.id,
        &command.operation_id,
        operation_watch::Need::Completed,
        Duration::from_secs(10),
    )
    .await;
    let steps = movement(&db, &command.operation_id);
    assert_eq!(
        steps.iter().filter(|s| s.get("Finish").is_some()).count(),
        1
    );
    assert_eq!(completed.record_id.as_str(), root_record);
    let result = completed.result.as_ref().unwrap();
    assert_eq!(result["connection_id"], candidate);
    assert_eq!(result["generation"], 2);
    let sibling_runtime = f
        .server
        .store
        .held_origin_for_test("native-session", &retained.id)
        .unwrap()
        .runtime_connection_id()
        .to_owned();
    let sibling = f
        .server
        .store
        .authenticate(&retained.config.as_ref().unwrap().credential)
        .unwrap();
    f.server
        .store
        .revoke(&admin, &sibling.credential_id)
        .unwrap();
    let session = f
        .server
        .service
        .canonical_session_metadata_for_test("native-session")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        let sibling = rvoip_core::ids::ConnectionId::from_string(sibling_runtime.clone());
        loop {
            let changed = f.server.service.journal_change_for_test();
            if !session.read().unwrap().connections.contains_key(&sibling) {
                break;
            }
            changed.await;
        }
    })
    .await
    .expect("exact revoked sibling must leave the Core");
    first_sip_markers_from(phone, &mut selected, selected_ssrc, 10, 40).await;
    let denied = pause.check_independent_sip_publisher(root_record, &sibling_runtime);
    let signer = f
        .server
        .store
        .authenticate(&selected.config.as_ref().unwrap().credential)
        .unwrap();
    f.server
        .store
        .revoke(&admin, &signer.credential_id)
        .unwrap();
    assert!(
        denied(),
        "a revoked candidate must fence both a queued packet and fresh SIP ingress"
    );
    selected.client.shutdown().await.unwrap();
    retained.client.close();
    assert_eq!(
        phone.unique(),
        1,
        "the selected SIP dialog must remain the original call"
    );
}
