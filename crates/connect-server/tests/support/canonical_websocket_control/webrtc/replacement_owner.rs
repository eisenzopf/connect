//! Local signed WSS against the canonical host and three loopback ICE peers.
//! An answer and a connected peer are insufficient for decoder readiness.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_signed_owner_target_answers_once_and_stays_private_until_decoder_proof() {
    let Connected {
        f,
        host,
        cid,
        initiator,
        mut first,
        mut second,
        peers,
        senders,
    } = connected().await;
    let (stream_a, mut a) = opus::receiving(&peers[0], 0).await;
    let (stream_b, mut b) = opus::receiving(&peers[1], 1).await;
    opus::tone(&mut a, 880.0, false).await;
    opus::tone(&mut b, 440.0, false).await;

    f.server
        .service
        .provision_identity_durable_keys(&f.client.identity_id)
        .await
        .unwrap();
    let (target_config, endpoint) = target(&f).await;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["connection.replace".into(), "operation.cancel".into()]);
    let key = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut controller_config = canonical_http_config(&f);
    controller_config.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(controller_config).await.unwrap();
    let (revision, _) = session_role_snapshot(&mut first, &cid, &initiator).await;
    let operation = "rtc-live-signed";
    let accepted = controller
        .transition(TransitionCommand {
            operation_id: operation.into(),
            conversation_id: cid.clone(),
            session_id: "http3-media-session".into(),
            connection_id: Some("rtc-connection-0".into()),
            expected_revision: revision,
            intent: TransitionIntent::Replace {
                endpoint_id: Some(endpoint),
                candidate_connid: None,
                retained_connid: "rtc-connection-1".into(),
                video: None,
            },
            payload_extensions: Default::default(),
        })
        .await
        .unwrap();
    let record = accepted.record_id.as_ref().unwrap().as_str().to_owned();
    assert_eq!(accepted.operation_id.as_str(), operation);
    assert!(accepted.result.is_none());
    let candidate = format!("replacement_{record}");
    let replacement = RvoipPeerConnection::new(&opus::config(), PeerRole::Offerer)
        .await
        .unwrap();
    let sdp = replacement.create_offer_and_gather().await.unwrap();
    let mut target_peer = Peer::open_config(&f, &target_config).await;
    let mut offer = scoped(
        &cid,
        2,
        "connection.offer",
        operation,
        0,
        json!({
            "substrate":"websocket+webrtc", "capabilities":{"audio_codecs":[{"name":"opus","params":{"sample_rate":48000,"channels":1}}],"max_streams_per_connection":1,"identity_assurance_offered":"identified"},
            "streams_offered":[{"id":"replacement-audio","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]}],
            "substrate_setup":{"kind":"websocket+webrtc","sdp":sdp},
            "replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":record}
        }),
    );
    offer["connid"] = json!(candidate);
    let preparing = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let view = signed_original_status(&mut target_peer, &cid, operation).await;
            assert_eq!(view["record_id"], record);
            match view["state"].as_str() {
                Some("accepted") => tokio::time::sleep(Duration::from_millis(20)).await,
                Some("preparing") if view["native_replacement_prepared"] == true => break view,
                Some("preparing") => tokio::time::sleep(Duration::from_millis(20)).await,
                _ => panic!("unexpected replacement state {view}"),
            }
        }
    })
    .await
    .unwrap();
    assert!(preparing.get("result").is_none());
    assert_eq!(host.adapter().route_count(), 2);
    let mut denied = offer.clone();
    denied["payload"]["replacement_preparation"]["operation_record_id"] = json!("not-this-record");
    denied["id"] = json!(uuid::Uuid::new_v4().to_string());
    let request = target_peer.send(denied, true).await;
    let rejected = target_peer.read().await;
    assert_eq!(rejected.original()["in_reply_to"], request);
    assert_eq!(rejected.kind(), "error", "{:?}", rejected.original());
    assert_eq!(host.adapter().total_allocations(), 2);
    command(&mut target_peer, offer.clone()).await;
    let session = f
        .server
        .service
        .canonical_session_metadata_for_test("http3-media-session")
        .unwrap();
    // The same preparation again, signed as a new message, reserves nothing.
    for _ in 0..2 {
        assert_eq!(host.adapter().route_count(), 3);
        assert_eq!(host.adapter().total_allocations(), 3);
        assert_eq!(host.available_slots(), 0);
        assert_eq!(session.read().unwrap().connections.len(), 2);
        opus::tone(&mut a, 880.0, false).await;
        opus::tone(&mut b, 440.0, false).await;
        offer["id"] = json!(format!("env_{}", uuid::Uuid::new_v4().simple()));
        offer["ts"] = json!(chrono::Utc::now());
        command(&mut target_peer, offer.clone()).await;
    }
    let mut media = offer;
    media["ts"] = json!(chrono::Utc::now());
    media["id"] = json!(uuid::Uuid::new_v4().to_string());
    media["payload"]["replacement_preparation"]["profile"] = json!("connect-replacement-media-v1");
    let request = target_peer.send(media, true).await;
    let answer = target_peer.read().await;
    assert_eq!(answer.original()["in_reply_to"], request);
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    let body = &answer.original()["payload"];
    let marker = &body["replacement_preparation"];
    assert_eq!(marker["operation_record_id"], record);
    assert_eq!(marker["profile"], "connect-replacement-media-v1");
    assert_eq!(marker["readiness"]["source_generation"], 1);
    assert_eq!(marker["readiness"]["target_generation"], 2);
    assert_eq!(marker["readiness"]["stream_revision"], 2);
    assert!(marker["readiness"]["nonce"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    let sdp = body["substrate_setup"]["sdp"].as_str().unwrap();
    assert!(sdp.contains("opus/48000/2") && sdp.contains("a=candidate:"));
    replacement.set_remote_answer(sdp).await.unwrap();
    replacement
        .wait_connected(Duration::from_secs(5))
        .await
        .unwrap();
    let next = opus::producer(&replacement, 1320.0);
    let view = signed_original_status(&mut target_peer, &cid, operation).await;
    assert_eq!(view["state"], "preparing", "{view}");
    assert_eq!(view["record_id"], record);
    assert!(view.get("result").is_none());
    assert_eq!(host.adapter().total_allocations(), 3);
    assert_eq!(host.adapter().route_count(), 3);
    while a.try_recv().is_ok() {}
    while b.try_recv().is_ok() {}
    opus::tone(&mut a, 880.0, false).await;
    opus::tone(&mut b, 440.0, false).await;
    assert_eq!(
        session_role_snapshot(&mut first, &cid, &initiator).await.0,
        revision
    );
    controller
        .request_value(
            "operation.cancel",
            json!({"operation_id":operation,"reason":"cancel before decoder proof"}),
            CommandScope {
                conversation_id: Some(cid.clone()),
                operation_id: Some("rtc-prepared-cancel".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while host.adapter().route_count() != 2 || host.available_slots() != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("only the one reserved RTC route must retire");
    assert_eq!(session.read().unwrap().connections.len(), 2);
    let cancelled = signed_original_status(&mut target_peer, &cid, operation).await;
    assert_eq!(cancelled["record_id"], record);
    assert_eq!(
        cancelled["native_replacement_prepared"], false,
        "A retired original must not advertise the previous preparation"
    );
    assert!(cancelled.get("webrtc_public_video_phase").is_none());
    next.0.cancel();
    next.1.await.unwrap();
    while a.try_recv().is_ok() {}
    while b.try_recv().is_ok() {}
    opus::tone(&mut a, 880.0, false).await;
    opus::tone(&mut b, 440.0, false).await;
    replacement.close().await.unwrap();
    target_peer.socket.close(None).await.unwrap();
    stream_a.close().await.unwrap();
    stream_b.close().await.unwrap();
    for (stop, sender) in senders {
        stop.cancel();
        assert!(sender.await.unwrap() > 20);
    }
    for peer in peers {
        peer.close().await.unwrap();
    }
    first.socket.close(None).await.unwrap();
    second.socket.close(None).await.unwrap();
    drop(first);
    drop(second);
    drop(target_peer);
    f.server.shutdown().await.unwrap();
    assert_eq!(host.adapter().route_count(), 0);
    assert_eq!(host.available_slots(), 3);
}
