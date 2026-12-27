//! A browser cannot take the connection name that a device move keeps.
use super::*;

fn plain_offer(cid: &str, operation: &str, connection: &str, sdp: &str) -> Value {
    let mut offer = scoped(
        cid,
        0,
        "connection.offer",
        operation,
        0,
        json!({
            "substrate":"websocket+webrtc", "capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":1,"identity_assurance_offered":"identified"},
            "streams_offered":[{"id":format!("{operation}-audio"),"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],
            "substrate_setup":{"kind":"websocket+webrtc","sdp":sdp}
        }),
    );
    offer["connid"] = json!(connection);
    offer
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_browser_cannot_take_the_name_reserved_for_a_move() {
    let f = configured_end_scope("EdDSA", 8, None, true).await;
    let host = SignalingHost::new(audio_config(), 3).unwrap();
    f.server
        .service
        .install_canonical_webrtc(host.clone())
        .unwrap();
    let call = canonical_webtransport_mixed::talking(&f).await;
    let cid = call.cid.clone();
    f.server
        .service
        .provision_identity_durable_keys(&f.client.identity_id)
        .await
        .unwrap();
    let (browser_config, endpoint) = target(&f).await;
    let mut browser = Peer::open_config(&f, &browser_config).await;
    let (revision, _) = session_role_snapshot(&mut browser, &cid, &call.initiator).await;

    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["connection.replace".into(), "operation.cancel".into()]);
    let expires = chrono::Utc::now().timestamp() + 600;
    let key = f.server.store.issue(&f.client.identity_id, scope, expires);
    let mut controller = canonical_http_config(&f);
    controller.credential = key.unwrap().token;
    let mut controller = CanonicalHttpClient::open(controller).await.unwrap();
    let accepted = controller
        .transition(TransitionCommand {
            operation_id: "move-keeps-its-name".into(),
            conversation_id: cid.clone(),
            session_id: "http3-media-session".into(),
            connection_id: Some("http3-media-connection-0".into()),
            expected_revision: revision,
            intent: TransitionIntent::Replace {
                endpoint_id: Some(endpoint),
                candidate_connid: None,
                retained_connid: "mixed-native-connection".into(),
                video: None,
            },
            payload_extensions: Default::default(),
        })
        .await
        .unwrap();
    let kept = format!(
        "replacement_{}",
        accepted.record_id.as_ref().unwrap().as_str()
    );

    let rtc = RvoipPeerConnection::new(&audio_config(), PeerRole::Offerer)
        .await
        .unwrap();
    let sdp = rtc.create_offer_and_gather().await.unwrap();
    // Even the move's own new device needs the move's offer to use the name.
    for operation in ["takes-the-name", "takes-the-name-again"] {
        let offer = plain_offer(&cid, operation, &kept, &sdp);
        let request = browser.send(offer, true).await;
        let refused = browser.read().await;
        assert_eq!(refused.original()["in_reply_to"], request);
        assert_eq!(refused.kind(), "error", "{:?}", refused.original());
        assert_eq!(
            refused.original()["payload"]["reason"],
            "operation_conflict"
        );
        assert_eq!(host.adapter().total_allocations(), 0);
    }
    // Only the name was wrong: the same offer under a free name is answered.
    let offer = plain_offer(&cid, "takes-a-free-name", "a-free-name", &sdp);
    let request = browser.send(offer, true).await;
    let answer = browser.read().await;
    assert_eq!(answer.original()["in_reply_to"], request);
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    assert_eq!(host.adapter().total_allocations(), 1);

    rtc.close().await.unwrap();
    browser.socket.close(None).await.unwrap();
    drop(browser);
    call.wt.close().await;
    call.native.shutdown().await.unwrap();
    f.server.shutdown().await.unwrap();
}
