//! The regular HTTP transition plus a signed target allocation and media offer.
use super::*;
use connect_protocol::webrtc_video_receive_reservation::Intent;
pub(super) struct Target {
    pub controller: CanonicalHttpClient,
    pub record: String,
    pub candidate: String,
    pub revision: u64,
    pub replacement: Arc<RvoipPeerConnection>,
    pub target_config: CanonicalClientConfig,
    pub target_peer: Peer,
    pub challenge: Value,
    pub media: Value,
    pub allocation: Value,
    pub public_intent: Intent,
}

pub(super) async fn start(
    f: &Fixture,
    host: &Arc<SignalingHost>,
    first: &mut Peer,
    cid: &str,
    initiator: &str,
    operation: &str,
    bridge: bool,
    may_end: bool,
) -> Target {
    f.server
        .service
        .provision_identity_durable_keys(&f.client.identity_id)
        .await
        .unwrap();
    let (target_config, endpoint) = target_av(f, may_end).await;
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
    let mut controller_config = canonical_http_config(f);
    controller_config.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(controller_config).await.unwrap();
    let (revision, _) = session_role_snapshot(first, cid, initiator).await;
    let opt_in = json!({"profile":connect_protocol::webrtc_public_video_bridge::PROFILE,"carrier":"webrtc-rtp",
        "presentation":"exclusive-public","feed":"public-programme-private-decode"});
    let payload_extensions = if bridge {
        [("receiver_video_bridge".into(), opt_in.clone())].into()
    } else {
        Default::default()
    };
    let accepted = controller
        .transition(TransitionCommand {
            operation_id: operation.into(),
            conversation_id: cid.to_owned(),
            session_id: "http3-media-session".into(),
            connection_id: Some("rtc-connection-0".into()),
            expected_revision: revision,
            intent: TransitionIntent::Replace {
                endpoint_id: Some(endpoint),
                candidate_connid: None,
                retained_connid: "rtc-connection-1".into(),
                video: Some(ReplacementVideo {
                    publications: vec![ReplacementVideoStream {
                        previous: "rtc-video-0".into(),
                        replacement: "replacement-video-send".into(),
                    }],
                    receivers: vec![ReplacementVideoStream {
                        previous: "rtc-video-0".into(),
                        replacement: "replacement-video-receive".into(),
                    }],
                }),
            },
            payload_extensions,
        })
        .await
        .unwrap();

    let record = accepted.record_id.unwrap().as_str().to_owned();
    assert_eq!(accepted.operation_id.as_str(), operation);
    let candidate = format!("replacement_{record}");
    let replacement = RvoipPeerConnection::new(&config(), PeerRole::Offerer)
        .await
        .unwrap();
    replacement.add_local_audio_track().await.unwrap();
    replacement.add_local_video_track().await.unwrap();
    use rtc::rtp_transceiver::{
        rtp_sender::RtpCodecKind, RTCRtpTransceiverDirection, RTCRtpTransceiverInit,
    };
    replacement
        .peer_connection()
        .unwrap()
        .add_transceiver_from_kind(
            RtpCodecKind::Video,
            Some(RTCRtpTransceiverInit {
                direction: RTCRtpTransceiverDirection::Recvonly,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    let sdp = replacement.create_offer_and_gather().await.unwrap();
    let mut target_peer = Peer::open_config(f, &target_config).await;

    let status = timeout(Duration::from_secs(5), async {
        loop {
            let view = signed_original_status(&mut target_peer, &cid, operation).await;
            assert_eq!(view["record_id"], record);
            match view["state"].as_str() {
                Some("accepted") => tokio::time::sleep(Duration::from_millis(10)).await,
                Some("preparing") if view["native_replacement_prepared"] == true => break view,
                Some("preparing") => tokio::time::sleep(Duration::from_millis(10)).await,
                _ => panic!("Unexpected operation {view}"),
            }
        }
    })
    .await
    .unwrap();
    let public_intent: connect_protocol::webrtc_video_receive_reservation::Intent =
        serde_json::from_value(status["webrtc_video_receive_reservation"].clone()).unwrap();
    public_intent
        .validate_mapping("replacement-video-send", "replacement-video-receive")
        .unwrap();
    let mut allocation = scoped(
        &cid,
        2,
        "connection.offer",
        operation,
        0,
        json!({"substrate":"websocket+webrtc","capabilities":{"audio_codecs":[{"name":"opus","params":{"sample_rate":48000,"channels":1}}],"video_codecs":[{"name":"vp8","params":{"sample_rate":90000,"channels":0}}],"max_streams_per_connection":3,"identity_assurance_offered":"identified"},"streams_offered":[{"id":"replacement-audio","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]},{"id":"replacement-video-send","kind":"video","direction":"sendrecv","codec_preferences":["vp8"]},{"id":"replacement-video-receive","kind":"video","direction":"recvonly","codec_preferences":["vp8"]}],"substrate_setup":{"kind":"websocket+webrtc","sdp":sdp},"replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":record}}),
    );
    allocation["connid"] = json!(candidate);
    allocation["payload"]["webrtc_video_receive_reservation"] = json!(public_intent);

    if bridge {
        assert_eq!(status["webrtc_public_video_bridge"]["opt_in"], opt_in);
        assert!(status["webrtc_public_video_bridge"]["feeding"].is_null());
        allocation["payload"]["webrtc_public_video_bridge_opt_in"] = opt_in;
    }
    let mut foreign = renew(allocation.clone());
    foreign["payload"]["webrtc_video_receive_reservation"]["nonce"] = json!("other-reservation");
    let denied = target_peer.send(foreign, true).await;
    let reply = target_peer.read().await;
    assert_eq!(reply.kind(), "error");
    assert_eq!(reply.original()["in_reply_to"], denied);
    assert_eq!(host.adapter().total_allocations(), 2);
    command(&mut target_peer, allocation.clone()).await;
    assert_eq!(host.adapter().total_allocations(), 3);
    let mut media = renew(allocation.clone());
    media["payload"]["replacement_preparation"]["profile"] = json!("connect-replacement-media-v1");
    let id = target_peer.send(media.clone(), true).await;
    let answer = target_peer.read().await;
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    assert_eq!(answer.original()["in_reply_to"], id);
    let payload = &answer.original()["payload"];
    let challenge = payload["replacement_preparation"]["readiness"].clone();
    assert_eq!(challenge["stream_revision"], 2);
    assert_eq!(challenge["target_generation"], 2);
    assert_eq!(payload["streams_answered"][1]["direction"], "sendrecv");
    assert_eq!(payload["streams_answered"][2]["direction"], "sendonly");
    replacement
        .set_remote_answer(payload["substrate_setup"]["sdp"].as_str().unwrap())
        .await
        .unwrap();
    replacement
        .wait_connected(Duration::from_secs(5))
        .await
        .unwrap();

    Target {
        controller,
        record,
        candidate,
        revision,
        replacement,
        target_config,
        target_peer,
        challenge,
        media,
        allocation,
        public_intent,
    }
}
