//! Public command, private preview A and a distinct public B receiver.
//! All three signed peers use loopback ICE. Neither a queued frame nor a
//! completed operation alone can satisfy an original decoder assertion.
use super::super::super::replacement::signed_original_status;
use super::*;
use tokio::time::{timeout, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_decodes_private_and_public_video() {
    let pair::Pair {
        f,
        host,
        cid,
        initiator,
        mut first,
        mut second,
        peers,
        mut senders,
        red,
        blue,
        green,
        directory,
        mut a,
        mut b,
        retained_marker,
        ..
    } = pair::connected("EdDSA", true, false).await;
    eprintln!("before replacement: OLD received 880Hz/blue, retained received 440Hz/red; verified actual Opus samples and VP8 RGB24 frames");
    f.server
        .service
        .provision_identity_durable_keys(&f.client.identity_id)
        .await
        .unwrap();
    let (target_config, endpoint) = target_av(&f).await;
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
    let mut controller_config = canonical_http_config(&f);
    controller_config.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(controller_config).await.unwrap();
    let (revision, _) = session_role_snapshot(&mut first, &cid, &initiator).await;
    let operation = "rtc-full-av-replacement";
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
            payload_extensions: Default::default(),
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
    let mut target_peer = Peer::open_config(&f, &target_config).await;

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
    senders.push(opus::producer(&replacement, 660.0));
    senders.push(video_producer(&replacement, red.clone()));
    let mut c = receive(&replacement, 2).await;
    let decoded_samples = private_marker::with_original_playout(
        [&mut a.audio, &mut a.video, &mut b.audio, &mut b.video],
        async {
            let n = decoded_private_audio(&mut c.audio).await;
            private_marker::picture_once(
                &mut c.video,
                &blue,
                "private-target-first-blue-keyframe",
                &directory,
                false,
            )
            .await;
            n
        },
    )
    .await
    .unwrap();
    eprintln!("private A: {decoded_samples} independently decoded Opus samples + one independently decoded blue VP8 keyframe");
    original_av(&mut a, &mut b, &red, &blue, &directory, "before-public").await;
    assert_eq!(host.adapter().route_count(), 3);
    let mut observation = challenge.clone();
    observation["audio"] =
        json!({"stream_id":"replacement-audio","decoded_samples":decoded_samples});
    // The preceding independent VP8 decode consumed exactly one actual source
    // keyframe on this new receiver. No RTP-only readiness is substituted.
    observation["video"] = json!({"stream_id":public_intent.preview_stream_id,"decoded_frames":1,"decoded_keyframes":1,"decoder_startup":"fresh-peer-first-decoded-frame"});
    let mut ready = renew(media);
    ready["payload"]["replacement_preparation"]["profile"] = json!("connect-replacement-ready-v1");
    ready["payload"]["replacement_preparation"]["readiness"] = observation;

    let until = Instant::now() + Duration::from_secs(10);
    submit_original_ready(&mut target_peer, ready.clone(), &cid, operation, &record).await;
    let public_ready = decode_original_public_video(
        &mut target_peer,
        &replacement,
        &mut c,
        &allocation,
        &public_intent,
        &blue,
        &directory,
        until,
    )
    .await;
    eprintln!(
        "public B: independently decoded first blue VP8 keyframe at the original MID and SSRC"
    );
    submit_original_ready(
        &mut target_peer,
        public_ready.clone(),
        &cid,
        operation,
        &record,
    )
    .await;
    let released = target_peer.read().await;
    assert_eq!(
        released.kind(),
        "connection.ready",
        "{:?}",
        released.original()
    );
    let release = &released.original()["payload"]["receiver_video_release"];
    let floor: connect_protocol::replacement_receiver_video_release::ReceiverVideoRelease =
        serde_json::from_value(release.clone()).unwrap();
    floor.validate().unwrap();
    assert_eq!(floor.operation_record_id, record);
    assert_eq!(floor.operation_id, operation);
    assert_eq!(floor.target_connection_id, candidate);
    assert_eq!(floor.stream_id, public_intent.public_stream_id);
    eprintln!(
        "released B: last OLD ordinal {}, first eligible native ordinal {}, {}",
        floor.original_frame.last_old_ordinal, floor.original_frame.ordinal, release["floor"]
    );
    let status = timeout(Duration::from_secs(5), async {
        loop {
            let view = signed_original_status(&mut target_peer, &cid, operation).await;
            assert_eq!(view["record_id"], record);
            match view["state"].as_str() {
                Some("preparing" | "committing") => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Some("completed") => break view,
                _ => panic!("Unexpected result {view}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(status["native_replacement_prepared"], false);
    assert_eq!(status["receiver_video_release"], *release);
    assert_eq!(status["result"]["session_revision"], revision + 1);
    assert!(submit_original_ready(
        &mut target_peer,
        renew(ready.clone()),
        &cid,
        operation,
        &record
    )
    .await
    .is_none());
    assert!(submit_original_ready(
        &mut target_peer,
        renew(public_ready.clone()),
        &cid,
        operation,
        &record
    )
    .await
    .is_none());
    let mut changed = renew(ready);
    changed["payload"]["replacement_preparation"]["readiness"]["audio"]["decoded_samples"] =
        json!(decoded_samples + 960);
    denied_ready(&mut target_peer, changed).await;
    let mut foreign = Peer::open_config(&f, &target_config).await;
    denied_ready(&mut foreign, renew(public_ready.clone())).await;
    foreign.socket.close(None).await.unwrap();
    drop(foreign);
    let mut changed = renew(public_ready);
    changed["payload"]["replacement_preparation"]["public_video_readiness"]["decoded_frames"] =
        json!(2);
    denied_ready(&mut target_peer, changed).await;
    assert_eq!(
        signed_original_status(&mut target_peer, &cid, operation).await,
        status
    );
    eprintln!("receipt: exact private and public observations acknowledged; changed counts and a distinct signed socket refused");
    timeout(Duration::from_secs(5), async {
        while host.adapter().route_count() != 2 || host.available_slots() != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(host.adapter().total_allocations(), 3);
    drain(&mut b);
    drain(&mut c);
    let green = green.unwrap();
    retained_marker.unwrap().select(1230.0, &green);
    opus::tone(&mut b.audio, 660.0, false).await;
    opus::tone(&mut c.audio, 1230.0, false).await;
    private_marker::picture_once(
        &mut b.video,
        &red,
        "retained-new-target-red",
        &directory,
        true,
    )
    .await;
    private_marker::picture(
        &mut c.video,
        &green,
        "new-public-B-post-cut-green",
        &directory,
        private_marker::MarkerColor::Green,
        Instant::now() + Duration::from_secs(5),
    )
    .await;
    eprintln!("after replacement: retained decoded 660Hz/red, B decoded fresh 1230Hz/green from the same original source, 2 live routes and 3 total allocations");
    for received in [a, b, c] {
        for stream in received.streams {
            stream.close().await.unwrap();
        }
    }
    for (stop, sender) in senders {
        stop.cancel();
        assert!(sender.await.unwrap() > 0);
    }
    for peer in peers {
        peer.close().await.unwrap();
    }
    replacement.close().await.unwrap();
    first.socket.close(None).await.unwrap();
    second.socket.close(None).await.unwrap();
    target_peer.socket.close(None).await.unwrap();
    drop((first, second, target_peer));
    f.server.shutdown().await.unwrap();
    assert_eq!(host.adapter().route_count(), 0);
    assert_eq!(host.available_slots(), 3);
}

async fn denied_ready(peer: &mut Peer, message: Value) {
    let id = peer.send(message, true).await;
    let response = peer.read().await;
    assert_eq!(response.original()["in_reply_to"], id);
    assert_eq!(response.kind(), "error", "{:?}", response.original());
    assert_eq!(
        response.original()["payload"],
        json!({"code":403,"category":"auth","reason":"forbidden"})
    );
}
