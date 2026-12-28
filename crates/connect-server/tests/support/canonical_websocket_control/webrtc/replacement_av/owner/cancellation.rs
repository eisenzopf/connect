//! The publisher stops producing pictures after the first B decode. Once
//! the actual old egress is sealed there is no new keyframe to publish.
use super::*;
use connect_client::canonical::CommandScope;
pub(super) async fn after_seal(
    f: &Fixture,
    host: &Arc<SignalingHost>,
    controller: &mut CanonicalHttpClient,
    cid: &str,
    operation: &str,
    record: &str,
    target: &mut Peer,
    first: &mut Peer,
    initiator: &str,
    revision: u64,
    marker: &private_marker::Marker,
    a: &mut Received,
    b: &mut Received,
    green: &[u8],
    red: &[u8],
    directory: &Path,
) {
    let until = Instant::now() + Duration::from_secs(5);
    let ordinal = private_marker::until_phase(Some(until), "sealed actual OLD video", async {
        loop {
            if let Some(ordinal) = f.server.service.sealed_original_video_for_test(record) {
                break ordinal;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(f
        .server
        .service
        .sealed_original_video_for_test("foreign")
        .is_none());
    eprintln!("sealed at actual OLD ordinal {ordinal}");
    let status = signed_original_status(target, cid, operation).await;
    // Sealed, but the switch has not been made.
    assert!(
        matches!(status["state"].as_str(), Some("preparing" | "committing")),
        "{status}"
    );
    assert_eq!(
        status["webrtc_public_video_phase"]["phase"],
        "decoded-ready"
    );
    assert!(status.get("receiver_video_release").is_none());
    let reply = controller
        .request_value(
            "operation.cancel",
            json!({"operation_id":operation,"reason":"cancel sealed B before physical publication"}),
            CommandScope {
                operation_id: Some("rtc-sealed-cancel".into()),
                conversation_id: Some(cid.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    reply.ack().unwrap();
    let decision = reply
        .frames
        .iter()
        .find(|frame| frame.kind() == "operation.updated")
        .expect("a cancellation decision accompanies the ACK")
        .original();
    // The answer says whether the cancel came before the move's own end. Only
    // then is `cancelled` the one right ending.
    let decided = &decision["payload"]["result"];
    eprintln!("cancel decided: {decided}");
    assert_eq!(decided["target_operation_id"], operation, "{decision:?}");
    assert_eq!(decided["disposition"], "cancel_requested", "{decision:?}");
    private_marker::until_phase(
        Some(until),
        "only the original cancelled B retired",
        async {
            while host.adapter().route_count() != 2 || host.available_slots() != 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await;
    // The routes go before the result is recorded.
    private_marker::until_phase(
        Some(until),
        "recorded cancellation",
        cancelled(target, cid, operation),
    )
    .await;
    let status = signed_original_status(target, cid, operation).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    assert_eq!(status["native_replacement_prepared"], false);
    assert!(status.get("receiver_video_release").is_none());
    assert_eq!(
        session_role_snapshot(first, cid, initiator).await.0,
        revision
    );
    assert_eq!(host.adapter().total_allocations(), 3);
    drain(a);
    drain(b);
    marker.select(1230.0, green);
    opus::tone(&mut a.audio, 1230.0, false).await;
    opus::tone(&mut b.audio, 440.0, false).await;
    private_marker::picture(
        &mut a.video,
        green,
        "cancelled-B-OLD-restored-green",
        directory,
        private_marker::MarkerColor::Green,
        until,
    )
    .await;
    private_marker::picture_once_before(
        &mut b.video,
        red,
        "cancelled-B-retained-still-red",
        directory,
        true,
        until,
    )
    .await;
    eprintln!("cancelled after actual OLD ordinal {ordinal}; OLD decoded new 1230Hz/green on same stream, retained decoded 440Hz/red without topology advance");
}

/// Ask once, then listen: the server tells this browser when the move ends.
/// A move that ends in any other way, or is still made, is a failure.
async fn cancelled(target: &mut Peer, cid: &str, operation: &str) {
    let mut request = envelope("operation.get", json!({"operation_id":operation}));
    request["cid"] = json!(cid);
    request["sid"] = json!("http3-media-session");
    request["connid"] = json!("rtc-connection-0");
    let id = target.send(request, true).await;
    let (mut answered, mut ended) = (false, false);
    let mut frames = std::mem::take(&mut target.notices);
    while !(answered && ended) {
        for frame in frames.drain(..) {
            assert!(
                frame["payload"].get("receiver_video_release").is_none(),
                "the cancelled move was made: {frame:?}"
            );
            if frame["in_reply_to"] == id {
                assert_ne!(frame["type"], "error", "{frame:?}");
                answered |= frame["type"] == "ack";
            }
            if frame["type"] == "operation.updated" && frame["payload"]["operation_id"] == operation
            {
                match frame["payload"]["state"].as_str() {
                    Some("cancelled") => ended = true,
                    Some("accepted" | "preparing" | "committing") => {}
                    _ => panic!("the cancelled move ended otherwise: {frame:?}"),
                }
            }
        }
        if !(answered && ended) {
            frames.push(target.read_frame().await.original().clone());
        }
    }
}
