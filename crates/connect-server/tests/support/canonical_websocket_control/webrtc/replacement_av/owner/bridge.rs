//! Same actual B MID/SSRC first decodes the pre-cut keyframe and later
//! decodes a frame on or beyond the signed provisional RTP floor.
use super::*;
use connect_protocol::{
    replacement_receiver_video_release::{PresentationFloor, ReceiverVideoRelease},
    webrtc_public_video_bridge as bridge,
    webrtc_public_video_phase::{Phase, DECODER_STARTUP, READY_PROFILE},
    webrtc_video_receive_reservation::Intent,
};

pub(super) async fn decode(
    target: &mut Peer,
    replacement: &Arc<RvoipPeerConnection>,
    received: &mut Received,
    allocation: &Value,
    intent: &Intent,
    blue: &[u8],
    directory: &Path,
    until: Instant,
) -> Value {
    let cid = allocation["cid"].as_str().unwrap();
    let operation = allocation["operation_id"].as_str().unwrap();
    let record = allocation["payload"]["replacement_preparation"]["operation_record_id"]
        .as_str()
        .unwrap();
    let feeding: bridge::Feeding =
        private_marker::until_phase(Some(until), "original bridge feeding", async {
            loop {
                let status = signed_original_status(target, cid, operation).await;
                assert_eq!(status["record_id"], record);
                assert_eq!(status["state"], "preparing", "{status}");
                let feeding = &status["webrtc_public_video_bridge"]["feeding"];
                if !feeding.is_null() {
                    assert_eq!(
                        status["webrtc_public_video_phase"]["phase"],
                        "negotiated-never-fed"
                    );
                    break serde_json::from_value(feeding.clone()).unwrap();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    let binding = &feeding.binding;
    binding.validate(intent).unwrap();
    let pc = replacement.peer_connection().unwrap();
    let mut selected = None;
    for port in pc.get_transceivers().await {
        if port.mid().await.unwrap().as_deref() == Some(binding.mid.as_str()) {
            assert!(selected.replace(port).is_none());
        }
    }
    let port = selected.unwrap();
    let receiver = private_marker::until_phase(Some(until), "original bridge receiver", async {
        loop {
            if let Some(receiver) = port.receiver().await.unwrap() {
                break receiver;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let track = receiver.track().clone();
    let stream = from_tracks(
        StreamId::from_string(&binding.stream_id),
        CodecInfo::from_name_with_defaults("vp8"),
        replacement.local_video_track().unwrap(),
        replacement.local_video_ssrc().unwrap(),
        binding.payload_type,
        Some(track.clone()),
    );
    let mut video = stream.try_frames_in().unwrap();
    let frame = private_marker::until_phase(Some(until), "original B pre-cut frame", video.recv())
        .await
        .unwrap();
    let stamp = frame.timestamp_rtp;
    assert_eq!(frame.payload_type, Some(binding.payload_type));
    assert!(track.ssrcs().await.contains(&binding.primary_ssrc));
    private_marker::decode(
        frame,
        blue,
        "B-pre-cut-blue",
        directory,
        private_marker::MarkerColor::Blue,
        until,
    )
    .await;
    let status = signed_original_status(target, cid, operation).await;
    assert!(status["receiver_video_pre_cut_keyframes"]
        .as_array()
        .unwrap()
        .contains(&json!(stamp)));
    let mut ready = renew(allocation.clone());
    ready["payload"]["replacement_preparation"] = json!({
        "profile":bridge::READY_PROFILE,"operation_record_id":record,
        "bridge_readiness":{"reservation_id":intent.reservation_id,"nonce":feeding.bridge_readiness.nonce,"binding":binding,
            "decoded_rtp_timestamp":stamp,"decoded_frames":1,"decoder_startup":bridge::DECODER_STARTUP}
    });
    let mut wrong = renew(ready.clone());
    wrong["payload"]["replacement_preparation"]["bridge_readiness"]["decoded_rtp_timestamp"] =
        json!(stamp ^ 1);
    denied_ready(target, wrong).await;
    assert!(
        submit_original_ready(target, ready.clone(), cid, operation, record)
            .await
            .is_none()
    );
    let (cut, nonce, floor) =
        private_marker::until_phase(Some(until), "first B output after anchor", async {
            loop {
                let status = signed_original_status(target, cid, operation).await;
                assert_eq!(status["state"], "preparing", "{status}");
                assert_eq!(
                    status["webrtc_public_video_bridge"]["decoded_ready"],
                    ready["payload"]["replacement_preparation"]
                );
                if !status["receiver_video_post_cut"].is_null() {
                    let floor: ReceiverVideoRelease =
                        serde_json::from_value(status["receiver_video_post_cut"].clone()).unwrap();
                    floor.validate_post_cut().unwrap();
                    let Phase::CutBoundPostF {
                        binding: actual,
                        source_cut_id,
                        public_readiness,
                        ..
                    } = serde_json::from_value(status["webrtc_public_video_phase"].clone())
                        .unwrap()
                    else {
                        panic!("missing original cut")
                    };
                    assert!(actual == *binding);
                    assert_eq!(floor.source_cut_id, source_cut_id);
                    assert_eq!(floor.operation_record_id, record);
                    let PresentationFloor::WebrtcRtp {
                        first_public_rtp_timestamp,
                        primary_ssrc,
                        physical_writer_incarnation,
                    } = floor.floor
                    else {
                        panic!("unexpected native floor")
                    };
                    assert_eq!(primary_ssrc, binding.primary_ssrc);
                    assert_eq!(
                        physical_writer_incarnation,
                        binding.physical_writer_incarnation
                    );
                    break (
                        source_cut_id,
                        public_readiness.nonce,
                        first_public_rtp_timestamp,
                    );
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    let after = private_marker::until_phase(Some(until), "post-anchor B keyframe", async {
        loop {
            let frame = video.recv().await.unwrap();
            if frame.timestamp_rtp.wrapping_sub(floor) < 0x8000_0000 {
                break frame;
            }
        }
    })
    .await;
    let post = after.timestamp_rtp;
    assert_ne!(stamp, post);
    assert!(Arc::ptr_eq(
        &track,
        port.receiver().await.unwrap().unwrap().track()
    ));
    let painted = private_marker::decode(
        after,
        blue,
        "B-post-anchor-blue",
        directory,
        private_marker::MarkerColor::Blue,
        until,
    )
    .await;
    eprintln!("bridge B decoded RTP {stamp}, rejected a changed coordinate, then decoded {post} on the same track at or after provisional RTP floor {floor}");
    received.streams.push(stream);
    received.video = video;
    let mut marker = renew(allocation.clone());
    marker["payload"]["replacement_preparation"] = json!({
        "profile":READY_PROFILE,"operation_record_id":record,
        "public_video_readiness":{"reservation_id":intent.reservation_id,"source_cut_id":cut,"nonce":nonce,
            "binding":binding,"decoded_frames":1,"painted_frames":painted,"decoded_keyframes":1,"decoder_startup":DECODER_STARTUP}
    });
    marker
}
