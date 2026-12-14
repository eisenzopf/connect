//! Public command, private preview A and a distinct public B receiver.
//! All three signed peers use loopback ICE. Neither a queued frame nor a
//! completed operation alone can satisfy an original decoder assertion.
use super::super::super::replacement::signed_original_status;
use super::*;
use tokio::time::{timeout, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_decodes_private_and_public_video() {
    scenario(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_bridges_the_same_receiver_across_the_cut() {
    scenario(true, false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_cancels_after_old_video_seal_and_resumes_the_same_receivers() {
    scenario(false, true).await;
}

#[cfg(feature = "test-support")]
#[path = "owner/cancellation.rs"]
mod cancellation;
#[path = "owner/offer.rs"]
mod offer;
#[path = "owner/bridge.rs"]
mod pre_cut;

async fn scenario(bridge: bool, cancel: bool) {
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
    let operation = "rtc-full-av-replacement";
    let offer::Target {
        mut controller,
        record,
        candidate,
        revision,
        replacement,
        target_config,
        mut target_peer,
        challenge,
        media,
        allocation,
        public_intent,
    } = offer::start(&f, &host, &mut first, &cid, &initiator, operation, bridge).await;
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
    let public_ready = if bridge {
        pre_cut::decode(
            &mut target_peer,
            &replacement,
            &mut c,
            &allocation,
            &public_intent,
            &blue,
            &directory,
            until,
        )
        .await
    } else {
        decode_original_public_video(
            &mut target_peer,
            &replacement,
            &mut c,
            &allocation,
            &public_intent,
            &blue,
            &directory,
            until,
        )
        .await
    };
    eprintln!(
        "public B: independently decoded first blue VP8 keyframe at the original MID and SSRC"
    );
    if cancel {
        retained_marker.as_ref().unwrap().pause();
    }
    submit_original_ready(
        &mut target_peer,
        public_ready.clone(),
        &cid,
        operation,
        &record,
    )
    .await;
    if cancel {
        #[cfg(feature = "test-support")]
        cancellation::after_seal(
            &f,
            &host,
            &mut controller,
            &cid,
            operation,
            &record,
            &mut target_peer,
            &mut first,
            &initiator,
            revision,
            retained_marker.as_ref().unwrap(),
            &mut a,
            &mut b,
            &green.unwrap(),
            &red,
            &directory,
        )
        .await;
    } else {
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
    }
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
