//! Public command, private preview A and a distinct public B receiver.
//! All three signed peers use loopback ICE. Neither a queued frame nor a
//! completed operation alone can satisfy an original decoder assertion.
use super::super::super::replacement::signed_original_status;
use super::*;
use tokio::time::{timeout, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_decodes_private_and_public_video() {
    scenario(false, false, None, false).await;
}

/// The same move by a device that signs with an ES256 key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_with_an_es256_key_decodes_private_and_public_video() {
    scenario_signed("ES256", false, false, None, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_bridges_the_same_receiver_across_the_cut() {
    scenario(true, false, None, false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_cancels_after_old_video_seal_and_resumes_the_same_receivers() {
    scenario(false, true, None, false).await;
}

#[cfg(feature = "test-support")]
#[path = "owner/cancellation.rs"]
mod cancellation;
#[path = "owner/commands.rs"]
mod commands;
#[path = "owner/end.rs"]
mod end;
#[cfg(feature = "test-support")]
#[path = "owner/generations.rs"]
mod generations;
#[path = "owner/offer.rs"]
mod offer;
#[path = "owner/bridge.rs"]
mod pre_cut;
#[path = "owner/receipt.rs"]
mod receipt;
#[path = "owner/restart.rs"]
mod restart;
#[cfg(feature = "test-support")]
#[path = "owner/revoked.rs"]
mod revoked;

/// The new device says it is ready while the conversation is in use, and
/// its credential is really revoked before the conversation is free again.
/// It is never told that it is ready, it is signed off, nothing is switched,
/// the old device and the person who stays keep sound and picture, and the
/// move ends as failed.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_revoked_at_a_busy_ready_never_takes_the_call() {
    scenario(false, false, None, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_ends_only_the_adopted_webrtc_successor() {
    scenario(false, false, Some(end::Release::Joined), false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local VP8 decoder and fixture set"]
async fn a_signed_owner_cannot_confirm_end_after_losing_the_driver_join() {
    scenario(false, false, Some(end::Release::Lost), false).await;
}

async fn scenario(bridge: bool, cancel: bool, release: Option<end::Release>, revoke: bool) {
    scenario_signed("EdDSA", bridge, cancel, release, revoke).await
}

async fn scenario_signed(
    algorithm: &str,
    bridge: bool,
    cancel: bool,
    release: Option<end::Release>,
    revoke: bool,
) {
    let pair::Pair {
        f,
        host,
        cid,
        initiator,
        recipient,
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
    } = pair::connected(algorithm, true, false, bridge).await;
    eprintln!("before replacement: OLD received 880Hz/blue, retained received 440Hz/red; verified actual Opus samples and VP8 RGB24 frames");
    #[cfg(feature = "test-support")]
    let original = generations::Original::capture(&f);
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
    } = offer::start(
        &f,
        &host,
        &mut first,
        &cid,
        &initiator,
        operation,
        bridge,
        release.is_some(),
    )
    .await;
    #[cfg(feature = "test-support")]
    original.retained(&f, &candidate);
    senders.push(opus::producer(&replacement, 660.0));
    senders.push(video_producer(&replacement, red.clone()));
    let mut c = receive(&replacement, 2).await;
    let (decoded_samples, painted) = private_marker::with_original_playout(
        [&mut a.audio, &mut a.video, &mut b.audio, &mut b.video],
        async {
            let n = decoded_private_audio(&mut c.audio).await;
            let painted = private_marker::picture_once(
                &mut c.video,
                &blue,
                "private-target-first-blue-keyframe",
                &directory,
                false,
            )
            .await;
            (n, painted)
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
    observation["video"] = json!({"stream_id":public_intent.preview_stream_id,"decoded_frames":1,"painted_frames":painted,"decoded_keyframes":1,"decoder_startup":"fresh-peer-first-decoded-frame"});
    let mut ready = renew(media);
    ready["payload"]["replacement_preparation"]["profile"] = json!("connect-replacement-ready-v1");
    ready["payload"]["replacement_preparation"]["readiness"] = observation;

    let until = Instant::now() + Duration::from_secs(10);
    let public_ready = private_marker::with_original_playout(
        [&mut a.audio, &mut a.video, &mut b.audio, &mut b.video],
        async {
            submit_original_ready(&mut target_peer, ready.clone(), &cid, operation, &record).await;
            if bridge {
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
            }
        },
    )
    .await
    .expect("OLD and retained streams remain open during receiver B preparation");
    eprintln!(
        "public B: independently decoded first blue VP8 keyframe at the original MID and SSRC"
    );
    #[cfg(feature = "test-support")]
    original.retained(&f, &candidate);
    if cancel {
        retained_marker.as_ref().unwrap().pause().await;
    }
    let response = if revoke {
        None
    } else {
        submit_original_ready(
            &mut target_peer,
            public_ready.clone(),
            &cid,
            operation,
            &record,
        )
        .await
    };
    if revoke {
    } else if let Some(problem) = response {
        eprintln!(
            "public Ready response uncertain, code={} reason={}",
            problem.code, problem.reason
        );
    } else {
        eprintln!("signed public Ready received the original correlated ACK");
    }
    if revoke {
        #[cfg(feature = "test-support")]
        revoked::at_a_busy_ready(
            &f,
            &host,
            &mut controller,
            &cid,
            operation,
            &record,
            &mut target_peer,
            &target_config,
            &mut first,
            &initiator,
            revision,
            public_ready.clone(),
            &mut a,
            &mut b,
            &red,
            &blue,
            &directory,
        )
        .await;
    } else if cancel {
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
        #[cfg(feature = "test-support")]
        original.retained(&f, &candidate);
    } else {
        private_marker::with_original_playout(
            [&mut b.audio, &mut b.video, &mut c.audio, &mut c.video],
            receipt::observe(
                &f,
                &target_config,
                &mut target_peer,
                &cid,
                operation,
                &record,
                &candidate,
                &public_intent.public_stream_id,
                revision,
                ready,
                public_ready,
                decoded_samples,
                &host,
            ),
        )
        .await
        .expect("Retained and successor streams stay open during signed replay");
        #[cfg(feature = "test-support")]
        original.published(&f, &candidate);
        // Refuse the sibling and the stale revision BEFORE selecting fresh
        // audio/video markers. A still-open WSS socket is not media proof.
        let control = if let Some(release) = release {
            Some(
                private_marker::with_original_playout(
                    [&mut b.audio, &mut b.video, &mut c.audio, &mut c.video],
                    end::Control::admit(
                        &f,
                        &target_config,
                        &mut target_peer,
                        &cid,
                        operation,
                        &record,
                        &candidate,
                        &host,
                        release,
                    ),
                )
                .await
                .expect("Refused controls must preserve both active media paths"),
            )
        } else {
            None
        };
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
        if let Some(mut control) = control {
            control.revision = commands::run(
                &f,
                &target_config,
                &mut target_peer,
                &cid,
                &candidate,
                &initiator,
                &recipient,
                control.revision,
                &mut b,
                &mut c,
            )
            .await;
            restart::run(
                &f,
                &host,
                &target_config,
                &mut target_peer,
                &replacement,
                &cid,
                &candidate,
                control.revision,
                &mut b,
                &mut c,
            )
            .await;
            control
                .issue(&f, &host, &mut target_peer, &mut second, &initiator)
                .await;
        }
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
    if revoke {
        // The server may already have closed a revoked device's socket.
        let _ = target_peer.socket.close(None).await;
    } else {
        target_peer.socket.close(None).await.unwrap();
    }
    drop((first, second, target_peer));
    let shutdown = f.server.shutdown().await;
    if release.is_some_and(end::Release::lost) {
        assert_eq!(
            shutdown
                .expect_err("Lost driver receipt must fail drain")
                .to_string(),
            "Canonical shutdown failed: canonical runtime retirement; public Session failure: None"
        );
    } else {
        shutdown.unwrap();
    }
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
