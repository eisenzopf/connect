//! CO-R022 uses one signed A/V Session while a file in its Conversation is
//! verified through the application HTTP API. The Store owns the verification
//! barrier. The two client owners are independent in the ordinary case.
use super::*;
use base64::engine::general_purpose::STANDARD;
use connect_client::application::ApplicationClient;
use sha2::{Digest, Sha256};
use std::sync::{mpsc, Arc, Mutex};
use tokio::time::timeout;

#[path = "media_checks.rs"]
mod media_checks;

async fn file(client: &mut ApplicationClient, op: Operation) -> connect_protocol::Artifact {
    let Outcome::Artifact(value) = client.execute(op.try_into().unwrap()).await.unwrap() else {
        panic!("unexpected file response");
    };
    value
}

async fn upload(client: &mut ApplicationClient, cid: &str) -> Operation {
    let bytes = [0x35; 16_384];
    let start = file(
        client,
        Operation::ArtifactBegin {
            request_id: "begin-under-media".into(),
            conversation_id: cid.into(),
            name: "media-review.bin".into(),
            media_type: "application/octet-stream".into(),
            size: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            to: connect_protocol::messages::MessageAudience::all(),
            expires_at: None,
        },
    )
    .await;
    for (i, piece) in bytes.chunks_exact(8192).enumerate() {
        let offset = (i * piece.len()) as u64;
        let appended = file(
            client,
            Operation::ArtifactAppend {
                request_id: format!("append-under-media-{i}"),
                conversation_id: cid.into(),
                artifact_id: start.id.clone(),
                offset,
                data: STANDARD.encode(piece),
            },
        )
        .await;
        assert_eq!(appended.received, offset + piece.len() as u64);
    }
    Operation::ArtifactFinish {
        request_id: "finish-under-media".into(),
        conversation_id: cid.into(),
        artifact_id: start.id,
    }
}

// Generate a distinct luma marker after the receiver requests a keyframe.
// The independent decoder from the feedback fixture verifies the actual pixels.
async fn keyframe(index: u32) -> Vec<u8> {
    let mut frame = vec![(60 + 3 * index) as u8; 640 * 360];
    frame.resize(640 * 360 * 3 / 2, 128);
    let mut encoder = tokio::process::Command::new("ffmpeg")
        .args([
            "-nostdin",
            "-v",
            "error",
            "-f",
            "rawvideo",
            "-s",
            "640x360",
            "-pix_fmt",
            "yuv420p",
            "-i",
            "pipe:0",
            "-frames:v",
            "1",
            "-c:v",
            "libvpx",
            "-deadline",
            "realtime",
            "-threads",
            "1",
            "-f",
            "ivf",
            "pipe:1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    encoder
        .stdin
        .take()
        .unwrap()
        .write_all(&frame)
        .await
        .unwrap();
    let result = encoder.wait_with_output().await.unwrap();
    assert!(result.status.success(), "VP8 encoder did not run");
    assert_eq!(&result.stdout[..4], b"DKIF");
    let n = u32::from_le_bytes(result.stdout[32..36].try_into().unwrap()) as usize;
    assert_eq!(n + 44, result.stdout.len());
    assert_eq!(result.stdout[44] & 1, 0);
    result.stdout[44..].to_vec()
}

async fn audio(source: &sdk::Stream, receiver: &sdk::Stream, directory: &Path) {
    let sending = async {
        for index in 0..22u16 {
            let pcmu = (0..160)
                .map(|i| if i % 16 < 8 { 0x80 } else { 0 })
                .collect::<Vec<_>>();
            source
                .send_rtp(
                    sdk::RtpPacket::new(
                        u32::from(index),
                        rtp(0, index, u32::from(index) * 160, 0x726f3232, false, &pcmu),
                    )
                    .unwrap(),
                    options(),
                )
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let receiving = async {
        let mut encoded = Vec::new();
        while encoded.len() < 1600 {
            if let sdk::MediaPacket::Rtp(packet) = receiver.receive_packet(options()).await.unwrap()
            {
                encoded.extend_from_slice(packet.payload());
            }
        }
        assert!(media_checks::decoded_audio(directory, &encoded) > 500);
    };
    tokio::join!(sending, receiving);
}

#[derive(Clone, Copy)]
enum Ownership {
    Separate,
    Shared,
}

async fn observe(mode: Ownership) -> bool {
    let (f, publisher, subscriber, room, source, target) = start_feedback(true).await;
    let camera: sdk::StreamId = "feedback-camera".parse().unwrap();
    let mic: sdk::StreamId = "feedback-camera-audio".parse().unwrap();
    target
        .subscribe(
            NonEmpty {
                first: StreamSelector::Stream(camera.clone()),
                rest: vec![StreamSelector::Stream(mic.clone())],
            },
            sdk::StreamRevision::try_from(1).unwrap(),
            mutation("bulk-select"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    let send = source.stream_by_id(camera.clone());
    let recv = target.stream_by_id(camera);
    let mic_send = source.stream_by_id(mic.clone());
    // Audio is mixed into the receiver's negotiated stream. Video keeps
    // the original publisher's selected stream and independent epoch.
    let mic_recv = target.stream_by_id(
        target
            .native_negotiation()
            .unwrap()
            .unwrap()
            .streams
            .iter()
            .find(|s| s.medium == Medium::Audio && s.direction == Direction::Recvonly)
            .expect("negotiated receiving audio")
            .id
            .clone(),
    );
    let mut sequence = 0;
    publish(&send, media_checks::VP8, 0, &mut sequence).await;
    let (first, epoch) = receive(&recv, 0).await;
    assert_eq!(first, media_checks::VP8);
    media_checks::decoded_video(f.temp.path(), &first);

    let mut files = ApplicationClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let finish = upload(&mut files, room.id().as_str()).await;
    let Operation::ArtifactFinish { artifact_id, .. } = &finish else {
        unreachable!()
    };
    let expected_id = artifact_id.clone();
    let watched = expected_id.clone();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let (release, held) = mpsc::channel();
    let held = Mutex::new(held);
    f.server
        .store
        .set_artifact_verification_hook_for_test(Some(Arc::new(move |id| {
            if id == watched {
                entered.lock().unwrap().take().unwrap().send(()).unwrap();
                held.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(9))
                    .expect("held verifier must be released");
            }
        })))
        .unwrap();

    // The negative control deliberately keeps the client's media owner across
    // the HTTP file finish. The server verifies the same bytes in both runs.
    let publisher_owner = Arc::new(tokio::sync::Mutex::new((send, mic_send)));
    let ownership = Arc::clone(&publisher_owner);
    let completing = tokio::spawn(async move {
        let _hold = match mode {
            Ownership::Shared => Some(ownership.lock().await),
            Ownership::Separate => None,
        };
        file(&mut files, finish).await
    });
    timeout(Duration::from_secs(4), waiting)
        .await
        .expect("verification was never held")
        .unwrap();
    let media = async {
        let owner = publisher_owner.lock().await;
        let (send, mic_send) = &*owner;
        let repair = async {
            recv.request_keyframe(options()).await.unwrap();
            let hint = send.receive_video_feedback(options()).await.unwrap();
            assert_eq!(hint.ssrc(), 0x74657374);
            assert!(send.video_feedback_is_current(&hint).unwrap());
            let fresh = keyframe(5).await;
            publish(send, &fresh, 5, &mut sequence).await;
            let (received, current) = receive(&recv, 5).await;
            assert_eq!(current, epoch);
            assert_eq!(received, fresh);
            decode(f.temp.path(), &received, 5).await;
        };
        tokio::join!(audio(mic_send, &mic_recv, f.temp.path()), repair);
    };
    tokio::pin!(media);
    let advanced = timeout(Duration::from_secs(3), &mut media).await.is_ok();
    assert!(
        !completing.is_finished(),
        "file escaped its verification barrier"
    );
    release.send(()).unwrap();
    let ready = completing.await.unwrap();
    assert_eq!(ready.id, expected_id);
    assert_eq!(ready.state, "ready");
    f.server
        .store
        .set_artifact_verification_hook_for_test(None)
        .unwrap();
    if !advanced {
        timeout(Duration::from_secs(4), &mut media)
            .await
            .expect("same media must recover when verification resumes");
    }
    publisher.close(options()).await.unwrap();
    subscriber.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
    advanced
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r022_decoded_av_and_keyframe_repair_during_file_verification() {
    assert!(
        observe(Ownership::Separate).await,
        "fresh A/V and PLI repair must precede file completion"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "CO-R022 deliberate causal failure with the publisher held by a real file finish"]
async fn co_r022_file_work_on_the_media_owner_blocks_decoded_progress() {
    assert!(
        observe(Ownership::Shared).await,
        "held file verification blocked fresh A/V and PLI repair"
    );
}
