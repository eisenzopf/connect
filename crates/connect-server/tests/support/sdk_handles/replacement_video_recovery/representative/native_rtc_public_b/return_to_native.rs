//! Firefox owns the return operation. The original Rust device signs its own
//! candidate allocation and proves real private Opus/VP8 before the commit.
use super::*;

pub(super) async fn run(
    f: &Fixture,
    directory: &Path,
    browser: &mut tokio::process::Child,
    device: &CanonicalClientConfig,
    endpoint: &str,
    conversation: &str,
    session: &str,
    old_firefox: &str,
    retained: &str,
    encoder: &Path,
    original_source: &programme::Source,
    target: &mut Option<Candidate>,
    owners: &mut Vec<Work>,
    other_sessions: &[SharedProgress],
    stop: CancellationToken,
    began: Instant,
    programme_end: Instant,
) {
    let started = read_browser_file(
        directory,
        "return-started",
        browser,
        Instant::now() + Duration::from_secs(8),
    )
    .await;
    let operation = format!("{MIXED}-return");
    assert_eq!(started["operation_id"], operation);
    assert_eq!(started["reference"]["operation_id"], operation);
    assert_eq!(started["source"], old_firefox);
    assert_eq!(started["retained"], retained);
    assert_eq!(started["endpoint"], endpoint);
    assert_eq!(started["conversation"], conversation);
    assert_eq!(started["session"], session);
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let remaining = u128::from(started["expires_at_ms"].as_u64().unwrap())
        .checked_sub(now_ms)
        .unwrap();
    assert!(remaining > 0 && remaining <= 8000);
    let cutoff = Instant::now() + Duration::from_millis(remaining as u64);
    let command = TransitionCommand {
        operation_id: operation.clone(),
        conversation_id: conversation.into(),
        session_id: session.into(),
        connection_id: Some(old_firefox.into()),
        expected_revision: started["topology"].as_u64().unwrap(),
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint.into()),
            candidate_connid: None,
            retained_connid: retained.into(),
            video: Some(ReplacementVideo {
                publications: vec![ReplacementVideoStream {
                    previous: "mixed-target-video".into(),
                    replacement: "representative-return-video-0".into(),
                }],
                receivers: vec![ReplacementVideoStream {
                    previous: "mixed-target-incoming".into(),
                    replacement: "representative-return-incoming-0".into(),
                }],
            }),
        },
        payload_extensions: Default::default(),
    };
    let client = timeout_at(cutoff, CanonicalClient::open(device.clone()))
        .await
        .unwrap()
        .unwrap();
    let native = target.insert(Candidate {
        client,
        io: None,
        preparation: None,
        voice: 0,
        camera: 0,
        incoming: 0,
        force_key: Arc::new(AtomicBool::new(false)),
        retirement: None,
    });
    let root = timeout_at(cutoff, async {
        loop {
            let batch = native
                .client
                .request_value(
                    "operation.get",
                    json!({"operation_id":operation}),
                    scope(&command),
                )
                .await
                .unwrap();
            batch.ack().unwrap();
            let mut updates = batch
                .frames
                .iter()
                .filter(|frame| frame.kind() == "operation.updated");
            let value = &updates.next().unwrap().original()["payload"];
            assert!(updates.next().is_none());
            assert_eq!(value["operation_id"], operation);
            assert_eq!(value["record_id"], started["record"]);
            assert_eq!(value["command_type"], "connection.replace");
            match value["state"].as_str().unwrap() {
                // Acceptance precedes the worker's confirmed preparation. The
                // server reports that original effect on the signed projection.
                "preparing" if value["native_replacement_prepared"] == true => {
                    break serde_json::from_value(value.clone()).unwrap();
                }
                "accepted" | "preparing" => {}
                other => panic!("unexpected original Firefox return state {other}: {value}"),
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("original Firefox return did not reach preparation");
    attach_candidate_streams(
        native,
        &command,
        &root,
        0,
        "return",
        2,
        &f.config.database,
        cutoff,
        false,
    )
    .await;
    let progress = Arc::new(Mutex::new(Progress::default()));
    owners.push(spawn_candidate(
        native,
        0,
        3,
        encoder,
        original_source,
        progress.clone(),
        stop,
        began,
        programme_end,
    ));
    timeout_at(cutoff, async {
        while !fresh(&progress.lock().unwrap()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect(
        "original Rust device did not privately decode remote Opus and fragmented VP8 keyframe",
    );
    let ready = native.preparation.as_ref().unwrap();
    let candidate = ready.connection_id().unwrap().to_owned();
    assert_ne!(candidate, old_firefox);
    assert_eq!(
        (ready.source_generation(), ready.target_generation()),
        (2, 3)
    );
    let warmed = progress.lock().unwrap().clone();
    publish_file(
        directory,
        "return-started.ack",
        &json!({"operation_id":operation,"source_generation":ready.source_generation(),
        "target_generation":ready.target_generation(),"native_decoded_frames":warmed.frames,"native_decoded_fragmented_keys":warmed.fragmented_keys,
        "native_decoded_audio_samples":warmed.audio_samples}),
    );
    let overlap = read_browser_file(directory, "return-overlap", browser, cutoff).await;
    assert_eq!(overlap["record"], started["record"]);
    assert_eq!(overlap["source"], old_firefox);
    assert!(
        overlap["frames"].as_u64().unwrap() >= 3 && overlap["samples"].as_u64().unwrap() >= 2880
    );
    let privately_decoded = progress.lock().unwrap().clone();
    still_decoding(&warmed, &privately_decoded);
    let proof = ready
        .with_decoded(
            privately_decoded.audio_samples,
            Some(NativeDecodedVideoReadiness {
                decoded_frames: privately_decoded.frames,
                painted_frames: privately_decoded.frames,
                decoded_keyframes: privately_decoded.keys,
            }),
        )
        .unwrap();
    let ack = timeout_at(
        cutoff,
        native.client.confirm_native_replacement_ready(&proof),
    )
    .await
    .expect("original native readiness deadline")
    .unwrap();
    assert_eq!(ack.record_id, root.record_id);
    publish_file(
        directory,
        "return-overlap.ack",
        &json!({"operation_id":operation}),
    );
    let retired = read_browser_file(directory, "return-finished", browser, cutoff).await;
    assert_eq!(retired["record"], started["record"]);
    assert_eq!(retired["generation"], 3);
    assert_eq!(retired["target"], candidate);
    assert_eq!(retired["retired"], old_firefox);
    assert_eq!(retired["old_capture_closed"], true);
    assert_eq!(retired["old_rtc_state"], "closed");
    assert_eq!(retired["retained"], retained);
    let final_root = timeout_at(
        cutoff,
        native.client.operation_get(&operation, scope(&command)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(final_root.record_id, root.record_id);
    let final_root = serde_json::to_value(final_root).unwrap();
    assert_eq!(final_root["state"], "completed");
    assert_eq!(final_root["result"]["device_id"], device.device_id);
    assert_eq!(final_root["result"]["endpoint_id"], endpoint);
    assert_eq!(final_root["result"]["replaces"], old_firefox);
    let (at_video, at_audio) = {
        let mut p = progress.lock().unwrap();
        p.public = true;
        p.public_since = Some(Instant::now());
        (p.frames, p.audio_samples)
    };
    timeout_at(cutoff, async {
        loop {
            let live = {
                let p = progress.lock().unwrap();
                p.frames >= at_video + 3 && p.audio_samples >= at_audio + 2880
            };
            if live {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("returned public native decoder did not advance from the retained publisher");
    await_pooled_advancement(&other_sessions[2..], cutoff).await;
    let after = progress.lock().unwrap().clone();
    publish_file(
        directory,
        "return-finished.ack",
        &json!({"operation_id":operation,
        "native_public_decoded_frames":after.frames-at_video,"native_public_decoded_audio_samples":after.audio_samples-at_audio}),
    );
}

/// Firefox needs time to show its own pictures after the first `fresh`, and a
/// key picture comes about once a second. So its age says nothing here: the
/// key was proven before. Sound and picture must still be running now.
fn still_decoding(warmed: &Progress, now: &Progress) {
    let age = |at: Option<Instant>| at.map(|at| at.elapsed());
    let (sound, picture, key) = (age(now.last_audio), age(now.last_video), age(now.last_key));
    let running = |age: Option<Duration>| age.is_some_and(|age| age < AGE);
    let seen = format!(
        "last sound {sound:?} ago, last picture {picture:?} ago, last key picture {key:?} ago; \
         sound samples {} then {}, pictures {} then {}; waiting for a key picture: {}",
        warmed.audio_samples, now.audio_samples, warmed.frames, now.frames, now.video_waiting_key
    );
    eprintln!("original native device during the Firefox overlap: {seen}");
    assert!(
        running(sound) && now.audio_samples > warmed.audio_samples,
        "the SOUND stopped on the original native device during the overlap: {seen}"
    );
    assert!(
        running(picture) && now.frames > warmed.frames && !now.video_waiting_key,
        "the PICTURE stopped on the original native device during the overlap: {seen}"
    );
}

#[test]
fn an_old_key_picture_is_not_a_stopped_picture() {
    // Taken anew for each case, so that a slow machine does not age the next one.
    let ago = |ms| Instant::now().checked_sub(Duration::from_millis(ms));
    let warmed = Progress {
        frames: 1,
        audio_samples: 2880,
        ..Default::default()
    };
    let moving = || Progress {
        frames: 9,
        audio_samples: 12_480,
        last_key: ago(700),
        last_video: ago(20),
        last_audio: ago(10),
        ..Default::default()
    };
    still_decoding(&warmed, &moving());
    let red = |change: fn(&mut Progress)| {
        let mut stopped = moving();
        change(&mut stopped);
        let compared = AssertUnwindSafe(|| still_decoding(&warmed, &stopped));
        let panic = std::panic::catch_unwind(compared).unwrap_err();
        panic.downcast_ref::<String>().unwrap().clone()
    };
    assert!(red(|p| p.last_audio = p.last_key).contains("SOUND stopped"));
    assert!(red(|p| p.audio_samples = 2880).contains("SOUND stopped"));
    assert!(red(|p| p.last_video = p.last_key).contains("PICTURE stopped"));
    assert!(red(|p| p.frames = 1).contains("PICTURE stopped"));
    assert!(red(|p| p.video_waiting_key = true).contains("PICTURE stopped"));
}
