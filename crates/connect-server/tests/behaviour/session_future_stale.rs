//! A rejected selector cannot qualify an unrelated stream that arrives later.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_participant_revision_cannot_extend_an_audio_selection_to_a_new_camera() {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (publisher, sending, subscriber, receiving) = room::open(&f).await;
    let (source, target, participant) = room::peers(&sending, &receiving).await;
    let selector = |kinds| {
        one(StreamSelector::Participant {
            participant_id: participant.participant_id.clone(),
            kinds,
        })
    };
    let audio_only = target
        .subscribe(
            selector(Some(one(Medium::Audio))),
            revision(1),
            mutation("future-audio-only"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(audio_only.value.stream_revision, revision(2));
    assert!(audio_only.snapshot.record_id.is_some());

    let stale = target
        .subscribe(selector(None), revision(1), mutation("stale-select-all"))
        .await
        .unwrap();
    let denied = stale.status(options()).await.unwrap();
    assert_eq!(denied.key.operation_id.as_str(), "stale-select-all");
    assert_eq!(denied.state, sdk::OperationState::Failed);
    assert_eq!(denied.problem.as_ref().unwrap()["code"], "conflict");
    assert!(denied.record_id.is_some());
    assert_ne!(denied.record_id, audio_only.snapshot.record_id);
    eprintln!(
        "old revision refused, prior audio {:?}, conflicting selector {:?}",
        audio_only.snapshot.record_id, denied.record_id
    );

    // The only video binding here is the old generic receive port. It cannot
    // stand in for this new source. The publisher sends real frames throughout.
    let before = target.native_negotiation().unwrap().unwrap();
    assert_eq!(before.stream_revision, revision(2));
    assert!(before
        .streams
        .iter()
        .any(|s| s.id.as_str() == "monitor-video"
            && s.medium == Medium::Video
            && s.direction == Direction::Recvonly));
    let camera = room::publish(&sending, &participant).await;
    let voice = source.stream_by_id("voice".parse().unwrap());
    let video = camera.stream_by_id(CAMERA.parse().unwrap());
    let audio = target.stream_by_id("monitor-audio".parse().unwrap());
    let generic = target.stream_by_id("monitor-video".parse().unwrap());
    drain(&audio).await;
    let clock = Instant::now();
    let (_, av) = tokio::join!(
        send(voice.clone(), video.clone(), 0, clock),
        receive(audio.clone(), generic, false)
    );
    assert!(av.1.is_none());
    let loud = media::decoded_audio(f.temp.path(), &av.0);
    let negotiation = target.native_negotiation().unwrap().unwrap();
    assert_eq!(negotiation.stream_revision, revision(2));
    assert!(!negotiation.streams.iter().any(|s| s.id.as_str() == CAMERA));
    assert!(target.native_reconciliation().unwrap().is_none());
    assert_eq!(
        stale.status(options()).await.unwrap().record_id,
        denied.record_id
    );
    eprintln!("no deferred reoffer or generic video, {loud} loud PCMU samples at revision 2");

    let valid = target
        .subscribe(
            one(StreamSelector::Stream(CAMERA.parse().unwrap())),
            revision(2),
            mutation("select-real-camera"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert!(valid.value.resources_changed);
    assert_eq!(valid.value.stream_revision, revision(3));
    assert_ne!(valid.snapshot.record_id, denied.record_id);
    drain(&audio).await;
    let incoming = target.stream_by_id(CAMERA.parse().unwrap());
    let (_, av) = tokio::join!(
        send(voice, video, 100, clock),
        receive(audio, incoming, true)
    );
    media::decoded_audio(f.temp.path(), &av.0);
    let pixels = media::decoded_video(f.temp.path(), &av.1.unwrap());
    eprintln!("fresh explicit selection decoded {pixels} RGB bytes at revision 3");
    subscriber.close(options()).await.unwrap();
    publisher.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
