//! A real credential state change must stop the affected original route.
use super::*;

pub(super) const AFFECTED: usize = 2;
pub(super) const RETAINED: usize = 4;

async fn first_rtp(stream: &sdk::Stream, cutoff: Instant) -> sdk::RtpPacket {
    loop {
        if let sdk::MediaPacket::Rtp(packet) = stream
            .receive_packet(programme::request(cutoff))
            .await
            .expect("original receiver must be live before revocation")
        {
            return packet;
        }
    }
}

async fn refused_media(
    stream: &sdk::Stream,
    medium: &str,
    drain_until: Instant,
    observe_until: Instant,
    video_watermark: Option<u32>,
) {
    // Already authorized packets can be in flight at commit. The existing
    // programme packet age bounds that drain, and a new source video timestamp
    // can be rejected even during it.
    while let Some(remaining) = observe_until
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
    {
        let options = RequestOptions::new(remaining.min(AGE)).unwrap();
        match stream.receive_packet(options).await {
            Ok(sdk::MediaPacket::Rtp(packet)) => {
                let timestamp = packet.header().timestamp;
                assert!(
                    Instant::now() < drain_until
                        && video_watermark.is_none_or(|first| timestamp < first),
                    "revoked original {medium} route delivered RTP timestamp {timestamp}"
                );
            }
            Ok(_) => {}
            Err(error)
                if error.kind == sdk::ErrorKind::Deadline
                    && error.certainty == sdk::Certainty::ReadOnly => {}
            // Authority loss ends the peer: the SDK reports that end as an
            // authentication refusal. Its other terminal reads stay read-only.
            Err(error)
                if (error.kind == sdk::ErrorKind::Authentication
                    && error.certainty == sdk::Certainty::Refused)
                    || (error.certainty == sdk::Certainty::ReadOnly
                        && matches!(
                            error.kind,
                            sdk::ErrorKind::Authentication
                                | sdk::ErrorKind::Unsupported
                                | sdk::ErrorKind::Cancelled
                        )) =>
            {
                // With a new uncancelled request, Cancelled is the owned
                // SDK peer's closed flag or its terminal media inbox.
                eprintln!(
                    "revoked original {medium} receive stopped: {:?}",
                    error.kind
                );
                return;
            }
            Err(error) => panic!("revoked original {medium} receive is indeterminate: {error:?}"),
        }
    }
}

fn decoding_is_current(progress: &Progress) -> bool {
    let now = Instant::now();
    [progress.last_audio, progress.last_video]
        .into_iter()
        .all(|at| at.is_some_and(|at| now.saturating_duration_since(at) < AGE))
}

pub(super) async fn verify(
    f: &Fixture,
    credential: &str,
    affected: &sdk::Connection,
    progress: &[SharedProgress],
    source: &programme::Source,
    cutoff: Instant,
) {
    let source_index = SOURCE_FOR_RECEIVER[AFFECTED];
    assert_ne!(SESSION[AFFECTED], SESSION[RETAINED]);
    assert_ne!(OWNER[AFFECTED], OWNER[RETAINED]);
    assert_ne!(OWNER[AFFECTED], OWNER[source_index]);
    assert_ne!(OWNER[AFFECTED], OWNER[SOURCE_FOR_RECEIVER[RETAINED]]);
    let video = affected.stream_by_id(
        format!("representative-video-{source_index}")
            .parse()
            .unwrap(),
    );
    let audio = affected.stream_by_id(format!("representative-audio-{AFFECTED}").parse().unwrap());
    let (before_video, before_audio) =
        tokio::join!(first_rtp(&video, cutoff), first_rtp(&audio, cutoff));
    assert_eq!(before_video.header().payload_type, 96);
    assert_eq!(before_audio.header().payload_type, 111);
    let mut source_samples = source.subscribe();
    source.force_key.store(true, Ordering::Release);
    let store = f.server.store.clone();
    let admin = f.admin.clone();
    let credential = credential.to_owned();
    let mut retained_during_revocation = decoding_is_current(&progress[RETAINED].lock().unwrap());
    let mut revocation = tokio::task::spawn_blocking(move || {
        let admin = store.authenticate(&admin).unwrap();
        let actor = store.authenticate(&credential).unwrap();
        store.revoke(&admin, &actor.credential_id).unwrap();
        assert_eq!(
            store.authenticate(&credential).unwrap_err().code,
            "unauthorized"
        );
        assert!(store.revalidate(&admin.credential_id).is_ok());
        Instant::now()
    });
    let committed = loop {
        tokio::select! {
            result = &mut revocation => break result.unwrap(),
            _ = tokio::time::sleep(Duration::from_millis(5)) => {
                retained_during_revocation &= decoding_is_current(&progress[RETAINED].lock().unwrap());
            }
        }
    };
    assert!(
        retained_during_revocation,
        "a disjoint receiver stalled while the real credential writer was active"
    );
    let before = clone_progress(progress);
    let drain_until = committed + AGE;
    let observe_until = drain_until + AGE * 2;
    assert!(
        observe_until < cutoff,
        "revocation left no original observation budget"
    );
    let watermark = timeout_at(drain_until, async {
        loop {
            let sample = source_samples.recv().await.unwrap();
            if sample.video && sample.captured >= committed {
                break sample.index.checked_mul(3000).unwrap();
            }
        }
    })
    .await
    .expect("original independent sender must capture fresh video after revocation");
    let (_, _, unaffected) = tokio::join!(
        refused_media(&video, "video", drain_until, observe_until, Some(watermark)),
        refused_media(&audio, "audio", drain_until, observe_until, None),
        timeout_at(cutoff, async {
            loop {
                let (frames, audio) = {
                    let decoded = progress[RETAINED].lock().unwrap();
                    assert!(
                        decoding_is_current(&decoded),
                        "the same disjoint receiver ceased decoding after revocation"
                    );
                    (
                        decoded.frames - before[RETAINED].frames,
                        decoded
                            .audio_samples
                            .saturating_sub(before[RETAINED].audio_samples),
                    )
                };
                let (sent_frames, sent_audio) = {
                    let published = progress[source_index].lock().unwrap();
                    (
                        published.published_frames - before[source_index].published_frames,
                        published.published_audio_packets
                            - before[source_index].published_audio_packets,
                    )
                };
                if frames >= 3
                    && audio >= 2880
                    && sent_frames >= 3
                    && sent_audio >= 3
                    && Instant::now() >= observe_until
                {
                    break (frames, audio, sent_frames, sent_audio);
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    );
    let (frames, audio, sent_frames, sent_audio) = unaffected
        .expect("same unaffected receiver must decode, and the revoked route's original sender must continue");
    eprintln!(
        "ephemeral live revocation affected_route={AFFECTED} retained_route={RETAINED} fresh_video_watermark={watermark} retained_decoded_frames={frames} retained_decoded_pcm={audio} original_sender={source_index} original_sent_frames={sent_frames} original_sent_audio={sent_audio}"
    );
}
