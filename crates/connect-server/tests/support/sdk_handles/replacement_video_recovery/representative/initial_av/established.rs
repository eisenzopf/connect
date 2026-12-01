//! An unchanged admitted route must play while its control writer is held.
use super::*;

pub(super) async fn verify_held_matching_writer(
    progress: &[SharedProgress],
    masters: &[programme::Source],
    writer_entered: Instant,
    until: Instant,
) {
    let before = clone_progress(progress);
    let observe_until = Instant::now() + AGE * 2;
    assert!(
        observe_until < until,
        "original test budget must cover held-writer playback"
    );
    let mut samples = OLD
        .iter()
        .map(|&i| {
            let source = &masters[SOURCE_FOR_RECEIVER[i]];
            let reader = source.subscribe();
            source.force_key.store(true, Ordering::Release);
            (i, reader)
        })
        .collect::<Vec<_>>();
    let mut watermarks = Vec::new();
    for (index, reader) in &mut samples {
        loop {
            let sample = timeout_at(until, reader.recv()).await.unwrap().unwrap();
            if sample.video && sample.captured >= writer_entered {
                watermarks.push((*index, sample.index.checked_mul(3000).unwrap()));
                break;
            }
        }
    }
    drop(samples);
    timeout_at(until, async {
        loop {
            let advanced = watermarks.iter().all(|&(i, timestamp)| {
                let (current, advanced) = {
                    let p = progress[i].lock().unwrap();
                    let now = Instant::now();
                    let current = [p.last_video, p.last_audio]
                        .iter()
                        .all(|at| at.is_some_and(|at| now.saturating_duration_since(at) < AGE));
                    let advanced = !p.video_waiting_key
                        && p.fragmented_keys > 0
                        && p.frames >= before[i].frames + 3
                        && p.audio_samples >= before[i].audio_samples + 2880
                        && p.timestamp.is_some_and(|observed| observed >= timestamp);
                    (current, advanced)
                };
                // A genuine media failure must not poison the observers that
                // the original publishers and decoders still need to join.
                assert!(current, "established route {i} stopped decoding during unchanged control authority");
                advanced
            });
            if advanced && Instant::now() >= observe_until {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await.expect("original independently decoded A/V must advance BEFORE the matching control writer is released");
    eprintln!(
        "established AV matching writer held: retained_routes={OLD:?} fresh_video_watermarks={watermarks:?} observed_ms={}; original publishers and decoders retained",
        observe_until.duration_since(writer_entered).as_millis()
    );
}
