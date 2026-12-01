//! Ordinary WSS/WebRTC RTP playback under matching conversation control.
use super::*;
use tokio::time::Instant;

pub(super) const CASE: &str = "established-matching-writer";

pub(super) async fn verify(
    f: &Fixture,
    conversation: &str,
    a: &mut Received,
    b: &mut Received,
    markers: &[private_marker::Marker],
    red: &[u8],
    blue: &[u8],
    directory: &Path,
) -> std::thread::Result<()> {
    let until = Instant::now() + Duration::from_secs(5);
    let [first, second] = markers else {
        panic!("exact two retained RTC publishers");
    };
    with_matching_media_writer(f, conversation, until, async {
        // Change both actual publishers after the writer enters. Backlogged
        // output or prior decoded samples cannot supply either new marker.
        first.select(660.0, blue);
        second.select(1_230.0, red);
        tokio::join!(
            private_marker::until_phase(
                Some(until),
                "held-writer-first-opus",
                opus::tone(&mut a.audio, 1_230.0, false),
            ),
            private_marker::until_phase(
                Some(until),
                "held-writer-second-opus",
                opus::tone(&mut b.audio, 660.0, false),
            ),
        );
        private_marker::picture(
            &mut a.video,
            red,
            "held-writer-first-vp8",
            directory,
            0,
            until,
        )
        .await;
        private_marker::picture(
            &mut b.video,
            blue,
            "held-writer-second-vp8",
            directory,
            2,
            until,
        )
        .await;
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit synthetic VP8 fixtures and independent decoder; CONNECT_GATE6_AV_FIXTURE_DIR and CONNECT_GATE6_FFMPEG"]
async fn signed_webrtc_established_av_decodes_new_duplex_markers_while_matching_writer_is_held() {
    full_replacement_case("ES256", false, None, Some(CASE)).await;
}
