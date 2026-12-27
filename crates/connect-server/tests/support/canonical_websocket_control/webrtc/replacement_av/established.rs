//! Ordinary WSS/WebRTC RTP playback under matching conversation control.
use super::*;
use rvoip_webrtc::canonical::CanonicalWebRtcAdapter;
use tokio::time::Instant;

pub(super) const CASE: &str = "established-matching-writer";
pub(super) const HELD_SIGNALING_CASE: &str = "established-signaling-records";

/// The adapter and the source connection whose own records signaling holds.
pub(super) type Signaling = (Arc<CanonicalWebRtcAdapter>, String);

#[cfg(feature = "test-support")]
async fn while_signaling_holds_the_source<T>(
    (adapter, source): Signaling,
    until: Instant,
    observe: impl std::future::Future<Output = T>,
) -> T {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let owner = tokio::task::spawn_blocking(move || {
        let source = rvoip_core::ids::ConnectionId::from_string(source);
        adapter.with_signaling_records_held_for_test(&source, || {
            entered.send(()).unwrap();
            // The sender's end is dropped as well when the observation fails.
            let _ = released.recv_timeout(until.saturating_duration_since(Instant::now()));
        })
    });
    tokio::time::timeout_at(until, waiting)
        .await
        .expect("signaling records are held before the media deadline")
        .unwrap();
    let observed = observe.await;
    assert!(!owner.is_finished(), "signaling let go before the picture");
    drop(release);
    owner.await.unwrap().unwrap();
    observed
}

#[cfg(feature = "test-support")]
async fn with_held_primary_sql(
    f: &Fixture,
    conversation: &str,
    until: Instant,
    observe: impl std::future::Future<Output = ()>,
) {
    use connect_store::{AuthorityMode, AuthorityScope};
    use futures_util::FutureExt;
    use std::panic::AssertUnwindSafe;

    let store = f.server.store.clone();
    let primary = store.clone();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, retained) = std::sync::mpsc::channel::<()>();
    let owner = tokio::task::spawn_blocking(move || {
        primary.with_exclusive_sql_held_for_test(|| {
            if entered.send(()).is_ok() {
                let _ = retained.recv_timeout(until.saturating_duration_since(Instant::now()));
            }
        })
    });
    let result = AssertUnwindSafe(async {
        tokio::time::timeout_at(until, waiting)
            .await
            .expect("original primary SQL hold entered before the media deadline")
            .unwrap();
        let matching = AuthorityScope::conversation(conversation, AuthorityMode::Read).unwrap();
        let require_both_held = || {
            assert!(
                !owner.is_finished(),
                "original SQL holder exited before decode"
            );
            assert_eq!(
                store.try_primary_sql_read_for_test().unwrap_err().code,
                "authority-busy",
                "real primary SQL remains held"
            );
            assert_eq!(
                store
                    .try_acquire_authority(std::slice::from_ref(&matching))
                    .unwrap_err()
                    .code,
                "authority-busy",
                "matching conversation Writer remains held"
            );
        };
        require_both_held();
        observe.await;
        require_both_held();
    })
    .catch_unwind()
    .await;
    drop(release);
    owner.await.unwrap().unwrap();
    if let Err(failure) = result {
        std::panic::resume_unwind(failure);
    }
}

pub(super) async fn verify(
    f: &Fixture,
    signaling: Option<Signaling>,
    conversation: &str,
    peers: &[Arc<RvoipPeerConnection>],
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
    let [source, receiver] = peers else {
        panic!("exact two signed RTC peers");
    };
    #[cfg(feature = "test-support")]
    let (green, revoked) = {
        let fixtures = directory.parent().expect("verified fixture directory");
        let green = std::fs::read(fixtures.join("green.vp8")).unwrap();
        assert!(!green.is_empty() && green.len() < 1200 && green[0] & 1 == 0);
        assert_ne!(green.as_slice(), red);
        assert_ne!(green.as_slice(), blue);
        let revoked = f.server.store.authenticate(&f.client.credential).unwrap();
        (green, revoked.credential_id)
    };
    let decoded = async {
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
            private_marker::MarkerColor::Red,
            until,
        )
        .await;
        private_marker::picture(
            &mut b.video,
            blue,
            "held-writer-second-vp8",
            directory,
            private_marker::MarkerColor::Blue,
            until,
        )
        .await;
        #[cfg(feature = "test-support")]
        let repair = async {
            // This sends a negotiated SRTCP PLI over the actual receiver and
            // drains bounded startup hints before waiting for the exact source.
            let feedback = private_marker::until_phase(
                Some(until),
                "held-writer-and-sql-picture-request",
                picture_request(receiver, source),
            )
            .await;
            assert_eq!(feedback, (true, false), "exact selected feedback source");
            // Only the observed feedback releases this new keyframe. Publish
            // through the original RTP owner and decode before either control
            // holder is released.
            first.select(660.0, &green);
            private_marker::picture(
                &mut b.video,
                &green,
                "held-writer-and-sql-feedback-green",
                directory,
                private_marker::MarkerColor::Green,
                until,
            )
            .await;
        };
        #[cfg(feature = "test-support")]
        match signaling {
            Some(signaling) => while_signaling_holds_the_source(signaling, until, repair).await,
            None => repair.await,
        }
    };

    #[cfg(not(feature = "test-support"))]
    {
        let _ = (source, receiver, signaling);
        with_matching_media_writer(f, conversation, until, decoded).await
    }
    #[cfg(feature = "test-support")]
    {
        use futures_util::FutureExt;
        use std::panic::AssertUnwindSafe;
        let result = with_matching_media_writer(
            f,
            conversation,
            until,
            with_held_primary_sql(f, conversation, until, decoded),
        )
        .await;
        result?;
        AssertUnwindSafe(async {
            let store = f.server.store.clone();
            let admin = store.authenticate(&f.admin).unwrap();
            tokio::task::spawn_blocking(move || store.revoke(&admin, &revoked))
                .await
                .unwrap()
                .unwrap();
            assert!(f.server.store.authenticate(&f.client.credential).is_err());
            assert!(receiver.is_connected(), "unrevoked RTC receiver remains live");
            let stopped = tokio::time::timeout(
                Duration::from_secs(2),
                picture_request(receiver, source),
            )
            .await
            .expect("retained receiver's original RTCP request cutoff");
            assert_eq!(stopped, (false, false), "revoked exact source accepted RTCP");
            eprintln!("G6_SIGNED_RTC_FEEDBACK held_sql=true held_writer=true exact_source=true fresh_decoded_keyframe=true revoked_source_refused=true");
        })
        .catch_unwind()
        .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit synthetic VP8 fixtures and independent decoder; CONNECT_GATE6_AV_FIXTURE_DIR and CONNECT_GATE6_FFMPEG"]
async fn signed_webrtc_established_av_decodes_new_duplex_markers_while_matching_writer_is_held() {
    full_replacement_case("ES256", false, None, Some(CASE)).await;
}

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit synthetic VP8 fixtures and independent decoder; CONNECT_GATE6_AV_FIXTURE_DIR and CONNECT_GATE6_FFMPEG"]
async fn signed_webrtc_picture_is_repaired_while_signaling_holds_the_source_records() {
    full_replacement_case("ES256", false, None, Some(HELD_SIGNALING_CASE)).await;
}
