//! Signed replacement transfers existing video selections at activation.
use super::*;
use connect_protocol::replacement_video::{ReplacementVideo, ReplacementVideoStream};

#[tokio::test]
async fn production_native_video_transfer_activates_both_directions_without_post_commit_controls() {
    assert!(!super::super::super::super::sdk_controls::NodeMovementProbe::enabled());
    assert!(!crate::external_sdk_consumer::enabled());
    exercise_replacement_with_av_transfer(
        true,
        true,
        false,
        true,
        false,
        Some("EdDSA"),
        false,
        Some((false, false, false)),
        false,
        true,
        ActivationAudit::None,
        true,
    )
    .await;
}

/// Both people renew their sign-in after the move, one after the other. Each
/// still sees the other's camera, with nothing selected again.
#[tokio::test]
async fn production_replacement_cameras_go_on_when_both_people_renew_their_sign_in() {
    let moves = exercise_replacement_with_av_transfer(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        true,
        ActivationAudit::None,
        true,
    );
    THEN_RENEWS.scope(Renewed::WithCameras, moves).await;
}

/// The pictures moved with the device. Then each person in turn may only listen,
/// and is not seen, and may speak again, and is seen without another choice.
#[tokio::test]
async fn production_replacement_moved_pictures_return_with_the_right_to_speak() {
    let moves = exercise_replacement_with_av_transfer(
        true,
        true,
        false,
        true,
        false,
        None,
        false,
        Some((false, false, false)),
        false,
        true,
        ActivationAudit::None,
        true,
    );
    THEN_RENEWS.scope(Renewed::OnlyListens, moves).await;
}

/// The two cameras of the moved call: who sends and who receives.
#[derive(Clone, Copy)]
pub(in super::super) struct Cameras {
    pub stayed: (u16, u16),
    pub moved: (u16, u16),
}

/// Actual pictures in both directions, on the handles of the move.
pub(in super::super) async fn both_see(peers: &mut [Peer], cameras: Cameras, sequence: u16) {
    let (stayed, rest) = peers.split_at_mut(1);
    let (stayed, moved) = (&mut stayed[0].client, &mut rest[1].client);
    let ((from, to), (back, at)) = (cameras.stayed, cameras.moved);
    assert_vp8_routes_from(moved, stayed, back, at, sequence).await;
    assert_vp8_routes_from(stayed, moved, from, to, sequence).await;
}

pub(in super::super) fn intent() -> ReplacementVideo {
    ReplacementVideo {
        publications: vec![ReplacementVideoStream {
            previous: "codec-camera-target".into(),
            replacement: "replacement-camera".into(),
        }],
        receivers: vec![ReplacementVideoStream {
            previous: "codec-camera-source".into(),
            replacement: "replacement-incoming-camera".into(),
        }],
    }
}

pub(in super::super) async fn select_original(
    f: &Fixture,
    clients: &mut [CanonicalClient],
    cid: &str,
    publisher: u16,
) -> (u16, u16) {
    let (_, target) = control(
        &mut clients[1],
        cid,
        "codec-target",
        "video-transfer-original-incoming",
        stream_revision(f, "codec-target"),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-voice"},{"strm_id":"codec-camera-source"}]}),
    )
    .await;
    let target = target.expect("original signed target selection");
    let old_receiver = stream_handle(&target, "codec-camera-source");
    let old_publisher = stream_handle(&target, "codec-camera-target");
    let (_, retained) = control(
        &mut clients[0],
        cid,
        "codec-source",
        "video-transfer-original-retained",
        stream_revision(f, "codec-source"),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-monitor"},{"strm_id":"codec-camera-target"}]}),
    )
    .await;
    let retained = retained.expect("original signed retained selection");
    let audio = stream_handle(&retained, "codec-voice");
    let retained = stream_handle(&retained, "codec-camera-target");
    let (source, target) = clients.split_at_mut(1);
    // Both new receivers must carry VP8 before the activation witness.
    assert_vp8_routes_from(&target[0], &mut source[0], old_publisher, retained, 10).await;
    drain_video(&mut source[0], audio, retained).await;
    assert_vp8_routes_from(&source[0], &mut target[0], publisher, old_receiver, 10).await;
    (retained, old_receiver)
}

pub(in super::super) async fn after_commit(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    candidate: &str,
    receipt: &Value,
    original_publisher: u16,
    replacement_publisher: u16,
    retained_receiver: u16,
    replacement_receiver: u16,
    original_video_sequence: &mut u16,
) {
    // No subscribe/unmute call is allowed before either actual packet proof.
    let streams = confirmed_streams(f, cid, candidate, receipt);
    assert_eq!(
        streams,
        vec![
            "replacement-camera",
            "replacement-incoming-camera",
            "replacement-voice"
        ]
    );
    // The selected incoming camera joins voice at this cut. The send-only
    // publisher has no native receive cursor.
    let audience = &receipt["native_activation"]["audience"];
    assert_eq!(audience["scope"], "public");
    let cuts = audience["streams"].as_array().unwrap();
    assert_eq!(cuts.len(), 2);
    assert!(cuts.iter().all(|cut| cut["submission_observed"] == false));
    assert!(cuts
        .iter()
        .any(|cut| cut["stream_id"] == "replacement-voice"));
    let incoming = cuts
        .iter()
        .find(|cut| cut["stream_id"] == "replacement-incoming-camera")
        .unwrap();
    assert_eq!(incoming["stream_local_id"], replacement_receiver);
    let revisions = [
        stream_revision(f, "codec-source"),
        stream_revision(f, candidate),
    ];
    let (retained, rest) = peers.split_at_mut(1);
    assert_vp8_routes_from(
        &rest[1].client,
        &mut retained[0].client,
        replacement_publisher,
        retained_receiver,
        50,
    )
    .await;
    assert_vp8_routes_from(
        &retained[0].client,
        &mut rest[1].client,
        original_publisher,
        replacement_receiver,
        *original_video_sequence,
    )
    .await;
    *original_video_sequence = original_video_sequence.wrapping_add(29);
    assert_eq!(
        [
            stream_revision(f, "codec-source"),
            stream_revision(f, candidate)
        ],
        revisions
    );
    if THEN_RENEWS.try_with(|_| ()).is_ok() {
        drain_exercised_video(&mut peers[0], retained_receiver).await;
        return drain_exercised_video(&mut peers[2], replacement_receiver).await;
    }
    // Afterwards restore the shared fixture's audio-only probes and drain only
    // the two already identified video hops. This cannot establish activation.
    control(
        &mut peers[0].client,
        cid,
        "codec-source",
        "video-transfer-proof-done-retained",
        revisions[0],
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"replacement-voice"}]}),
    )
    .await;
    control(
        &mut peers[2].client,
        cid,
        candidate,
        "video-transfer-proof-done-target",
        revisions[1],
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-voice"}]}),
    )
    .await;
    drain_exercised_video(&mut peers[0], retained_receiver).await;
    drain_exercised_video(&mut peers[2], replacement_receiver).await;
    eprintln!(
        "signed video transfer: actual VP8 in both directions on original negotiated receiver handles, no post-commit subscribe/unmute or resource revision change; source/target authority and original recovery audited by shared fixture; not decoded quality"
    );
}
