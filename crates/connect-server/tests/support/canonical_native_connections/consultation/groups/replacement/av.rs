//! Signed native AV resources and explicit post-commit video gates, not quality qualification.
use super::*;
#[path = "../../../../media_operation_completion.rs"]
mod operation_completion;
#[path = "av/transfer.rs"]
pub(super) mod transfer;

#[tokio::test]
async fn production_replacement_av_retains_resources_and_opens_video_only_after_known_audio_commit()
{
    exercise_replacement_with_av_control(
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
    )
    .await;
}

/// The moved device switches on its camera while another change holds its
/// connection, so the command waits for that change. Its person is revoked
/// meanwhile, and neither waits for the other.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_replacement_camera_that_waits_for_a_lock_ends_at_a_revocation() {
    exercise_replacement_with_av_control(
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
        ActivationAudit::CameraWaitsRevoked,
    )
    .await;
}

/// See [`production_replacement_camera_that_waits_for_a_lock_ends_at_a_revocation`].
#[cfg(feature = "test-support")]
pub(super) async fn revoked_while_the_camera_waits(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    candidate: &str,
    credential: &str,
    receipt: &Value,
) {
    let streams = confirmed_streams(f, cid, candidate, receipt);
    assert_eq!(streams, vec!["replacement-camera", "replacement-voice"]);
    let service = f.server.service.clone();
    let held = service
        .hold_media_transition_for_test("native-session", candidate)
        .unwrap();
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(candidate.into()),
        operation_id: Some("av-open-waiting-camera".into()),
        expected_revision: Some(stream_revision(f, candidate)),
    };
    let input = json!({"action":"unmute","streams":["replacement-camera"]});
    let moved = &mut peers[2].client;
    moved
        .send_value("connection.update", input, scope)
        .await
        .unwrap();
    // The command waits for the held change and answers nothing final.
    let waited = tokio::time::timeout(Duration::from_millis(400), async {
        loop {
            let frame = moved.receive_control().await.unwrap();
            let text = frame.original().to_string();
            assert!(
                frame.kind() != "error" && !text.contains("source_muted"),
                "the unmute did not wait for the held change: {text}"
            );
        }
    })
    .await;
    assert!(waited.is_err());
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap();
    let key = store.authenticate(credential).unwrap().credential_id;
    let from = tokio::time::Instant::now();
    let revoked = tokio::task::spawn_blocking(move || store.revoke(&admin, &key));
    tokio::time::timeout(Duration::from_secs(1), revoked)
        .await
        .expect("the revocation waited for the command that waits")
        .unwrap()
        .unwrap();
    // The command ends with the person's right: the device is told a refusal
    // or its connection ends, and the camera was never switched on.
    let ended = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match moved.receive_control().await {
                Err(_) => break "closed".to_owned(),
                Ok(frame) if frame.kind() == "error" => break frame.original().to_string(),
                Ok(frame) => {
                    let text = frame.original().to_string();
                    assert!(
                        !text.contains("\"source_muted\":false"),
                        "a revoked person's camera was switched on: {text}"
                    );
                }
            }
        }
    })
    .await
    .expect("the waiting command outlived the revocation");
    eprintln!(
        "CONTRACT-OBSERVATION camera wait ended {:?} after the revocation: {ended}",
        from.elapsed()
    );
    drop(held);
}

/// The device moved with its voice alone and opened its camera. Its person may
/// then only listen, and later speak again: the picture goes and comes back.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_replacement_camera_returns_with_the_right_to_speak() {
    exercise_replacement_with_av_control(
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
        ActivationAudit::CameraReturns,
    )
    .await;
}

/// The device moved with its voice alone and opened its camera. Its person
/// renews the sign-in, and the picture goes on.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_replacement_camera_opened_after_a_move_goes_on_after_a_renewal() {
    exercise_replacement_with_av_control(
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
        ActivationAudit::CameraRenews,
    )
    .await;
}

/// Each selects the other's picture, the moved device opens its camera, and
/// both pictures show. Returns where each of them arrives.
#[cfg(feature = "test-support")]
pub(super) async fn both_open(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    candidate: &str,
    receipt: &Value,
    [camera, kept_camera]: [u16; 2],
) -> [u16; 2] {
    confirmed_streams(f, cid, candidate, receipt);
    let mut pictures = [0; 2];
    let kept = ("codec-voice", "codec-camera-source");
    for (at, connection, operation, (voice, video)) in [
        (
            0,
            "codec-source",
            "av-see-mover",
            ("replacement-voice", "replacement-camera"),
        ),
        (2, candidate, "av-see-other", kept),
    ] {
        let (_, callback) = control(
            &mut peers[at].client,
            cid,
            connection,
            operation,
            stream_revision(f, connection),
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":voice},{"strm_id":video}]}),
        )
        .await;
        pictures[at / 2] = stream_handle(&callback.unwrap(), video);
    }
    control(
        &mut peers[2].client,
        cid,
        candidate,
        "av-mover-on",
        stream_revision(f, candidate),
        "connection.update",
        json!({"action":"unmute","streams":["replacement-camera"]}),
    )
    .await;
    let (stayed, rest) = peers.split_at_mut(1);
    let (stayed, moved) = (&mut stayed[0].client, &mut rest[1].client);
    camera_shows(moved, stayed, camera, pictures[0], 100).await;
    camera_shows(stayed, moved, kept_camera, pictures[1], 100).await;
    pictures
}

/// Each person in turn may only listen, and is not seen, and may speak again,
/// and is seen without another choice by anybody.
#[cfg(feature = "test-support")]
pub(super) async fn each_listens_for_a_while(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    (mover, other): (&str, &str),
    cameras: [u16; 2],
    pictures: [u16; 2],
) {
    let mut first = 200;
    for (sender, person) in [mover, other].into_iter().enumerate() {
        for role in ["observer", "agent", "observer", "agent"] {
            let operation = format!("av-{role}-{first}");
            change_role(f, &mut peers[2].client, cid, person, (role, &operation)).await;
            let (stayed, rest) = peers.split_at_mut(1);
            let (stayed, moved) = (&mut stayed[0].client, &mut rest[1].client);
            let (from, to) = if sender == 0 {
                (moved, stayed)
            } else {
                (stayed, moved)
            };
            let (camera, picture) = (cameras[sender], pictures[sender]);
            if role == "observer" {
                earlier_pictures_arrive(to, picture).await;
                silent_video(from, to, camera, picture).await;
            } else {
                camera_shows(from, to, camera, picture, first).await;
            }
            first += 100;
        }
    }
}

/// The person who stayed moves as well, with the voice alone. One of the two
/// may only listen meanwhile, if `listens` names them. Then both may speak,
/// switch their cameras on and select each other.
#[cfg(feature = "test-support")]
pub(super) async fn the_other_moves_too(
    f: &Fixture,
    peers: &mut Vec<Peer>,
    cid: &str,
    candidate: &str,
    camera: u16,
    listens: Option<usize>,
) {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let until = chrono::Utc::now().timestamp() + 600;
    let key = f
        .server
        .store
        .issue(&peers[0].identity, scope, until)
        .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token.clone();
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let beside = (candidate, Some("second-camera"));
    if let Some(listener) = listens {
        let person = peers[listener].participant.clone();
        let change = ("observer", "both-moved-listens-first");
        change_role(f, &mut peers[2].client, cid, &person, change).await;
    }
    let (second, second_camera) =
        rejoin::moves_beside(f, cid, peers, (0, 293), beside, &mut controller, &key.id).await;
    let second_id = peers[second].id.clone();
    if let Some(listener) = listens {
        let person = peers[listener].participant.clone();
        let (listener, other) = if listener == 2 {
            (2, second)
        } else {
            (second, 2)
        };
        rejoin::listens_only(peers, listener, other, "both-moved-listens").await;
        // Nobody may choose a person who may only listen.
        let change = ("agent", "both-moved-speaks-again");
        change_role(f, &mut peers[2].client, cid, &person, change).await;
    }
    let mut pictures = [0; 2];
    for (at, (peer, connection, sources, own)) in [
        (
            second,
            second_id.as_str(),
            ["replacement-voice", "replacement-camera"],
            "second-camera",
        ),
        (
            2,
            candidate,
            ["voice-moved-293", "second-camera"],
            "replacement-camera",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let client = &mut peers[peer].client;
        let (_, callback) = control(
            client,
            cid,
            connection,
            &format!("both-moved-select-{at}"),
            stream_revision(f, connection),
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":sources[0]},{"strm_id":sources[1]}]}),
        )
        .await;
        pictures[at] = stream_handle(&callback.unwrap(), sources[1]);
        control(
            client,
            cid,
            connection,
            &format!("both-moved-camera-{at}"),
            stream_revision(f, connection),
            "connection.update",
            json!({"action":"unmute","streams":[own]}),
        )
        .await;
    }
    let cameras = [camera, second_camera.unwrap()];
    if listens.is_some() {
        rejoin::both_ways(peers, second, 2, "both-moved-speaks").await;
    }
    let mut first = 100;
    // Both may speak, then each in turn may only listen for a while.
    for (sender, role) in [
        (0, None),
        (1, None),
        (0, Some("observer")),
        (0, Some("agent")),
        (1, Some("observer")),
        (1, Some("agent")),
    ] {
        if let Some(role) = role {
            let person = peers[[2, second][sender]].participant.clone();
            let operation = format!("both-moved-{role}-{sender}");
            change_role(f, &mut peers[2].client, cid, &person, (role, &operation)).await;
        }
        let (moved, rest) = peers.split_at_mut(second);
        let (moved, later) = (&mut moved[2].client, &mut rest[0].client);
        let (from, to) = if sender == 0 {
            (moved, later)
        } else {
            (later, moved)
        };
        let (camera, picture) = (cameras[sender], pictures[sender]);
        if role == Some("observer") {
            earlier_pictures_arrive(to, picture).await;
            silent_video(from, to, camera, picture).await;
        } else {
            camera_shows(from, to, camera, picture, first).await;
        }
        first += 100;
    }
}

/// Both people moved with the voice alone, and both cameras show whenever the
/// person who sends may speak.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_replacement_cameras_show_between_two_moved_devices() {
    exercise_replacement_with_av_control(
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
        ActivationAudit::BothMove(None),
    )
    .await;
}

/// The second person may only listen while moving, so the move gets no voice
/// from that person. Later both may speak and switch their cameras on, and both
/// are seen.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_replacement_cameras_show_after_a_move_as_a_listener() {
    exercise_replacement_with_av_control(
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
        ActivationAudit::BothMove(Some(0)),
    )
    .await;
}

/// The same, and the one who stays may only listen while the other moves.
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_replacement_cameras_show_after_a_move_beside_a_listener() {
    exercise_replacement_with_av_control(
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
        ActivationAudit::BothMove(Some(2)),
    )
    .await;
}

/// Reads what was sent before the role changed. Nobody sends a picture now, so
/// it ends by itself, and a picture that is read later was sent later.
#[cfg(feature = "test-support")]
async fn earlier_pictures_arrive(target: &mut CanonicalClient, picture: u16) {
    let until = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut last = tokio::time::Instant::now();
    while last.elapsed() < Duration::from_millis(150) {
        assert!(tokio::time::Instant::now() < until, "pictures go on");
        let wait = Duration::from_millis(150);
        let Ok(bytes) = tokio::time::timeout(wait, target.receive_native_media_datagram()).await
        else {
            return;
        };
        let bytes = bytes.unwrap();
        let packet = rvoip_uctp::substrate::observe_rtp_datagram(&bytes).unwrap();
        if packet.stream_local_id == picture {
            last = tokio::time::Instant::now();
        }
    }
}

/// The mover switches the camera off, may only listen for a while, and may
/// speak again. The camera stays off until its own device switches it on.
#[cfg(feature = "test-support")]
pub(super) async fn a_camera_switched_off_stays_off(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    candidate: &str,
    mover: &str,
    (camera, picture): (u16, u16),
) {
    for (at, action) in ["mute", "unmute"].into_iter().enumerate() {
        control(
            &mut peers[2].client,
            cid,
            candidate,
            &format!("av-camera-{action}-at-the-end"),
            stream_revision(f, candidate),
            "connection.update",
            json!({"action":action,"streams":["replacement-camera"]}),
        )
        .await;
        for role in ["observer", "agent"].into_iter().filter(|_| at == 0) {
            let operation = format!("av-{role}-switched-off");
            change_role(f, &mut peers[2].client, cid, mover, (role, &operation)).await;
        }
        let (stayed, rest) = peers.split_at_mut(1);
        let (stayed, moved) = (&mut stayed[0].client, &rest[1].client);
        if at == 0 {
            silent_video(moved, stayed, camera, picture).await;
        } else {
            camera_shows(moved, stayed, camera, picture, 1200).await;
        }
    }
}

/// The device moved with its voice alone, then its person may only listen, and
/// then the device asks for its camera. The device's own mute is lifted, as on
/// a device that never moved, but nobody gets a picture. The same camera of a
/// person who may speak shows in
/// [`production_replacement_av_retains_resources_and_opens_video_only_after_known_audio_commit`].
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_replacement_camera_of_a_person_who_may_only_listen_stays_dark() {
    exercise_replacement_with_av_control(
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
        ActivationAudit::CameraOfListener,
    )
    .await;
}

/// See [`production_replacement_camera_of_a_person_who_may_only_listen_stays_dark`].
#[cfg(feature = "test-support")]
pub(super) async fn a_listener_opens_no_camera(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    candidate: &str,
    (mover, other): (&str, &str),
    receipt: &Value,
    camera: u16,
) {
    let streams = confirmed_streams(f, cid, candidate, receipt);
    assert_eq!(streams, vec!["replacement-camera", "replacement-voice"]);
    let (_, callback) = control(
        &mut peers[0].client,
        cid,
        "codec-source",
        "av-select-listener",
        stream_revision(f, "codec-source"),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"replacement-voice"},{"strm_id":"replacement-camera"}]}),
    )
    .await;
    let picture = stream_handle(&callback.unwrap(), "replacement-camera");
    let change = ("observer", "av-mover-listens");
    change_role(f, &mut peers[2].client, cid, mover, change).await;
    for (peer, connection, stream, operation, action) in [
        (
            2,
            candidate,
            "replacement-camera",
            "av-listener-on",
            "unmute",
        ),
        (
            2,
            candidate,
            "replacement-camera",
            "av-listener-again",
            "unmute",
        ),
        (
            0,
            "codec-source",
            "codec-camera-source",
            "av-kept-off",
            "mute",
        ),
        (
            0,
            "codec-source",
            "codec-camera-source",
            "av-kept-on",
            "unmute",
        ),
    ] {
        if operation == "av-kept-off" {
            // From here on a device that never moved, for comparison.
            let change = ("observer", "av-other-listens");
            change_role(f, &mut peers[2].client, cid, other, change).await;
        }
        let (answer, _) = control(
            &mut peers[peer].client,
            cid,
            connection,
            operation,
            stream_revision(f, connection),
            "connection.update",
            json!({"action":action,"streams":[stream]}),
        )
        .await;
        let gate = &answer["result"]["gate_streams"][0];
        assert_eq!(gate["source_muted"], action == "mute", "{operation}");
        assert_eq!(gate["state"], "active", "{operation}");
        let (retained, rest) = peers.split_at_mut(1);
        silent_video(&rest[1].client, &mut retained[0].client, camera, picture).await;
    }
}

/// A person who may only listen is not seen. When that person may speak again,
/// the same camera shows again without another choice by anybody.
#[tokio::test]
async fn production_camera_returns_with_the_right_to_speak() {
    let (mut s, camera, _) = setup_with_source().await;
    let cid = s.cid.clone();
    let (_, callback) = control(
        &mut s.clients[1],
        &cid,
        "codec-target",
        "camera-role-select",
        stream_revision(&s.f, "codec-target"),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-voice"},{"strm_id":"codec-camera-source"}]}),
    )
    .await;
    let picture = stream_handle(&callback.unwrap(), "codec-camera-source");
    let rooms = s.clients[1].list_conversations(Default::default()).await;
    let room = rooms
        .unwrap()
        .conversations
        .into_iter()
        .find(|r| r.id == cid);
    let person = room
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.identity_id == s.f.peer.identity_id)
        .unwrap()
        .participant_id;
    let (sources, targets) = s.clients.split_at_mut(1);
    let (source, target) = (&sources[0], &mut targets[0]);
    camera_shows(source, target, camera, picture, 100).await;
    for (round, operations) in [["listen-1", "speak-1"], ["listen-2", "speak-2"]]
        .into_iter()
        .enumerate()
    {
        change_role(&s.f, target, &cid, &person, ("observer", operations[0])).await;
        silent_video(source, target, camera, picture).await;
        change_role(&s.f, target, &cid, &person, ("agent", operations[1])).await;
        let first = 200 + 100 * u16::try_from(round).unwrap();
        camera_shows(source, target, camera, picture, first).await;
    }
}

/// The picture arrives within a second of the first frame sent here.
pub(super) async fn camera_shows(
    source: &CanonicalClient,
    target: &mut CanonicalClient,
    source_handle: u16,
    target_handle: u16,
    first: u16,
) {
    use rvoip_uctp::substrate::{observe_rtp_datagram, pack, MediaDatagram};
    let frame = include_bytes!("../../../../../fixtures/gate6-vp8-black-640x360.vp8");
    let sending = async {
        for sequence in first..first + 25 {
            let mut rtp = vec![0x80, 0x80 | 96];
            rtp.extend(sequence.to_be_bytes());
            rtp.extend((u32::from(sequence) * 9000).to_be_bytes());
            rtp.extend(0x6476_7001u32.to_be_bytes());
            rtp.push(0x10);
            rtp.extend(frame);
            let datagram = pack(&MediaDatagram {
                flags: 0,
                stream_local_id: source_handle,
                seq: u32::from(sequence),
                payload: rtp.into(),
            });
            source.send_native_media_datagram(&datagram).unwrap();
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        std::future::pending::<()>().await
    };
    let receiving = async {
        loop {
            let bytes = target.receive_native_media_datagram().await.unwrap();
            let packet = observe_rtp_datagram(&bytes).unwrap();
            let sent = packet.rtp.packet().header.sequence_number;
            if packet.stream_local_id == target_handle && (first..first + 25).contains(&sent) {
                break;
            }
        }
    };
    tokio::select! {
        _ = sending => unreachable!(),
        shown = tokio::time::timeout(Duration::from_millis(1500), receiving) => {
            assert!(shown.is_ok(), "no picture from frame {first} on");
        }
    }
}

pub(super) async fn setup() -> (codecs::Running, u16) {
    let (running, camera, _) = setup_with_source().await;
    (running, camera)
}

/// The same call, and the sign-in of the person who stays.
pub(super) async fn setup_with_source() -> (codecs::Running, u16, CanonicalClientConfig) {
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    ready_endpoint(&f).await;
    let config = party_with_capabilities(
        &f,
        &f.peer.identity_id,
        99,
        true,
        vec!["audio".into(), "video".into()],
    );
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(config.clone()).await.unwrap();
    let media = json!({"audio":["g.711-mu"],"video":["vp8"]});
    let cid = session_with_peer(
        &f,
        &mut target,
        Some(&mut source),
        "native",
        "voice+video",
        media.clone(),
        media,
    )
    .await;
    // Each camera publishes locally. Remote video is received only on the
    // separate binding negotiated by its signed stream.subscribe.
    let t = negotiate_av(&mut target, &cid, "codec-target-offer", "codec-target", json!([
        {"id":"codec-monitor","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
        {"id":"codec-camera-target","kind":"video","direction":"sendonly","codec_preferences":["vp8"]}
    ])).await;
    let s = negotiate_av(&mut source, &cid, "codec-source-offer", "codec-source", json!([
        {"id":"codec-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},
        {"id":"codec-camera-source","kind":"video","direction":"sendonly","codec_preferences":["vp8"]}
    ])).await;
    codecs::assert_pcmu_source(&s, stream_handle(&s, "codec-voice"));
    wait_native_operation(&f, &f.client.credential, &cid, "codec-target-offer").await;
    wait_native_operation(&f, &config.credential, &cid, "codec-source-offer").await;
    stream_control(
        &mut target,
        &cid,
        "codec-target",
        "codec-select-voice",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-voice"}]}),
    )
    .await;
    stream_control(
        &mut source,
        &cid,
        "codec-source",
        "codec-select-return",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-monitor"}]}),
    )
    .await;
    // SessionStarted needs actual ingress on *both* negotiated cameras in
    // addition to the duplex audio exercised by the shared pre-cut probes.
    // No receiver has selected video yet. The transfer case starts at 10.
    let camera = stream_handle(&s, "codec-camera-source");
    tokio::join!(
        camera_burst(&source, camera),
        camera_burst(&target, stream_handle(&t, "codec-camera-target")),
    );
    (
        codecs::Running {
            f,
            clients: vec![source, target],
            cid,
            sh: stream_handle(&s, "codec-voice"),
            th: stream_handle(&t, "codec-monitor"),
        },
        camera,
        config,
    )
}

pub(super) fn stream_handle(frame: &Envelope, id: &str) -> u16 {
    let streams = frame.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap();
    let matching = streams
        .iter()
        .filter(|s| s["strm_id"] == id)
        .collect::<Vec<_>>();
    assert_eq!(matching.len(), 1);
    u16::try_from(matching[0]["stream_local_id"].as_u64().unwrap()).unwrap()
}

pub(super) async fn control(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    revision: u64,
    kind: &str,
    input: Value,
) -> (Value, Option<Envelope>) {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(revision),
    };
    // One original cutoff includes submission, callback handling and all reads.
    // A progress update/ACK accepts work; only the same operation's completed
    // record satisfies the fixture's existing final result/revision assertions.
    let until = tokio::time::Instant::now() + Duration::from_secs(8);
    let request = tokio::time::timeout_at(until, client.send_value(kind, input, scope.clone()))
        .await
        .expect("signed AV command submission exceeded its original cutoff")
        .unwrap();
    let mut reply = request;
    let mut callback = None;
    let mut completion = operation_completion::Completion::new(operation);
    let mut reply_observed = false;
    loop {
        let frame = tokio::time::timeout_at(until, client.receive_control())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            frame.scope(connect_client::canonical::Scope::Conversation),
            Some(cid)
        );
        assert_eq!(
            frame.scope(connect_client::canonical::Scope::Session),
            Some("native-session")
        );
        assert_eq!(
            frame.scope(connect_client::canonical::Scope::Connection),
            Some(connection)
        );
        assert_eq!(
            frame.scope(connect_client::canonical::Scope::Operation),
            Some(operation)
        );
        match frame.kind() {
            "connection.offer" => {
                let p = &frame.original()["payload"];
                let streams = p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s| {
                    assert!(matches!(s["kind"].as_str(), Some("audio" | "video")));
                    json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){
                        "sendonly"=>"recvonly", "recvonly"=>"sendonly", _=>"sendrecv"}, "codec":s["codec"]})
                }).collect::<Vec<_>>();
                tokio::time::timeout_at(until, client.answer_connection_offer(&frame, serde_json::from_value(json!({
                    "by_participant":p["by_participant"], "substrate":"quic", "capabilities":av_capabilities(),
                    "streams_answered":streams, "substrate_setup":p["substrate_setup"]})).unwrap(), &scope)).await
                    .expect("signed AV offer answer exceeded its original cutoff").unwrap();
                callback = Some(frame);
            }
            "operation.updated" => {
                completion.observe(&frame, &reply);
                reply_observed = true;
            }
            "ack" => {
                assert_eq!(frame.original()["in_reply_to"], reply);
                assert!(
                    reply_observed,
                    "signed AV ACK omitted its operation observation"
                );
                if let Some(result) = completion.completed() {
                    return (result, callback);
                }
                // Read the SAME logical operation, never replay the mutation.
                // Keep raw verified reception so any late connection.offer is
                // answered by the unchanged branch while this read is in flight.
                let wake = (tokio::time::Instant::now() + Duration::from_millis(10)).min(until);
                tokio::time::sleep_until(wake).await;
                assert!(
                    tokio::time::Instant::now() < until,
                    "signed AV operation did not complete within its original cutoff"
                );
                let query_scope = CommandScope {
                    expected_revision: None,
                    ..scope.clone()
                };
                reply = tokio::time::timeout_at(
                    until,
                    client.send_value(
                        "operation.get",
                        json!({"operation_id":operation}),
                        query_scope,
                    ),
                )
                .await
                .expect("signed AV status read exceeded its original cutoff")
                .unwrap();
                reply_observed = false;
            }
            "error" => panic!("signed AV operation was refused: {:?}", frame.original()),
            _ => panic!(
                "unexpected signed AV control result: {:?}",
                frame.original()
            ),
        }
    }
}

async fn camera_burst(source: &CanonicalClient, source_handle: u16) {
    use rvoip_uctp::substrate::{pack, MediaDatagram};
    let frame = include_bytes!("../../../../../fixtures/gate6-vp8-black-640x360.vp8");
    for sequence in 1u16..=5 {
        let mut rtp = vec![0x80, 0x80 | 96];
        rtp.extend(sequence.to_be_bytes());
        rtp.extend((u32::from(sequence) * 9000).to_be_bytes());
        rtp.extend(0x6476_7001u32.to_be_bytes());
        rtp.push(0x10);
        rtp.extend(frame);
        source
            .send_native_media_datagram(&pack(&MediaDatagram {
                flags: 0,
                stream_local_id: source_handle,
                seq: u32::from(sequence),
                payload: rtp.into(),
            }))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

async fn silent_video(
    source: &CanonicalClient,
    target: &mut CanonicalClient,
    source_handle: u16,
    target_handle: u16,
) {
    use rvoip_uctp::substrate::observe_rtp_datagram;
    let sending = camera_burst(source, source_handle);
    let receiving = tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            let bytes = target.receive_native_media_datagram().await.unwrap();
            let packet = observe_rtp_datagram(&bytes).unwrap();
            assert_ne!(
                packet.stream_local_id, target_handle,
                "muted post-commit video became public"
            );
        }
    });
    let (_, silence) = tokio::join!(sending, receiving);
    assert!(silence.is_err());
}

fn confirmed_streams<'a>(
    f: &Fixture,
    cid: &str,
    candidate: &str,
    receipt: &'a Value,
) -> Vec<&'a str> {
    // Match the journal-backed acceptance to the live successor before
    // stream control can advance its receiver revision.
    let store = &f.server.store;
    let credential = store.authenticate(&f.client.credential).unwrap();
    let current = store
        .conversation_snapshot(
            &credential.credential_id,
            cid,
            serde_json::from_value(json!({})).unwrap(),
        )
        .unwrap()
        .items
        .into_iter()
        .find_map(|item| match item {
            connect_protocol::events::SnapshotItem::Connection(c)
                if c.connection_id == candidate && c.session_id == "native-session" =>
            {
                Some(c)
            }
            _ => None,
        })
        .expect("published replacement connection");
    assert_eq!(current.state, "ready");
    assert_eq!(receipt["connection_id"], current.connection_id);
    assert_eq!(receipt["generation"], current.generation);
    let ready = &receipt["physical_readiness"];
    assert_eq!(
        current.stream_revision,
        Some(ready["stream_revision"].as_u64().unwrap())
    );
    let mut streams = ready["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect::<Vec<_>>();
    streams.sort();
    streams
}

pub(super) async fn after_commit(
    f: &Fixture,
    peers: &mut [Peer],
    cid: &str,
    candidate: &str,
    receipt: &Value,
    source_video_handle: u16,
    target_video_handle: u16,
) {
    let streams = confirmed_streams(f, cid, candidate, receipt);
    assert_eq!(streams, vec!["replacement-camera", "replacement-voice"]);
    // The duplex camera is negotiated but quarantined until explicit controls.
    // The original cut must cover only the inherited voice programme.
    let audience = &receipt["native_activation"]["audience"];
    assert_eq!(audience["scope"], "public");
    let cuts = audience["streams"].as_array().unwrap();
    assert_eq!(cuts.len(), 1);
    assert_eq!(cuts[0]["stream_id"], "replacement-voice");
    assert_eq!(cuts[0]["submission_observed"], false);
    let (_, callback) = control(
        &mut peers[0].client,
        cid,
        "codec-source",
        "av-select-replacement",
        stream_revision(f, "codec-source"),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"replacement-voice"},{"strm_id":"replacement-camera"}]}),
    )
    .await;
    let receive_camera = stream_handle(&callback.unwrap(), "replacement-camera");
    let (retained, rest) = peers.split_at_mut(1);
    silent_video(
        &rest[1].client,
        &mut retained[0].client,
        target_video_handle,
        receive_camera,
    )
    .await;
    let revision = stream_revision(f, candidate);
    let input = json!({"action":"unmute","streams":["replacement-camera"]});
    let (opened, _) = control(
        &mut peers[2].client,
        cid,
        candidate,
        "av-open-replacement-camera",
        revision,
        "connection.update",
        input.clone(),
    )
    .await;
    assert_eq!(opened["result"]["resources_changed"], false);
    assert_eq!(opened["result"]["gate_streams"][0]["source_muted"], false);
    let (replay, _) = control(
        &mut peers[2].client,
        cid,
        candidate,
        "av-open-replacement-camera",
        revision,
        "connection.update",
        input,
    )
    .await;
    assert_eq!(replay, opened);
    #[cfg(feature = "test-support")]
    f.server.service.check_post_cut_camera_for_test(
        candidate,
        "codec-source",
        target_video_handle,
        receive_camera,
    );
    let (retained, rest) = peers.split_at_mut(1);
    assert_vp8_routes_from(
        &rest[1].client,
        &mut retained[0].client,
        target_video_handle,
        receive_camera,
        10,
    )
    .await;
    let (_, callback) = control(
        &mut peers[2].client,
        cid,
        candidate,
        "av-select-retained-camera",
        stream_revision(f, candidate),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-voice"},{"strm_id":"codec-camera-source"}]}),
    )
    .await;
    let receive_remote = stream_handle(&callback.unwrap(), "codec-camera-source");
    #[cfg(feature = "test-support")]
    f.server.service.check_post_cut_camera_for_test(
        "codec-source",
        candidate,
        source_video_handle,
        receive_remote,
    );
    let (retained, rest) = peers.split_at_mut(1);
    assert_vp8_routes_from(
        &retained[0].client,
        &mut rest[1].client,
        source_video_handle,
        receive_remote,
        50,
    )
    .await;
    // Existing later probes deliberately accept only their audio hop. Retire
    // these separately exercised video subscriptions and demultiplex their
    // remaining original datagrams before returning to that stricter probe.
    control(
        &mut peers[0].client,
        cid,
        "codec-source",
        "av-return-retained-audio-only",
        stream_revision(f, "codec-source"),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"replacement-voice"}]}),
    )
    .await;
    control(
        &mut peers[2].client,
        cid,
        candidate,
        "av-return-target-audio-only",
        stream_revision(f, candidate),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-voice"}]}),
    )
    .await;
    drain_exercised_video(&mut peers[0], receive_camera).await;
    drain_exercised_video(&mut peers[2], receive_remote).await;
    eprintln!("signed AV replacement: exact resources, video muted through commit, original explicit unmute replay, VP8 both directions; no full quality qualification");
}

pub(super) async fn drain_exercised_video(peer: &mut Peer, video_handle: u16) {
    drain_video(&mut peer.client, peer.handle, video_handle).await;
}

async fn drain_video(client: &mut CanonicalClient, audio_handle: u16, video_handle: u16) {
    use rvoip_uctp::substrate::observe_rtp_datagram;
    let until = tokio::time::Instant::now() + Duration::from_millis(300);
    let mut observed = 0;
    loop {
        let bytes =
            match tokio::time::timeout_at(until, client.receive_native_media_datagram()).await {
                Ok(bytes) => bytes.unwrap(),
                Err(_) => break,
            };
        observed += 1;
        assert!(observed <= 256, "bounded AV-to-audio fixture drain");
        let packet = observe_rtp_datagram(&bytes).unwrap();
        assert!(
            packet.stream_local_id == audio_handle || packet.stream_local_id == video_handle,
            "an unexercised stream crossed the signed AV fixture"
        );
    }
}
