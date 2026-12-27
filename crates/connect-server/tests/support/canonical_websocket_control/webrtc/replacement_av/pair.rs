//! The signed owner and existing AV cases use the same local peers, real
//! encrypted Opus/VP8 publishers and independent decoder observations.
use super::*;

pub(super) struct Pair {
    pub(super) f: Fixture,
    pub(super) host: Arc<SignalingHost>,
    pub(super) cid: String,
    pub(super) initiator: String,
    pub(super) recipient: String,
    pub(super) first: Peer,
    pub(super) second: Peer,
    pub(super) peers: Vec<Arc<RvoipPeerConnection>>,
    pub(super) senders: Vec<private_marker::Producer>,
    pub(super) red: Vec<u8>,
    pub(super) blue: Vec<u8>,
    pub(super) green: Option<Vec<u8>>,
    pub(super) directory: PathBuf,
    pub(super) a: Received,
    pub(super) b: Received,
    pub(super) retained_marker: Option<private_marker::Marker>,
    pub(super) established_markers: Vec<private_marker::Marker>,
}

/// The original receivers start taking RTP as soon as Core installs the
/// route. Keep playout alive across ledger settlement and the other peer's
/// selection. The independent original and held-writer decoders below must
/// still receive fresh markers after both operations complete.
async fn during_playout<T>(
    receiver: &mut Received,
    work: impl std::future::Future<Output = T>,
) -> T {
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            value = &mut work => return value,
            audio = receiver.audio.recv() => assert!(audio.is_some(), "RTC audio closed during selection"),
            video = receiver.video.recv() => assert!(video.is_some(), "RTC video closed during selection"),
        }
    }
}

async fn subscribe(
    f: &Fixture,
    cid: &str,
    index: usize,
    ws: &mut Peer,
    credential: &CanonicalClientConfig,
    peer: &Arc<RvoipPeerConnection>,
    participant: &str,
) -> Received {
    let operation = format!("rtc-av-select-{index}");
    command(
        ws,
        scoped(
            cid,
            index,
            "stream.subscribe",
            &operation,
            1,
            json!({"subscriptions":[{"from_participant":participant,"kinds":["audio"]},
            {"strm_id":format!("rtc-video-{}",1-index)}]}),
        ),
    )
    .await;
    let saved = completed(f, credential, &operation);
    let incoming = receive(peer, index);
    tokio::pin!(saved, incoming);
    tokio::select! {
        biased;
        _ = &mut saved => incoming.await,
        mut receiver = &mut incoming => {
            during_playout(&mut receiver, saved).await;
            receiver
        }
    }
}

pub(super) async fn connected(
    algorithm: &str,
    delay_after_admit: bool,
    check_established: bool,
    busy_retained_route: bool,
) -> Pair {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .try_init();
    let fixtures = PathBuf::from(
        std::env::var("CONNECT_GATE6_AV_FIXTURE_DIR").expect("explicit synthetic AV fixtures"),
    );
    let red = std::fs::read(fixtures.join("red.vp8")).unwrap();
    let blue = std::fs::read(fixtures.join("blue.vp8")).unwrap();
    assert_eq!((red.len(), blue.len()), (64, 64));
    assert_eq!(red[0] & 1, 0);
    assert_eq!(blue[0] & 1, 0);
    let green = if delay_after_admit {
        let encoded = std::fs::read(fixtures.join("green.vp8")).unwrap();
        assert!(!encoded.is_empty() && encoded.len() < 1200 && encoded[0] & 1 == 0);
        assert_ne!(encoded, red);
        assert_ne!(encoded, blue);
        Some(encoded)
    } else {
        None
    };
    let directory = fixtures.join(format!("replacement-{algorithm}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    tracing::debug!(
        target: "connect_server::gate6_rtc_receiver_trace",
        algorithm,
        fixture_directory = %directory.display(),
        "Original synthetic RTC AV fixture created"
    );
    let f = configured_end_scope(algorithm, 8, None, true).await;
    let host = SignalingHost::new(config(), 3).unwrap();
    f.server
        .service
        .install_canonical_webrtc(host.clone())
        .unwrap();
    let other = canonical_webtransport_media::other(&f);
    provision_media_config(&f, &f.client, 0, &["audio", "video"]).await;
    provision_media_config(&f, &other, 1, &["audio", "video"]).await;
    let (cid, initiator, recipient) = canonical_webtransport_media::accepted_caps(
        &f,
        &other,
        "voice+video",
        json!({"audio":["opus"],"video":["vp8"]}),
    )
    .await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let mut peers = vec![];
    let mut senders = vec![];
    let mut retained_marker = None;
    let mut established_markers = Vec::new();
    for (i, ws, credential) in [(0, &mut first, &f.client), (1, &mut second, &other)] {
        let peer = RvoipPeerConnection::new(&config(), PeerRole::Offerer)
            .await
            .unwrap();
        peer.add_local_audio_track().await.unwrap();
        peer.add_local_video_track().await.unwrap();
        let sdp = peer.create_offer_and_gather().await.unwrap();
        let offer = request(&cid, i, &sdp);
        // Another join can hold the retained browser's route map at its first
        // registration. The move later admits its first picture through it.
        #[cfg(feature = "test-support")]
        let busy = (busy_retained_route && i == 1).then(|| {
            let busy = f.server.service.busy_first_media_routes_for_test();
            let busy = busy.unwrap();
            busy.store(1, std::sync::atomic::Ordering::Release);
            busy
        });
        let id = ws.send(offer, true).await;
        let answer = ws.read().await;
        #[cfg(feature = "test-support")]
        if let Some(busy) = busy {
            let left = busy.load(std::sync::atomic::Ordering::Acquire);
            assert_eq!(left, 0, "the first registration was busy");
        }
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{:?}",
            answer.original()
        );
        assert_eq!(answer.original()["in_reply_to"], id);
        peer.set_remote_answer(
            answer.original()["payload"]["substrate_setup"]["sdp"]
                .as_str()
                .unwrap(),
        )
        .await
        .unwrap();
        peer.wait_connected(Duration::from_secs(5)).await.unwrap();
        if check_established {
            let (frequency, frame) = if i == 0 {
                (440.0, &red)
            } else {
                (880.0, &blue)
            };
            let (original, marker) = private_marker::producers(&peer, frequency, frame.clone());
            senders.extend(original);
            established_markers.push(marker);
        } else if i == 1 && delay_after_admit {
            let (original, marker) = private_marker::producers(&peer, 880.0, blue.clone());
            senders.extend(original);
            retained_marker = Some(marker);
        } else {
            senders.push(opus::producer(&peer, if i == 0 { 440.0 } else { 880.0 }));
            senders.push(video_producer(
                &peer,
                if i == 0 { red.clone() } else { blue.clone() },
            ));
        }
        completed(&f, credential, &format!("rtc-offer-{i}")).await;
        peers.push(peer);
    }
    let mut a = subscribe(&f, &cid, 0, &mut first, &f.client, &peers[0], &recipient).await;
    let mut b = during_playout(
        &mut a,
        subscribe(&f, &cid, 1, &mut second, &other, &peers[1], &initiator),
    )
    .await;
    original_av(&mut a, &mut b, &red, &blue, &directory, "before").await;

    Pair {
        f,
        host,
        cid,
        initiator,
        recipient,
        first,
        second,
        peers,
        senders,
        red,
        blue,
        green,
        directory,
        a,
        b,
        retained_marker,
        established_markers,
    }
}
