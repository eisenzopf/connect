//! A browser (WebRTC) leg and a phone share one Session with duplex audio.
//!
//! Canonical port of `gate3_sip_webrtc::browser_and_sip_share_one_durable_session_and_duplex_media_bridge`,
//! whose legacy `sip.dial` application command is refused (unsupported-command).
//! Here the caller invites the phone participant through the public
//! `session.invite` (the configured initial telephone route dials it), a
//! signed WSS WebRTC offer joins the browser to the same Session, and the
//! browser subscribes to the phone's audio. Audio is checked both ways at
//! the wire: each side speaks its own marker, and the phone (at its RTP socket)
//! and the browser (after its real SRTP/RTP receive path) each need a
//! sustained run of the other side's marker. The phone
//! hangs up with BYE and the browser leg stays connected.
use super::*;
#[path = "../../../behaviour/sip_phone.rs"]
mod sip_phone;
use rvoip_sip_core::prelude::Method;
use sip_phone::Phone;

const SESSION: &str = "browser-phone-session";
const CONNECTION: &str = "browser-connection";

/// Each side speaks its own square-wave marker of loud μ-law samples
/// (0x80 and 0x00 decode to about ±32000), so each listener can tell the
/// other side's audio from noise, silence or an echo of its own marker.
const PHONE_PERIOD: usize = 16;
const BROWSER_PERIOD: usize = 40;
/// A sustained run: frames that must carry the marker in one second of
/// 20 ms frames.
const SUSTAINED: usize = 25;

fn square(period: usize) -> Vec<u8> {
    (0..160)
        .map(|i| if i % period < period / 2 { 0x80 } else { 0x00 })
        .collect()
}
/// The phone's marker (the name the shared SIP phone looks for).
fn marked_frame() -> Vec<u8> {
    square(PHONE_PERIOD)
}
/// Any non-silent sample (the shared phone's plain `listen`); this test
/// checks the browser's marker with `carries` instead.
fn audible(payload: &[u8]) -> bool {
    payload.iter().any(|v| *v != 0xff && *v != 0x7f)
}

/// A 20 ms PCMU frame carries the square marker of `period` samples: most
/// samples loud, both signs present, and the loud samples change sign as
/// often as that period does (`320 / period` times a frame, give or take
/// two, whatever the phase). Resampling in the bridge softens each edge, so
/// most samples, not every one, stay loud. Noise and silence are not loud;
/// the other side's marker changes sign at another rate.
fn carries(payload: &[u8], period: usize) -> bool {
    if payload.len() != 160 {
        return false;
    }
    let samples: Vec<i16> = payload.iter().map(|b| decode(*b)).collect();
    let loud: Vec<bool> = samples
        .iter()
        .filter(|s| s.unsigned_abs() > 20_000)
        .map(|s| *s > 0)
        .collect();
    let changes = loud.windows(2).filter(|w| w[0] != w[1]).count();
    let expected = 320 / period;
    loud.len() >= 120
        && loud.contains(&true)
        && loud.contains(&false)
        && changes + 2 >= expected
        && changes <= expected + 2
}

/// Of the frames received in the second after the first marker frame, at
/// least `SUSTAINED` carry the marker. One stray frame or a short burst that
/// then stops does not pass.
fn sustained(frames: &[(Duration, bool)]) -> bool {
    let Some(start) = frames.iter().find(|f| f.1).map(|f| f.0) else {
        return false;
    };
    frames
        .iter()
        .filter(|f| f.1 && f.0 >= start && f.0 < start + Duration::from_secs(1))
        .count()
        >= SUSTAINED
}

/// Publish `pattern` as the browser's PCMU audio every 20 ms.
fn publish_pattern(
    peer: &Arc<RvoipPeerConnection>,
    pattern: Vec<u8>,
) -> (CancellationToken, tokio::task::JoinHandle<u64>) {
    let track = peer.local_audio_track().unwrap();
    let ssrc = peer.local_audio_ssrc().unwrap();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let task = tokio::spawn(async move {
        let mut seq = 1u16;
        let mut sent = 0;
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        loop {
            tokio::select! { biased; _ = cancel.cancelled() => break, _ = tick.tick() => {} }
            let mut packet =
                rvoip_webrtc::media::opus_rtp_packet_for_ssrc(ssrc, seq, u32::from(seq) * 160);
            packet.header.payload_type = 0;
            packet.payload = pattern.clone().into();
            match tokio::time::timeout(
                Duration::from_millis(500),
                track.write_rtp_with_extensions(packet, &[]),
            )
            .await
            {
                Ok(Ok(())) => sent += 1,
                _ => break,
            }
            seq = seq.wrapping_add(1);
        }
        sent
    });
    (stop, task)
}

fn browser_scoped(cid: &str, kind: &str, op: &str, revision: u64, payload: Value) -> Value {
    let mut value = envelope(kind, payload);
    value["cid"] = json!(cid);
    value["sid"] = json!(SESSION);
    value["connid"] = json!(CONNECTION);
    value["operation_id"] = json!(op);
    value["expected_revision"] = json!(revision);
    value
}

/// Send a signed command and wait for its ack. Unlike `command`, events
/// that answer nothing (the phone's Session updates) may arrive in between.
async fn acknowledged(ws: &mut Peer, value: Value) {
    let id = ws.send(value, true).await;
    for _ in 0..128 {
        let e = ws.read().await;
        if e.original()["in_reply_to"] != id {
            assert!(e.original()["in_reply_to"].is_null(), "{:?}", e.original());
            continue;
        }
        assert_ne!(e.kind(), "error", "{:?}", e.original());
        if e.kind() == "ack" {
            return;
        }
    }
    panic!("command did not acknowledge")
}

/// Configure the server's initial telephone route so a public
/// `session.invite` of the peer participant dials `phone`, then restart.
async fn with_phone(f: Fixture, phone: &Phone) -> Fixture {
    let store = &f.server.store;
    let admin = store.authenticate(&f.admin).unwrap();
    let ProvisioningOutcome::Identity {
        identity_id: route_owner,
        ..
    } = store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::Identity {
                operation_id: "browser-phone-route-owner".into(),
                alias: "browser-phone-route-owner".into(),
                kind: IdentityKind::System,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!("route owner")
    };
    let route_key = store
        .issue(
            &route_owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let phone_key = store
        .issue(
            &f.peer.identity_id,
            Scope {
                operations: vec![
                    "connect:control".into(),
                    "connection.offer".into(),
                    "session.accept".into(),
                    "stream.subscribe".into(),
                ],
                recipients: vec!["*".into()],
            },
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
        .execute_provisioning(
            &route_key.id,
            ProvisioningCommand::Endpoint {
                operation_id: "browser-phone-endpoint".into(),
                identity_id: f.peer.identity_id.clone(),
                device: DeviceSpec {
                    id: "browser-phone-device".into(),
                    kind: "telephone".into(),
                    platform: "isolated-canonical-fixture".into(),
                },
                transport: EndpointTransport::Telephone,
                address: "+14155550123".into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some("browser_phone_route".into()),
            },
        )
        .unwrap()
    else {
        panic!("telephone endpoint")
    };
    store
        .execute_provisioning(
            &route_key.id,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "browser-phone-verified".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "isolated-fixture".into(),
            },
        )
        .unwrap();
    let Fixture {
        temp,
        mut config,
        server,
        mut client,
        peer,
        admin,
        key_revision,
    } = f;
    server.shutdown().await.unwrap();
    let bind = std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    // A media range of its own, so parallel tests do not collide.
    let base = 20000 + (bind.port() % 600) * 64;
    config.telephone = Some(
        connect_server::canonical_telephone::CanonicalTelephoneConfig {
            media_bind_ip: None,
            advertised: None,
            media_public_ip: None,
            bind,
            media_port_start: base,
            media_port_end: base + 63,
            outbound: None,
            routes: vec![],
            initial: vec![connect_store::InitialTelephonePolicy {
                endpoint_id,
                endpoint_credential_id: phone_key.id,
                route_credential_id: route_key.id,
                route_reference: "browser_phone_route".into(),
                sip_authority: phone.address.to_string(),
                timeout_seconds: 30,
            }],
        },
    );
    let path = temp.path().join("browser-phone.toml");
    std::fs::write(&path, toml::to_string(&config).unwrap()).unwrap();
    let config = CanonicalServerConfig::load(&path).unwrap();
    let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
    client.endpoint = server.address;
    Fixture {
        temp,
        config,
        server,
        client,
        peer,
        admin,
        key_revision,
    }
}

/// The browser hears the phone: a sustained run of decoded frames, after
/// the browser's real receive path, carries the phone's marker.
async fn browser_hears_phone(
    phone: &Phone,
    rx: &mut tokio::sync::mpsc::Receiver<rvoip_core::stream::MediaFrame>,
) -> bool {
    let began = tokio::time::Instant::now();
    let until = began + Duration::from_secs(5);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    let mut frames = Vec::new();
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(until) => return sustained(&frames),
            _ = tick.tick() => phone.speak().await,
            frame = rx.recv() => {
                let frame = frame.expect("browser receive track stays live");
                let marked = frame.payload_type == Some(0)
                    && carries(&frame.payload, PHONE_PERIOD);
                frames.push((began.elapsed(), marked));
                if sustained(&frames) {
                    return true;
                }
            }
        }
    }
}

/// The phone hears the browser: a sustained run of the frames at the phone's
/// RTP socket carries the browser's marker.
async fn phone_hears_browser(phone: &Phone) -> bool {
    let began = tokio::time::Instant::now();
    let frames = phone
        .listen_with(Duration::from_millis(1500), |payload| {
            (began.elapsed(), carries(payload, BROWSER_PERIOD))
        })
        .await;
    sustained(&frames)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn browser_and_phone_share_one_session_and_bridge_audio_both_ways() {
    let phone = Phone::new(true).await;
    let f = with_phone(configured_end_scope("EdDSA", 8, None, true).await, &phone).await;
    let host = SignalingHost::new(audio_config(), 1).unwrap();
    f.server
        .service
        .install_canonical_webrtc(host.clone())
        .unwrap();
    provision_config(&f, &f.client, 0).await;

    // The caller invites the phone participant: the initial telephone route
    // dials the phone, which answers.
    let mut native = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = native
        .create_conversation("browser-phone-room", input)
        .await
        .unwrap();
    let participant = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    native
        .session_command(Request {
            operation_id: "browser-phone-invite".into(),
            conversation_id: room.id.clone(),
            session_id: SESSION.into(),
            by_participant: Some(participant(&f.client.identity_id)),
            expected_revision: None,
            action: Action::Invite {
                participants: vec![participant(&f.peer.identity_id)],
                medium: "voice".into(),
                intent: "call".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    phone.wait_for_call(Duration::from_secs(10)).await;
    assert!(
        phone.wait_for(Method::Ack, Duration::from_secs(10)).await,
        "the server completes the phone's answer with ACK"
    );

    // The browser joins the same Session over signed WSS WebRTC.
    let browser = RvoipPeerConnection::new(&audio_config(), PeerRole::Offerer)
        .await
        .unwrap();
    let sdp = browser.create_offer_and_gather().await.unwrap();
    let mut ws = Peer::open(&f).await;
    let mut value = offer(&room.id, &sdp);
    value["sid"] = json!(SESSION);
    value["connid"] = json!(CONNECTION);
    value["operation_id"] = json!("browser-offer");
    value["payload"]["streams_offered"][0]["id"] = json!("browser-audio");
    let id = ws.send(value, true).await;
    let answer = ws.read().await;
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    assert_eq!(answer.original()["in_reply_to"], id);
    browser
        .set_remote_answer(
            answer.original()["payload"]["substrate_setup"]["sdp"]
                .as_str()
                .unwrap(),
        )
        .await
        .unwrap();
    browser
        .wait_connected(Duration::from_secs(5))
        .await
        .unwrap();
    // The offer completes once the browser's media is flowing.
    let (stop, sender) = publish_pattern(&browser, square(BROWSER_PERIOD));
    completed(&f, &f.client, "browser-offer").await;

    // The browser selects the phone's audio.
    acknowledged(
        &mut ws,
        browser_scoped(
            &room.id,
            "stream.subscribe",
            "browser-select-phone",
            1,
            json!({"subscriptions":[{"strm_id":"telephone-audio"}]}),
        ),
    )
    .await;
    completed(&f, &f.client, "browser-select-phone").await;

    // Phone → browser, decoded after the browser's real receive path.
    // The browser's receive track appears with the phone's first RTP.
    let track = receiver(&browser, 0);
    tokio::pin!(track);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    let (_stream, mut from_phone) = loop {
        tokio::select! {
            received = &mut track => break received,
            _ = tick.tick() => phone.speak().await,
        }
    };
    assert!(
        browser_hears_phone(&phone, &mut from_phone).await,
        "phone audio reaches the browser"
    );
    // Browser → phone, at the phone's RTP socket.
    phone.drain().await;
    assert!(
        phone_hears_browser(&phone).await,
        "browser audio reaches the phone"
    );

    // The phone hangs up: the server answers the BYE, nothing redials, and the
    // browser leg stays up.
    phone.hang_up().await;
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    while phone.final_response("BYE").is_none() && tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        phone.final_response("BYE"),
        Some(200),
        "a remote BYE is a normal ending"
    );
    assert_eq!(phone.calls(), 1, "nothing redials the phone");
    assert!(browser.is_connected(), "the browser leg stays connected");

    stop.cancel();
    assert!(sender.await.unwrap() > 0);
    ws.socket.close(None).await.unwrap();
    drop(ws);
    browser.close().await.unwrap();
    native.shutdown().await.unwrap();
    f.server.shutdown().await.unwrap();
}

/// The marker checks reject what the validator listed: noise, the
/// listener's own marker coming back, and a single burst.
mod marker_checks {
    use super::*;

    fn frames(marked: impl Fn(usize) -> bool) -> Vec<(Duration, bool)> {
        (0..75)
            .map(|i| (Duration::from_millis(20 * i as u64), marked(i)))
            .collect()
    }
    /// Deterministic noise: random μ-law bytes, and quiet dither around zero.
    fn noise(seed: u32, loud: bool) -> Vec<u8> {
        let mut x = seed;
        (0..160)
            .map(|_| {
                x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let b = (x >> 24) as u8;
                if loud {
                    b
                } else {
                    // 0x70..=0x7f and 0xf0..=0xff: within a few hundred of zero.
                    (b & 0x80) | 0x70 | (b & 0x0f)
                }
            })
            .collect()
    }

    #[test]
    fn each_side_recognises_only_the_other_sides_marker() {
        assert!(carries(&square(PHONE_PERIOD), PHONE_PERIOD));
        assert!(carries(&square(BROWSER_PERIOD), BROWSER_PERIOD));
        // Echo: a listener hearing its own marker back does not pass.
        assert!(!carries(&square(PHONE_PERIOD), BROWSER_PERIOD));
        assert!(!carries(&square(BROWSER_PERIOD), PHONE_PERIOD));
        // Softened edges, as the bridge's resampling leaves them, still pass.
        for period in [PHONE_PERIOD, BROWSER_PERIOD] {
            let mut soft = square(period);
            for i in (0..160).filter(|i| i % (period / 2) == 0) {
                soft[i] = 0xff;
                soft[(i + 1) % 160] = 0x3f;
            }
            assert!(carries(&soft, period), "softened period {period}");
        }
    }

    #[test]
    fn noise_silence_and_comfort_noise_do_not_pass() {
        for seed in 0..200 {
            for period in [PHONE_PERIOD, BROWSER_PERIOD] {
                assert!(!carries(&noise(seed, true), period), "loud noise {seed}");
                assert!(!carries(&noise(seed, false), period), "quiet noise {seed}");
            }
        }
        for period in [PHONE_PERIOD, BROWSER_PERIOD] {
            assert!(!carries(&[0xff; 160], period));
            assert!(!carries(&[0x7f; 160], period));
            // Constant loud samples (no sign change), and a short frame.
            assert!(!carries(&[0x80; 160], period));
            assert!(!carries(&square(period)[..80], period));
        }
    }

    #[test]
    fn a_single_burst_is_not_a_sustained_run() {
        assert!(sustained(&frames(|_| true)));
        assert!(!sustained(&frames(|_| false)));
        assert!(!sustained(&frames(|i| i == 10)), "one frame");
        assert!(
            !sustained(&frames(|i| (10..30).contains(&i))),
            "20-frame burst"
        );
        assert!(
            sustained(&frames(|i| (10..40).contains(&i))),
            "30-frame run"
        );
        // Frames spread out over more than a second are not one run.
        assert!(!sustained(&frames(|i| i % 3 == 0)));
    }
}
