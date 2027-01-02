//! Genuine original Native QUIC OLD/source→WebRTC B, one signed public Root.
//! No matrix runner, injected Core F/Closed/warm/readiness, or second source
//! control peer. Source codec/epoch/PLI and OLD playout use original SDK owners.
#[path = "../../../public_video_artifacts.rs"]
mod public_video_artifacts;
use super::*;
use connect_protocol::transitions::{OperationAction, OperationState};
use connect_store::native_handoff_pilot_for_test::{mark, PilotRun};
use futures_util::FutureExt;
const MIXED: &str = "native-rtc-public-b-original";
#[path = "native_rtc_public_b/movement.rs"]
pub(super) mod movement;
#[path = "native_rtc_public_b/postcut_terminal_write.rs"]
mod postcut_terminal_write;
#[path = "native_rtc_public_b/return_to_native.rs"]
mod return_to_native;
#[path = "native_rtc_public_b/revoked_receipt.rs"]
mod revoked_receipt;
#[path = "native_rtc_public_b/target_loss.rs"]
mod target_loss;
mod browser_fixture {
    //! Pinned private copy of existing cold normal-CA/browser fixture helpers.
    //! No public helper API or native/Core proof constructor is introduced.
    use super::*;
    use std::{
        path::PathBuf,
        process::{Child, Command},
    };
    pub(super) struct OwnedBrowser(pub(super) Child, bool);
    impl OwnedBrowser {
        pub(super) fn group_cleanup_parts(&mut self) -> (&mut Child, &mut bool) {
            (&mut self.0, &mut self.1)
        }
    }
    impl Drop for OwnedBrowser {
        fn drop(&mut self) {
            if self.1 {
                return;
            }
            // try_wait may itself reap an exited child. Never signal a PGID after
            // that point or when wait ownership is unknown (including startup panic).
            match self.0.try_wait() {
                Ok(None) => {} // STILL unreaped: original PID anchors the group.
                Ok(Some(_)) | Err(_) => {
                    self.1 = true;
                    return;
                }
            }
            let id = self.0.id();
            let _ = self.0.kill();
            #[cfg(unix)]
            let _ = Command::new("/bin/kill")
                .args(["-KILL", "--", &format!("-{id}")])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            let _ = self.0.wait();
        }
    }
    pub(super) fn certificate(f: &mut Fixture) -> PathBuf {
        use rcgen::{
            BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose,
            IsCa, KeyPair, KeyUsagePurpose,
        };
        let mut ca = CertificateParams::default();
        let now = std::time::SystemTime::now();
        ca.not_before = (now - Duration::from_secs(60)).into();
        ca.not_after = (now + Duration::from_secs(3600)).into();
        ca.distinguished_name
            .push(DnType::CommonName, "Connect isolated browser root");
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let issuer = CertifiedIssuer::self_signed(ca, KeyPair::generate().unwrap()).unwrap();
        let mut leaf =
            CertificateParams::new(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
        leaf.not_before = (now - Duration::from_secs(60)).into();
        leaf.not_after = (now + Duration::from_secs(3600)).into();
        leaf.distinguished_name
            .push(DnType::CommonName, "Connect isolated browser listener");
        leaf.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let key = KeyPair::generate().unwrap();
        let cert = leaf.signed_by(&key, &issuer).unwrap();
        let root = f.temp.path().join("browser-root.der");
        std::fs::write(&root, issuer.der()).unwrap();
        f.config.certificate = f.temp.path().join("browser-leaf.der");
        f.config.private_key = f.temp.path().join("browser-leaf-key.der");
        std::fs::write(&f.config.certificate, cert.der()).unwrap();
        std::fs::write(&f.config.private_key, key.serialize_der()).unwrap();
        f.client.trust_certificate = root.clone();
        root
    }
    pub(super) async fn enroll(f: &Fixture, c: &CanonicalClientConfig, index: usize) -> String {
        let actor = f.server.store.authenticate(&f.admin).unwrap().credential_id;
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
            .server
            .store
            .execute_provisioning(
                &actor,
                ProvisioningCommand::Endpoint {
                    operation_id: format!("browser-enroll-{index}"),
                    identity_id: c.identity_id.clone(),
                    device: DeviceSpec {
                        id: c.device_id.clone(),
                        kind: c.device_kind.clone(),
                        platform: c.device_platform.clone(),
                    },
                    transport: EndpointTransport::Webrtc,
                    address: format!("https://localhost/browser-device-{index}"),
                    capabilities: vec!["audio".into(), "video".into()],
                    secret_ref: None,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        f.server
            .store
            .execute_provisioning(
                &actor,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: format!("browser-verify-{index}"),
                    endpoint_id: endpoint_id.clone(),
                    expected_revision: 0,
                    evidence_ref: "designated-isolated-browser".into(),
                },
            )
            .unwrap();
        endpoint_id
    }
    fn signing_jwk(c: &CanonicalClientConfig) -> Value {
        use ed25519_dalek::pkcs8::DecodePrivateKey;
        use p256::elliptic_curve::sec1::ToEncodedPoint;

        // Current fixture keys can be RFC5958 PKCS#8 v2, which the pinned Node
        // OpenSSL parser rejects. Decode the same enrolled key with Rust's typed
        // decoder and send its JWK privately to the ordinary browser SDK instead.
        let encoded = std::fs::read(&c.signing_private_key).unwrap();
        match c.signing_algorithm.as_str() {
            "EdDSA" => {
                let key = ed25519_dalek::SigningKey::from_pkcs8_der(&encoded).unwrap();
                json!({"kty":"OKP","crv":"Ed25519",
                "d":URL_SAFE_NO_PAD.encode(key.to_bytes()),
                "x":URL_SAFE_NO_PAD.encode(key.verifying_key().to_bytes())})
            }
            "ES256" => {
                let key = p256::SecretKey::from_pkcs8_der(&encoded).unwrap();
                let public = key.public_key().to_encoded_point(false);
                json!({"kty":"EC","crv":"P-256",
                "d":URL_SAFE_NO_PAD.encode(key.to_bytes()),
                "x":URL_SAFE_NO_PAD.encode(public.x().unwrap()),
                "y":URL_SAFE_NO_PAD.encode(public.y().unwrap())})
            }
            _ => panic!("Unknown fixture signing algorithm"),
        }
    }

    pub(super) async fn browser(
        root: &Path,
        directory: &Path,
        ca: &Path,
        engine: &str,
    ) -> (OwnedBrowser, u16) {
        let (variable, log_name) = match engine {
            "chrome" => ("CONNECT_GATE6_CHROME", "chrome.log"),
            "firefox" => ("CONNECT_GATE6_FIREFOX", "firefox.log"),
            _ => panic!("unrecognized owned browser"),
        };
        let binary =
            PathBuf::from(std::env::var_os(variable).expect("designated installed browser"));
        let profile = directory.join("normal-trust-profile");
        let imported = Command::new("python3")
            .arg(root.join("scripts/video/browser_profile.py"))
            .arg(engine)
            .arg(&binary)
            .arg(&profile)
            .arg(ca)
            .output()
            .unwrap();
        assert!(imported.status.success(), "normal private CA import failed");
        init::private_write(&directory.join("trust-import.json"), &imported.stdout).unwrap();
        let log = directory.join(log_name);
        let mut command = Command::new(binary);
        if engine == "firefox" {
            // This disposable profile supplies only local synthetic media.
            // Normal CA verification remains enabled by the BiDi connection.
            std::fs::write(profile.join("user.js"),
                "user_pref(\"media.peerconnection.ice.loopback\", true);\nuser_pref(\"media.autoplay.default\", 0);\nuser_pref(\"media.autoplay.blocking_policy\", 0);\n"
            ).unwrap();
            command
                .args([
                    "--headless",
                    "--no-remote",
                    "--remote-debugging-port",
                    "0",
                    "--profile",
                ])
                .arg(&profile);
        } else {
            command.args([
                "--headless=new",
                "--remote-debugging-address=127.0.0.1",
                "--remote-debugging-port=0",
                "--no-first-run",
                "--no-default-browser-check",
                "--disable-background-networking",
                "--disable-sync",
                "--disable-breakpad",
                "--disable-crash-reporter",
                "--autoplay-policy=no-user-gesture-required",
                "--disable-background-timer-throttling",
                "--disable-renderer-backgrounding",
            ]);
            if cfg!(target_os = "linux")
                && std::env::var("CONNECT_GATE6_OWNED_BROWSER_CONTAINER").as_deref() == Ok("1")
            {
                command.args(["--no-sandbox", "--allow-loopback-in-peer-connection"]);
            }
            command.arg(format!("--user-data-dir={}", profile.display()));
        }
        command
            .arg("about:blank")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let mut owner = OwnedBrowser(command.spawn().unwrap(), false);
        let port = tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                if engine == "firefox" {
                    if let Ok(text) = std::fs::read_to_string(&log) {
                        if let Some(port) = text
                            .lines()
                            .filter_map(|line| {
                                line.split_once("WebDriver BiDi listening on ")
                                    .map(|(_, url)| url)
                            })
                            .filter_map(|url| url::Url::parse(url).ok())
                            .filter(|url| {
                                url.scheme() == "ws" && url.host_str() == Some("127.0.0.1")
                            })
                            .find_map(|url| url.port().filter(|port| *port > 0))
                        {
                            return port;
                        }
                    }
                } else if let Ok(text) = std::fs::read_to_string(profile.join("DevToolsActivePort"))
                {
                    if let Some(port) = text.lines().next().and_then(|s| s.parse::<u16>().ok()) {
                        return port;
                    }
                }
                assert!(
                    owner.0.try_wait().unwrap().is_none(),
                    "original {engine} startup owner exited"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("installed browser startup cutoff");
        (owner, port)
    }

    pub(super) fn target_actor(f: &Fixture, c: &CanonicalClientConfig) -> Value {
        json!({"url":format!("wss://localhost:{}/connect",f.server.websocket_address.unwrap().port()),
        "credential":c.credential,"identityId":c.identity_id,"device":{"id":c.device_id,"kind":c.device_kind,"platform":c.device_platform},
        "signing":{"algorithm":c.signing_algorithm,"keyId":c.signing_key_id,"jwk":signing_jwk(c)},
        "server":{"algorithm":c.server_algorithm,"keyId":c.server_key_id,"publicRaw":URL_SAFE_NO_PAD.encode(std::fs::read(&c.server_public_key).unwrap()),"notBefore":c.server_key_not_before.timestamp(),"expiresAt":c.server_key_expires_at.timestamp()}})
    }
}
// Cold PRIVATE mixed inputs only. The shared sparse fixture intentionally
// leaves chroma at zero; that clips RGB source identity in a browser. Preserve
// every authored Y marker/texture byte and all frame/sample clocks; write only
// the U/V planes of the two original sources this selector actually uses.
fn neutralize_selected_mixed_chroma(paths: &[std::path::PathBuf]) {
    use std::io::{Seek, SeekFrom, Write};
    const LUMA: u64 = 640 * 360;
    const FRAME: u64 = LUMA * 3 / 2;
    let neutral_chroma = vec![128u8; usize::try_from(LUMA / 2).unwrap()];
    assert_eq!(paths.len(), 6, "same original representative input set");
    for source in [0usize, 3] {
        let path = &paths[source];
        assert_eq!(
            path.file_name().unwrap().to_str().unwrap(),
            format!("representative-source-{source}.i420")
        );
        let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        let expected = u64::from(FRAMES) * FRAME;
        assert_eq!(file.metadata().unwrap().len(), expected);
        for frame in 0..FRAMES {
            file.seek(SeekFrom::Start(u64::from(frame) * FRAME + LUMA))
                .unwrap();
            file.write_all(&neutral_chroma).unwrap();
        }
        file.sync_all().unwrap();
        assert_eq!(
            file.metadata().unwrap().len(),
            expected,
            "chroma preparation never changes original frame count/layout"
        );
    }
}
fn fresh_until(until: Instant) -> RequestOptions {
    programme::request(until)
}

// Decoded packets can precede the Session owner's confirmed start. Observe
// only the original pair, keeping the signed SDK read as the revision source.
async fn original_activation(
    f: &Fixture,
    session: &sdk::Session,
    originals: &[sdk::ConnectionSnapshot],
    until: Instant,
) -> u64 {
    assert_eq!(originals.len(), 2);
    assert_ne!(originals[0].participant_id, originals[1].participant_id);
    let cid = session.conversation_id().as_str();
    let sid = session.id().as_str();
    let (view, flows, start) = timeout_at(
        until,
        f.server.service.session_activation_for_test(cid, sid, 2),
    )
    .await
    .expect("both original QUIC flows confirmed within the media deadline")
    .expect("mounted original Session owner");
    assert_eq!(view.conversation_id, cid);
    assert_eq!(view.id, sid);
    assert_eq!(view.state, "active");
    let start = start.expect("original SessionStarted receipt");
    assert_eq!(start.session.id, sid);
    assert_eq!(start.session.conversation_id, cid);
    assert_eq!(start.session.topology_revision, view.topology_revision);
    assert_eq!(start.active_connections, flows);
    assert_eq!(flows.len(), 2);
    assert_eq!(start.participants_present.len(), 2);
    for original in originals {
        assert_eq!(&original.session_id, session.id());
        assert_eq!(&original.conversation_id, session.conversation_id());
        let participant = original.participant_id.as_str();
        assert!(start.participants_present.iter().any(|p| p == participant));
        assert!(flows.iter().any(|flow| {
            flow.connid == original.id.as_str()
                && flow.participant_id == participant
                && flow.transport == EndpointTransport::Quic.as_str()
        }));
    }
    view.topology_revision
}

// Cold public observations only; no grant, new request or allocation factory.
fn retain_original_allocation_status(attempt: u64, snapshot: &sdk::OperationSnapshot) {
    let diagnostic = sdk::helper::snapshot_json(snapshot);
    let text = diagnostic.to_string();
    if text.len() <= 16 * 1024 {
        eprintln!("NATIVE_ORIGINAL_PRE_ALLOCATION_STATUS attempt={attempt} {text}");
    } else {
        let token = |value: &Value| {
            value
                .as_str()
                .filter(|s| {
                    s.len() <= 96
                        && s.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"_.:-".contains(&b))
                })
                .map(str::to_owned)
        };
        let problem = &diagnostic["problem"];
        eprintln!(
            "NATIVE_ORIGINAL_PRE_ALLOCATION_STATUS attempt={attempt} {}",
            json!({"profile":"connect/native-original-status-diagnostic/1","state":snapshot.state,"revision":snapshot.revision,"recordId":snapshot.record_id,"problem":{"code":problem["code"].as_u64(),"category":token(&problem["category"]),"reason":token(&problem["reason"])},"full_snapshot_omitted_bytes":text.len()})
        );
    }
}
// Native QUIC subscribes by the publisher's stream ID. The signed selection
// adds the actual receive-only video binding. An extra unselected route in the
// initial offer would never carry traffic and would veto SessionStarted.
fn native_publications(index: usize) -> NonEmpty<sdk::OfferedStream> {
    NonEmpty {
        first: sdk::OfferedStream {
            id: format!("representative-audio-{index}").parse().unwrap(),
            kind: Medium::Audio,
            direction: Direction::Sendrecv,
            codecs: single("opus".into()),
        },
        rest: vec![sdk::OfferedStream {
            id: format!("representative-video-{index}").parse().unwrap(),
            kind: Medium::Video,
            direction: Direction::Sendonly,
            codecs: single("vp8".into()),
        }],
    }
}
fn require_native_pair(connection: &sdk::Connection, local: usize, remote: usize) {
    let active = connection.native_negotiation().unwrap().unwrap();
    assert_eq!(
        active.streams.len(),
        3,
        "one receive binding per selected camera"
    );
    for (id, medium, direction) in [
        (
            format!("representative-audio-{local}"),
            Medium::Audio,
            Direction::Sendrecv,
        ),
        (
            format!("representative-video-{local}"),
            Medium::Video,
            Direction::Sendonly,
        ),
        (
            format!("representative-video-{remote}"),
            Medium::Video,
            Direction::Recvonly,
        ),
    ] {
        assert!(active.streams.iter().any(|s| {
            s.id.as_str() == id
                && s.medium == medium
                && s.direction == direction
                && s.stream_local_id.is_some_and(|handle| handle > 0)
        }));
    }
}
async fn read_browser_file(
    directory: &Path,
    name: &str,
    runner: &mut tokio::process::Child,
    until: Instant,
) -> Value {
    timeout_at(until, async {
        loop {
            let path = directory.join(format!("{name}.json"));
            if path.is_file() {
                let bytes = std::fs::read(path).unwrap();
                assert!(bytes.len() < 65536);
                return serde_json::from_slice(&bytes).unwrap();
            }
            // One byte after each atomic rename. A queued byte also covers
            // the race between checking the file and parking this reader.
            use tokio::io::AsyncReadExt;
            runner
                .stdout
                .as_mut()
                .unwrap()
                .read_u8()
                .await
                .unwrap_or_else(|_| panic!("same original browser exited before {name}"));
        }
    })
    .await
    .unwrap_or_else(|_| panic!("same original browser IPC cutoff {name}"))
}
fn publish_file(directory: &Path, name: &str, value: &Value) {
    let pending = directory.join(format!("{name}.pending"));
    init::private_write(&pending, &serde_json::to_vec(value).unwrap()).unwrap();
    std::fs::rename(pending, directory.join(format!("{name}.json"))).unwrap();
}
// Immutable public SDK current binding projection, never a Core/transport
// capability. The SAME Client workers above own both Session Connections.
async fn pooled_bindings(
    connections: &[sdk::Connection],
    session: &sdk::SessionId,
    until: Instant,
) -> Vec<Value> {
    let mut values = Vec::new();
    for connection in connections {
        let current = connection.refresh(fresh_until(until)).await.unwrap();
        assert_eq!(&current.session_id, session);
        assert_eq!(current.generation, 1);
        let native = connection
            .native_negotiation()
            .unwrap()
            .expect("SAME original native physical parameters");
        let streams=native.streams.iter().map(|stream|json!({"id":stream.id,"medium":format!("{:?}",stream.medium),"direction":format!("{:?}",stream.direction),"codec":stream.codec,"handle":stream.stream_local_id})).collect::<Vec<_>>();
        values.push(json!({"connection":current.id,"session":current.session_id,"endpoint":current.endpoint_id,"device":current.device_id,"generation":current.generation,"state":current.state,"revision":current.revision,"stream_revision":current.stream_revision,"native":{"source_clock":native.source_clock,"stream_revision":native.stream_revision,"feedback":native.video_feedback,"streams":streams}}));
    }
    values
}
fn decoder_events(progress: &SharedProgress) -> tokio::sync::watch::Receiver<()> {
    progress
        .lock()
        .unwrap()
        .decoded
        .as_ref()
        .unwrap()
        .subscribe()
}

fn monitor_pooled_originals(
    progress: Vec<SharedProgress>,
    epochs: Vec<sdk::VideoReceiveEpoch>,
    stop: CancellationToken,
    until: Instant,
) -> Work {
    tokio::spawn(async move {
        AssertUnwindSafe(async {
            assert_eq!(progress.len(),2);assert_eq!(epochs.len(),2);
            let mut changed = decoder_events(&progress[0]);
            loop {
                let mut deadline = until;
                for (value,epoch) in progress.iter().zip(&epochs) {
                    let p=value.lock().unwrap();
                    assert_eq!(p.epoch.as_ref(),Some(epoch),"unrelated Session keeps original authenticated native source epoch");
                    for last in [p.last_video.unwrap(),p.last_audio.unwrap()] {
                        deadline=deadline.min(last+Duration::from_secs(1));
                    }
                }
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    _ = tokio::time::sleep_until(deadline) => {
                        if deadline == until { break; }
                        // A decode racing the deadline owns its updated time.
                        for value in &progress {
                            let p=value.lock().unwrap();
                            assert!(p.last_video.unwrap().elapsed() < Duration::from_secs(1),"unrelated actual decoded video cannot stall for more than original1s limit");
                            assert!(p.last_audio.unwrap().elapsed() < Duration::from_secs(1),"unrelated actual decoded PCM cannot stall for more than original1s limit");
                        }
                    },
                    event = changed.changed() => event.unwrap(),
                }
            }
        }).catch_unwind().await.map_err(panic_text)
    })
}
fn progress_deltas(before: &[Progress], after: &[Progress]) -> Vec<Value> {
    before.iter().zip(after).map(|(a,b)|json!({
        "decoded_frames":b.frames-a.frames,"decoded_audio_samples":b.audio_samples.saturating_sub(a.audio_samples),
        "decoded_audio_packets":b.audio_continuity.last.map(|o|o.decode_serial).unwrap_or(0)-a.audio_continuity.last.map(|o|o.decode_serial).unwrap_or(0),
        "audio_run_resets":b.audio_run_nonincreases-a.audio_run_nonincreases,
        "audio_ssrc_changes":b.audio_continuity.ssrc_changes-a.audio_continuity.ssrc_changes,
        "audio_sequence_discontinuities":b.audio_continuity.sequence_discontinuities-a.audio_continuity.sequence_discontinuities,
        "audio_timestamp_discontinuities":b.audio_continuity.timestamp_discontinuities-a.audio_continuity.timestamp_discontinuities,
        "published_frames":b.published_frames-a.published_frames,"published_audio_packets":b.published_audio_packets-a.published_audio_packets
    })).collect()
}
// During a mixed move the retained publisher feeds both the original receiver
// and the Firefox candidate. Both native peers still publish and receive during
// the pre-cut holds. The public incumbent must keep the exact source epoch;
// the retained receiver must also render fresh original video and real PCM.
// Decoder.samples is a consecutive-run length which restarts on an RTP gap.
// Accepted PCM decode serials and SSRC identify actual progress across a gap;
// the cutoff, current run floor and elapsed playout limits still apply.
async fn await_incumbent_playout(
    progress: &[SharedProgress],
    until: Instant,
    directory: &Path,
    phase: &str,
) -> Vec<Value> {
    let mut changed = decoder_events(&progress[0]);
    let before = clone_progress(progress);
    assert_eq!(before.len(), 2);
    let previous = &before[0];
    let first_new_timestamp = u32::try_from(before[1].encoded_frames * 3000).unwrap();
    let first_new_reverse_timestamp = u32::try_from(before[0].encoded_frames * 3000).unwrap();
    let reverse_audio = before[1]
        .audio_continuity
        .last
        .expect("original retained PCM");
    timeout_at(until, async {
        loop {
            let mut deadline = until;
            let advanced = {
                let old_guard = progress[0].lock().unwrap();
                let sender_guard = progress[1].lock().unwrap();
                let old = &*old_guard;
                let sender = &*sender_guard;
                assert_eq!(old.epoch, previous.epoch, "incumbent decoded a different source");
                assert_eq!(
                    old.audio_run_nonincreases, previous.audio_run_nonincreases,
                    "incumbent original audio discontinuity: previous={:?} current={:?}",
                    previous.audio_continuity, old.audio_continuity
                );
                assert_eq!(sender.epoch, before[1].epoch, "retained peer lost original video");
                let reverse_now = sender.audio_continuity.last.expect("retained PCM remains current");
                assert_eq!(reverse_now.current.ssrc, reverse_audio.current.ssrc,
                    "retained public audio switched source during private preparation: {:?}", sender.audio_continuity);
                for (slot, receiver) in [old, sender].into_iter().enumerate() {
                    for (medium, last) in [("opus", receiver.last_audio), ("vp8", receiver.last_video)] {
                        if let Some(last) = last { deadline = deadline.min(last + Duration::from_secs(1)); }
                        if last.is_none_or(|at| at.elapsed() >= Duration::from_secs(1)) {
                            let roles = ["incumbent-native-0", "retained-native-3"];
                            let rows = [old, sender].into_iter().enumerate().map(|(i, value)| {
                                let audio = value.audio_continuity.last.unwrap();
                                json!({"role":roles[i],"last_audio_ms":value.last_audio.map(|t|t.elapsed().as_millis()),
                                "last_video_ms":value.last_video.map(|t|t.elapsed().as_millis()),"video_frames":value.frames,
                                "post_checkpoint_video_frames":value.frames-before[i].frames,
                                "encoded_frames":value.encoded_frames,"published_frames":value.published_frames,
                                "published_audio":value.published_audio_packets,"source_video_ssrc":value.epoch.as_ref().map(|e|e.ssrc),
                                "video_rtp_timestamp":value.timestamp,"audio_source_ssrc":audio.current.ssrc,
                                "audio_sequence":audio.current.sequence,"audio_rtp_timestamp":audio.current.timestamp,
                                "audio_decode_serial":audio.decode_serial,"consecutive_pcm":value.audio_samples,
                                "audio_resets":value.audio_continuity.resets,"audio_sequence_gaps":value.audio_continuity.sequence_discontinuities,
                                "video_losses":value.video_losses,"waiting_for_key":value.video_waiting_key})
                            }).collect::<Vec<_>>();
                            let proof = json!({"phase":phase,"role":roles[slot],"medium":medium,"routes":rows});
                            publish_file(directory,"incumbent-stall",&proof);
                            panic!("admitted {medium} on {} exceeded the original one-second playout limit during {phase}: {proof}",roles[slot]);
                        }
                    }
                }
                old.frames >= previous.frames + 3
                    && old.audio_samples >= previous.audio_samples + 2880
                    && old.timestamp.is_some_and(|v| v >= first_new_timestamp)
                    && sender.frames >= before[1].frames + 3
                    && sender.timestamp.is_some_and(|v| v >= first_new_reverse_timestamp)
                    && reverse_now.decode_serial >= reverse_audio.decode_serial + 3
                    && sender.audio_samples >= 2880
                    && sender.published_frames > before[1].published_frames
                    && sender.published_audio_packets > before[1].published_audio_packets
                    && old.published_frames > previous.published_frames
                    && old.published_audio_packets > previous.published_audio_packets
            };
            if advanced {
                return progress_deltas(&before, &clone_progress(progress));
            }
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => {},
                event = changed.changed() => event.unwrap(),
            }
        }
    })
    .await
    .expect("old native receiver failed to decode fresh original PCM and video during the control hold")
}
async fn await_pooled_advancement(progress: &[SharedProgress], until: Instant) {
    assert_eq!(progress.len(), 2);
    let mut changed = decoder_events(&progress[0]);
    let before = progress
        .iter()
        .map(|value| {
            let p = value.lock().unwrap();
            (
                p.frames,
                p.audio_samples,
                p.published_frames,
                p.published_audio_packets,
                p.timestamp,
                p.epoch.clone(),
                p.audio_run_nonincreases,
                p.encoded_frames,
            )
        })
        .collect::<Vec<_>>();
    timeout_at(until,async {loop {
        let advanced=progress.iter().zip(&before).enumerate().all(|(slot,(value,old))|{let p=value.lock().unwrap();
            assert_eq!(p.epoch,old.5,"same unrelated native source identity, no rebind");assert_eq!(p.audio_run_nonincreases,old.6,"unrelated contiguous PCM cannot reset during a different Session's move");
            // Both counterpart chains are original Native->Native. The real
            // encoder count increments BEFORE Sample broadcast. Reading N
            // proves Sample(index N) was not published to its publisher at
            // this checkpoint. Its original source timestamp is N*3000;
            // the native normalizer/fragmenter preserve those header bytes.
            // Requiring that decoded coordinate defeats pre-checkpoint buffer
            // progress without comparing any independent PC/clock timeline.
            let future_original=before[1-slot].7.checked_mul(3000).and_then(|value|u32::try_from(value).ok()).expect("bounded35s native source timestamp does not wrap");
            let decoded_after=p.timestamp.is_some_and(|timestamp|timestamp>=future_original);
            p.frames>=old.0+3&&p.audio_samples>=old.1+2880&&p.published_frames>old.2&&p.published_audio_packets>old.3&&p.timestamp!=old.4&&decoded_after
        });
        if advanced{break;}changed.changed().await.unwrap();
    }}).await.expect("actual unrelated Session decoders and original publishers must advance under SAME original move cutoff");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit installed Chromium/Node/live codecs; pooled two-Session Native QUIC OLD and announced publisher to signed public WebRTC B"]
async fn actual_native_old_and_announced_publisher_to_webrtc_b_use_original_sdk_root_and_same_warmed_decoder(
) {
    mixed_public_target("chrome", false, Boundary::Ordinary).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "installed Firefox with normal trust, Native QUIC publisher and OLD, signed WebRTC handoff and real warmed decoder"]
async fn actual_native_old_to_firefox_webrtc_uses_original_signed_root_and_warmed_decoder() {
    mixed_public_target("firefox", false, Boundary::Ordinary).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "installed Firefox, original Rust device and live VP8/Opus, verifies a signed reverse mixed handoff"]
async fn actual_firefox_webrtc_returns_to_original_native_device_with_overlapping_decoders() {
    mixed_public_target("firefox", true, Boundary::Ordinary).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live signed Firefox handoff while the original post-Ready controller writer is held"]
async fn actual_native_old_to_firefox_defers_unpublished_seal_until_original_writer_releases() {
    mixed_public_target("firefox", false, Boundary::UnpublishedSeal).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "actual Firefox public A/V during the original first Completed/Activated Store exclusion"]
async fn actual_firefox_public_av_advances_before_first_original_completed_and_activated() {
    mixed_public_target("firefox", false, Boundary::FirstCompletion).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "actual Firefox original signed release loss under terminal SQL exclusion"]
async fn co_r046_lost_first_release_recovers_public_av_before_terminal_sql() {
    mixed_public_target("firefox", false, Boundary::LostFirstRelease).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "actual Firefox withholding every signed release while terminal SQL is held"]
async fn co_r046_withheld_signed_releases_keep_public_av_closed_until_sql_unheld() {
    mixed_public_target("firefox", false, Boundary::WithheldReleases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "negotiated Firefox receiver acknowledgment loss at the physical signed WebSocket"]
async fn co_r046_lost_receiver_ack_recovers_one_original_physical_switch() {
    mixed_public_target("firefox", false, Boundary::LostReceiverAck).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit local Firefox/WebRTC handoff: revocation while an authentic acknowledgment is in flight"]
async fn co_r046_revoke_target_while_receiver_ack_is_in_flight() {
    mixed_public_target("firefox", false, Boundary::RevokedReceiverAck).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit local Firefox/WebRTC handoff: hold the candidate audio decoder input"]
async fn co_r041_handoff_waits_for_candidate_audio() {
    mixed_public_target("firefox", false, Boundary::DelayedAudio).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit local Firefox/WebRTC handoff: hold the candidate preview video decoder input"]
async fn co_r041_handoff_waits_for_candidate_video_keyframe() {
    mixed_public_target("firefox", false, Boundary::DelayedKeyframe).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit local Firefox/WebRTC handoff: fail the original terminal SQLite write after real publication"]
async fn co_r047_terminal_write_fails_after_physical_publication() {
    mixed_public_target("firefox", false, Boundary::TerminalWriteFailure).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit local Firefox/WebRTC handoff: signed successor takeover ends the bounded old receive-only drain"]
async fn co_r043_signed_takeover_ends_old_receive_drain() {
    mixed_public_target("firefox", false, Boundary::ReceiverOverlapTakeover).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit local Firefox/WebRTC handoff: withheld takeover leaves only the fixed drain deadline"]
async fn co_r043_withheld_takeover_expires_at_fixed_drain_deadline() {
    mixed_public_target("firefox", false, Boundary::ReceiverOverlapExpiry).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit local Firefox/WebRTC handoff: revoke the OLD signing credential after signed publication"]
async fn co_r043_old_credential_revocation_ends_the_published_drain() {
    mixed_public_target("firefox", false, Boundary::ReceiverOverlapRevocation).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit local Firefox/WebRTC handoff: shutdown during the original physical receive drain"]
async fn co_r043_shutdown_ends_the_published_drain() {
    mixed_public_target("firefox", false, Boundary::ReceiverOverlapShutdown).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "explicit local Firefox/WebRTC handoff: the published target disappears without connection.end"]
async fn co_r047_target_lost_permanently_after_publication() {
    mixed_public_target("firefox", false, Boundary::TargetLostAfterPublication).await;
}

#[path = "receipt_publication_probe.rs"]
mod receipt_publication_probe;
#[path = "receive_drain_probe.rs"]
mod receive_drain_probe;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Boundary {
    Ordinary,
    UnpublishedSeal,
    FirstCompletion,
    LostFirstRelease,
    LostReceiverAck,
    WithheldReleases,
    RevokedReceiverAck,
    DelayedAudio,
    DelayedKeyframe,
    TerminalWriteFailure,
    ReceiverOverlapTakeover,
    ReceiverOverlapExpiry,
    ReceiverOverlapRevocation,
    ReceiverOverlapShutdown,
    TargetLostAfterPublication,
}

fn wall_millis() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
        * 1000.0
}

fn require_first_completion_unwritten(db: &rusqlite::Connection, record: &str, candidate: &str) {
    assert!(!record.is_empty());
    movement::cut(db, record, candidate, false);
}

async fn mixed_public_target(engine: &str, roundtrip: bool, boundary: Boundary) {
    let withhold_releases = boundary == Boundary::WithheldReleases;
    let drop_first_release = withhold_releases || boundary == Boundary::LostFirstRelease;
    let drop_receiver_ack = boundary == Boundary::LostReceiverAck;
    let revoke_pending_ack = boundary == Boundary::RevokedReceiverAck;
    let fail_terminal_write = boundary == Boundary::TerminalWriteFailure;
    let interrupt_overlap = match boundary {
        Boundary::ReceiverOverlapRevocation => Some("Revoked"),
        Boundary::ReceiverOverlapShutdown => Some("Shutdown"),
        _ => None,
    };
    let withhold_presented =
        boundary == Boundary::ReceiverOverlapExpiry || interrupt_overlap.is_some();
    let receiver_overlap = withhold_presented || boundary == Boundary::ReceiverOverlapTakeover;
    let lose_target = boundary == Boundary::TargetLostAfterPublication;
    let held_track = match boundary {
        Boundary::DelayedAudio => Some("audio"),
        Boundary::DelayedKeyframe => Some("video"),
        _ => None,
    };
    let count_original_switch = drop_first_release
        || drop_receiver_ack
        || revoke_pending_ack
        || fail_terminal_write
        || held_track.is_some()
        || receiver_overlap
        || lose_target;
    let hold_first_completion = drop_receiver_ack
        || revoke_pending_ack
        || fail_terminal_write
        || drop_first_release
        || boundary == Boundary::FirstCompletion;
    assert_eq!(std::env::consts::ARCH, "aarch64");
    assert!(matches!(std::env::consts::OS, "linux" | "macos"));
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap();
    // Shared targets also have packet sites; admit only these exact cold
    // modules. Missing module metadata fails closed for this diagnostic.
    use tracing_subscriber::prelude::*;
    let publications = receipt_publication_probe::CorePublications::default();
    let failed_appends = postcut_terminal_write::FailedAppends::default();
    let drains = receive_drain_probe::DrainEnds::default();
    let control_trace_installed =
        tracing_subscriber::registry()
            .with(fail_terminal_write.then(|| failed_appends.clone().with_filter(
                tracing_subscriber::filter::filter_fn(|meta| meta.target() == postcut_terminal_write::TARGET),
            )))
            .with(receiver_overlap.then(|| drains.clone().with_filter(
                tracing_subscriber::filter::filter_fn(|meta| meta.target() == receive_drain_probe::TARGET),
            )))
            .with(count_original_switch.then(|| publications.clone().with_filter(
                tracing_subscriber::filter::filter_fn(|meta| meta.target() == "connect_service::core_replacement_publication"),
            )))
            .with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .with_writer(std::io::stderr)
                    .with_filter(tracing_subscriber::filter::filter_fn(|meta| {
                        // Admit the Store's fieldless enabled! probe and only
                        // its bounded, credential-free admission stage event.
                        if meta.target() == "connect_store::peer_admission" {
                            return meta.module_path() == Some("connect_store::peer_authority::admission")
                                && meta.level() == &tracing::Level::DEBUG
                                && (meta.fields().iter().next().is_none()
                                    || (meta.fields().field("stage").is_some()
                                        && meta.fields().field("code").is_some()
                                        && meta.fields().iter().all(|field| matches!(field.name(),
                                            "message" | "command" | "stage" | "elapsed_us" | "code"))));
                        }
                        // The signed move admission site reports only its fixed
                        // stage and public error code. Exclude any other fields.
                        if meta.module_path() == Some("connect_service::peer_authority::replacement") {
                            return meta.target() == "connect_service::peer_authority::replacement"
                                && meta.level() == &tracing::Level::DEBUG
                                && meta.fields().field("stage").is_some()
                                && meta.fields().field("code").is_some()
                                && meta.fields().iter().all(|field| matches!(field.name(), "message" | "stage" | "code"));
                        }
                        // The installed Session path emits only these bounded
                        // stages. Never trace browser requests, SDP or secrets.
                        if meta.target() == "connect_service::session_runtime::replacement" {
                            return matches!(meta.module_path(),
                                Some("connect_service::canonical_media::owner_start::dispatch")
                                | Some("connect_service::canonical_media::owner_audio")
                                | Some("connect_service::session_runtime::replace_participant_control")
                                | Some("connect_service::session_runtime::replace::adapter"))
                                && meta.level() == &tracing::Level::DEBUG
                                && meta.fields().field("stage").is_some()
                                && meta.fields().iter().all(|field| matches!(field.name(),
                                    "message" | "record" | "stage" | "code" | "retained_sip" | "reason"));
                        }
                        // RT-6 step 4a: the Session owner's decision beside the Store's.
                        if matches!(meta.module_path(), Some("connect_service::session_runtime::shadow_replace" | "connect_service::session_runtime::shadow_status")) {
                            return meta.target() == "connect_service::session_runtime";
                        }
                        if matches!(meta.module_path(), Some("rvoip_core::staged_streams")
                            | Some("connect_service::canonical_replacement::public_video::installation")
                            | Some("connect_service::canonical_media::established_native")) {
                            return meta.target() == "connect_service::original_replacement_terminal"
                                && meta.level() == &tracing::Level::DEBUG;
                        }
                        if meta.module_path() == Some("connect_service::canonical_replacement::movement::managed_final") {
                            return meta.target() == "connect_service::canonical_replacement"
                                && meta.level() == &tracing::Level::DEBUG;
                        }
                        matches!(
                        meta.module_path(),
                        Some("connect_service::canonical_replacement::preparation")
                            | Some("connect_service::canonical_replacement::public_video::pipeline")
                            | Some("rvoip_core::staged_streams::direct_subscriptions::post_cut_public::initial_picture")
                            | Some("connect_service::canonical_replacement::allocation")
                    ) && matches!(
                            meta.target(),
                            "connect_service::canonical_replacement"
                                | "connect_service::replacement_phase_trace"
                                | "connect_service::original_replacement_terminal"
                                | "connect_service::canonical_replacement::allocation"
                        ) && meta.level() == &tracing::Level::DEBUG
                    })),
            )
            .try_init()
            .is_ok();
    if count_original_switch {
        assert!(
            control_trace_installed,
            "own direct Core publication observation during this isolated run"
        );
    }
    eprintln!(
        "native-replacement-control-diagnostic subscriber_installed={control_trace_installed}"
    );
    // RT-0: opt-in SQL baseline of one signed connection.replace. Every Store
    // connection opened while the run is active is traced by statement kind.
    let pilot = std::env::var_os("CONNECT_REPLACE_BASELINE").map(|_| PilotRun::start());
    let mut f =
        Fixture::with_extra_scopes("EdDSA", 12, true, true, true, &["connection.replace"]).await;
    let mut retained_artifacts = public_video_artifacts::Capture::new(
        &root,
        f.temp.path().join("native-rtc-public-b"),
        f.config.database.clone(),
    );
    let ca = browser_fixture::certificate(&mut f);
    f.server.shutdown().await.unwrap();
    let assets = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let asset_port = assets.local_addr().unwrap().port();
    f.config.websocket = Some(
        connect_server::canonical_websocket::CanonicalWebSocketConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            mount_path: "/connect".into(),
            allowed_origins: vec![format!("http://127.0.0.1:{asset_port}")],
            advertised_url: None,
        },
    );
    f.config.webrtc = Some(connect_server::canonical_webrtc::CanonicalWebRtcConfig {
        profile: connect_server::canonical_webrtc::CanonicalWebRtcProfile::OpusVp8,
        max_peers: 2,
        addressing: None,
    });
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    f.client.endpoint = f.server.address;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "stream.subscribe".into(),
        "connection.end".into(),
        "connection.replace".into(),
    ]);
    let configs = [&f.client.identity_id, &f.peer.identity_id]
        .into_iter()
        .enumerate()
        .map(|(i, id)| {
            super::super::super::super::super::canonical_native_connections::party_with_scope(
                &f,
                id,
                840 + i,
                vec!["audio".into(), "video".into()],
                scope.clone(),
            )
        })
        .collect::<Vec<_>>();
    let target = super::super::super::super::super::canonical_native_connections::party_with_scope(
        &f,
        &f.client.identity_id,
        842,
        vec!["audio".into(), "video".into()],
        scope.clone(),
    );
    let endpoint = browser_fixture::enroll(&f, &target, 843).await;
    let directory = f.temp.path().join("native-rtc-public-b");
    std::fs::create_dir(&directory).unwrap();
    let (binary, raw) = codec_inputs(&directory).await;
    let mut clients = Vec::new();
    let mut sessions = Vec::new();
    let mut encoders = Vec::new();
    let mut works = Vec::<Work>::new();
    let mut return_owner = None;
    let mut browser = None;
    let mut runner = None;
    let stop = CancellationToken::new();
    let mut progress = Vec::<SharedProgress>::new();
    let mut interrupt = None;
    let work=AssertUnwindSafe(async {
        neutralize_selected_mixed_chroma(&raw); // cold, before clients/encoder readiness/media clocks
        for config in &configs {clients.push(Client::connect_configured(configured(config.clone())).await.unwrap());}
        let conversation=clients[0].create_conversation(vec![configs[1].identity_id.parse().unwrap()],ConversationPolicy::Persistent,mutation("mixed-room")).await.unwrap().wait(options()).await.unwrap().value;
        let view=conversation.refresh(options()).await.unwrap();let remote=view.participants.iter().find(|p|p.identity_id.as_str()==configs[1].identity_id).unwrap().id.clone();
        let capabilities=json!({"audio":["opus"],"video":["vp8"]});
        let session=conversation.invite("mixed-session".parse().unwrap(),vec![remote.clone()],sdk::SessionMedium::VoiceVideo,"actual mixed native public B".into(),capabilities.clone(),mutation("mixed-invite")).await.unwrap().wait(options()).await.unwrap().value;
        sessions.push(session.clone());let other=clients[1].conversation_by_id(conversation.id().clone()).session_by_id(session.id().clone());
        let before=other.refresh(options()).await.unwrap();other.accept(capabilities.clone(),before.topology_revision,mutation("mixed-accept")).await.unwrap().wait(options()).await.unwrap();
        let mut connections=Vec::new();
        for (slot,index) in [0usize,3].into_iter().enumerate() {
            let s=clients[slot].conversation_by_id(conversation.id().clone()).session_by_id(session.id().clone());
            connections.push(s.offer_connection(format!("mixed-native-{index}").parse().unwrap(),native_publications(index),mutation(&format!("mixed-offer-{index}"))).await.unwrap().wait(options()).await.unwrap().value);
        }
        let mut originals = Vec::with_capacity(2);
        for(slot,source)in[3usize,0].into_iter().enumerate(){let c=&connections[slot];
            let signed = c.refresh(options()).await.unwrap();
            assert_eq!(&signed.id, c.id());
            let revision = signed.stream_revision.unwrap();
            originals.push(signed);
            c.subscribe(NonEmpty {first:StreamSelector::Stream(format!("representative-audio-{source}").parse().unwrap()),rest:vec![StreamSelector::Stream(format!("representative-video-{source}").parse().unwrap())]},revision,mutation(&format!("mixed-select-{slot}"))).await.unwrap().wait(options()).await.unwrap();}
        {
            // SAME original Clients/Shared workers/accepted peers: no new
            // connect/open/claim_native IO is performed for this second Session.
            let second=conversation.invite("mixed-pooled-session".parse().unwrap(),vec![remote],sdk::SessionMedium::VoiceVideo,"unrelated Session stays decoded during strict Native-to-RTC F".into(),capabilities.clone(),mutation("mixed-pooled-invite")).await.unwrap().wait(options()).await.unwrap().value;
            let remote=clients[1].conversation_by_id(conversation.id().clone()).session_by_id(second.id().clone());
            let view=remote.refresh(options()).await.unwrap();remote.accept(capabilities,view.topology_revision,mutation("mixed-pooled-accept")).await.unwrap().wait(options()).await.unwrap();
            for(slot,index)in[1usize,2].into_iter().enumerate(){
                let same_peer=clients[slot].conversation_by_id(conversation.id().clone()).session_by_id(second.id().clone());
                connections.push(same_peer.offer_connection(format!("mixed-pooled-native-{index}").parse().unwrap(),native_publications(index),mutation(&format!("mixed-pooled-offer-{index}"))).await.unwrap().wait(options()).await.unwrap().value);
            }
            for(slot,source)in[2usize,1].into_iter().enumerate(){let c=&connections[2+slot];let revision=c.refresh(options()).await.unwrap().stream_revision.unwrap();
                c.subscribe(NonEmpty {first:StreamSelector::Stream(format!("representative-audio-{source}").parse().unwrap()),rest:vec![StreamSelector::Stream(format!("representative-video-{source}").parse().unwrap())]},revision,mutation(&format!("mixed-pooled-select-{slot}"))).await.unwrap().wait(options()).await.unwrap();}
            sessions.push(second);
        }
        // All six are started by the exact existing readiness helper. The
        // four selected originals move immediately to registered source owners;
        // the two unused original encoders are joined as one owned group.
        encoder_ready::prepare(&binary,&raw,&mut encoders,Instant::now()+Duration::from_secs(8)).await.unwrap();
        let(owned,debug_port)=browser_fixture::browser(&root,&directory,&ca,engine).await;browser=Some(owned);
        retained_artifacts.browser_started_for(&mut browser.as_mut().unwrap().0,engine).await.expect("actual original browser PID/PGID captured while live");
        let return_endpoint = roundtrip.then(|| {
            // Return to the exact QUIC endpoint issued for the original Rust device.
            let original = &configs[0];
            let id = super::super::super::super::super::canonical_native_connections::endpoint_of(
                &f, &original.device_id,
            );
            let issued = f.server.store.endpoint_directory().unwrap().verified(&id)
                .expect("original enrolled Rust endpoint remains verified");
            assert_eq!(issued.device, original.device_id);
            assert_eq!(issued.identity, original.identity_id);
            assert_eq!(issued.transport, EndpointTransport::Quic);
            id
        });
        let held_boundaries = engine == "firefox" && !roundtrip && !hold_first_completion && held_track.is_none() && interrupt_overlap.is_none();
        let spec=json!({"interruptOverlap":interrupt_overlap,"loseTargetAfterPublication":lose_target,"receiverOverlap":receiver_overlap,"withholdPresented":withhold_presented,"revokePendingAck":revoke_pending_ack,"failTerminalWrite":fail_terminal_write,"holdDecoderTrack":held_track,"dropReceiverAck":drop_receiver_ack,"withholdReleases":withhold_releases,"dropFirstRelease":drop_first_release,"holdFirstCompletion":hold_first_completion,"holdHandoffBoundaries":held_boundaries,"returnEndpoint":return_endpoint,"format":"connect/native-rtc-public-b-target/1","root":root,"directory":directory,"assetPort":asset_port,"debugPort":debug_port,"browser":engine,"operationId":MIXED,"expectedAudioHz":330+3*110,"expectedVideoLuma":marker(3),"actor":browser_fixture::target_actor(&f,&target)});
        let input=directory.join("input.json");init::private_write(&input,&serde_json::to_vec(&spec).unwrap()).unwrap();drop(assets);
        let child=tokio::process::Command::new(std::env::var_os("CONNECT_GATE6_NODE").expect("designated Node")).arg(root.join("scripts/video/browser-native-public-b-target.mjs")).stdin(std::fs::File::open(input).unwrap()).stdout(Stdio::piped()).stderr(std::fs::File::create(directory.join("browser.log")).unwrap()).kill_on_drop(true).spawn().unwrap();runner=Some(child);
        read_browser_file(&directory,"browser-ready",runner.as_mut().unwrap(),Instant::now()+Duration::from_secs(12)).await;
        let began=Instant::now()+Duration::from_millis(100);let until=began+Duration::from_secs(35);
        let retirements=connections.iter().map(|c|Arc::new(RetirementWitness {database:f.config.database.clone(),source:c.id().as_str().into(),original:Mutex::new(None)})).collect::<Vec<_>>();
        let sources=vec![(0usize,3usize),(3,0),(1,2),(2,1)];
        for (slot, &(local, remote)) in sources.iter().enumerate() {
            require_native_pair(&connections[slot], local, remote);
        }
        let groups = [tokio::sync::watch::channel(()).0, tokio::sync::watch::channel(()).0];
        for i in 0..sources.len() {
            progress.push(Arc::new(Mutex::new(Progress {
                decoded: Some(groups[i/2].clone()), public:true, public_since:Some(began), ..Default::default()
            })));
        }
        let mut media=groups[0].subscribe();
        let mut pooled=groups[1].subscribe();
        // Remove in descending original-index order, only immediately before
        // registering its original source/codec owner. Every unused encoder
        // stays in the outer cleanup Vec if a later decoder/setup fails.
        let mut original_master = None;
        for index in (0..raw.len()).rev() {if let Some(slot)=sources.iter().position(|(source,_)|*source==index){
            let encoder=encoders.remove(index);let observed=progress[slot].clone();
            let(master,owners)=programme::source(index,encoder,observed.clone(),stop.clone(),began,until);works.extend(owners);
            if roundtrip && index == 0 { original_master = Some(master.clone()); }
            works.extend(spawn_publisher(&connections[slot],index,&master,observed.clone(),stop.clone(),retirements[slot].clone(),began,until));
            works.push(spawn_original_receiver(&connections[slot],index,sources[slot].1,&binary,observed,stop.clone(),retirements[slot].clone(),began,until));
        }}
        let unused=std::mem::take(&mut encoders);let unused=encoder_ready::close_all(unused).await;assert!(unused.into_iter().all(|v|matches!(v,Ok(true))));
        let media_deadline = began + Duration::from_secs(8);
        timeout_at(media_deadline,async {loop {if progress.iter().all(|p|{let p=p.lock().unwrap();p.frames>=5&&p.audio_samples>=4800}){break;}
            tokio::select! {event=media.changed()=>event.unwrap(),event=pooled.changed()=>event.unwrap()}}}).await.unwrap();
        let activation = if engine == "firefox" {
            Some(original_activation(&f, &session, &originals, media_deadline).await)
        } else {
            None
        };
        let old_before=progress[0].lock().unwrap().frames;let retained_before=progress[1].lock().unwrap().frames;
        let feedback_before=progress[1].lock().unwrap().publisher_feedback_used;
        let move_started=Instant::now();let cutoff=move_started+Duration::from_secs(8);
        let current = session.refresh(fresh_until(cutoff)).await.unwrap();
        let topology = current.topology_revision;
        if let Some(confirmed) = activation {
            assert_eq!(current.state, "active");
            assert_eq!(topology.get(), confirmed);
        }
        let pooled_original={
            assert_eq!(connections.len(),4);assert_eq!(sessions.len(),2);assert_eq!(clients.len(),2);
            let original=pooled_bindings(&connections[2..],sessions[1].id(),cutoff).await;
            let epochs=progress[2..].iter().map(|p|p.lock().unwrap().epoch.clone().expect("actual unrelated native source decoded before freeze")).collect();
            works.push(monitor_pooled_originals(progress[2..].to_vec(),epochs,stop.clone(),cutoff));original
        };
        if let Some(pilot)=&pilot {
            f.server.store.check_native_handoff_pilot_sql_tracing_for_test().unwrap();
            pilot.reset_after_calibration();
            mark("replace_submit");
        }
        let move_input=sdk::MoveInput {retain:connections[1].id().clone(),target:sdk::MoveTarget::Endpoint(endpoint.parse().unwrap()),expected_topology_revision:topology,
            video:Some(ReplacementVideo {publications:vec![ReplacementVideoStream {previous:"representative-video-0".into(),replacement:"mixed-target-video".into()}],receivers:vec![ReplacementVideoStream {previous:"representative-video-3".into(),replacement:"mixed-target-incoming".into()}]})};
        let operation=connections[0].replace_device(move_input.clone(),programme::mutation_at(MIXED,cutoff)).await
            .unwrap_or_else(|error| panic!("signed replacement submit failed kind={:?} certainty={:?} problem_code={:?}",
                error.kind, error.certainty, error.problem.as_ref().map(|problem|problem.code)));
        // Pass the same signed reference immediately. The actual SDP answer
        // signals allocation, without repeatedly asking for operation status.
        let snapshot=operation.status(fresh_until(cutoff)).await.unwrap();
        retain_original_allocation_status(1,&snapshot);
        let record=snapshot.record_id.expect("same original operation record");
        assert!(matches!(snapshot.state,OperationState::Accepted|OperationState::Preparing));
        let remaining=cutoff.checked_duration_since(Instant::now()).unwrap();let expires_at_ms=std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()+remaining.as_millis();
        publish_file(&directory,"original-root",&json!({"operation_id":MIXED,"source":connections[0].id(),"retained":connections[1].id(),"conversation_id":conversation.id(),"session_id":session.id(),"reference":operation.reference_json(),"expires_at_ms":u64::try_from(expires_at_ms).unwrap()}));
        let allocated=read_browser_file(&directory,"allocated",runner.as_mut().unwrap(),cutoff).await;
        let candidate=allocated["target"].as_str().unwrap().to_owned();
        let (reservation,attachment_generation,runtime)=movement::allocated(&f.config.database,connections[0].id().as_str(),
            connections[1].id().as_str(),&endpoint,record.as_str(),&candidate);
        // Two live endpoints precede the new attachment in this Session.
        // The public device lifetime advances from its own generation one.
        assert_eq!(attachment_generation, movement::ATTACHMENT_GENERATION);
        let generation = 2_u64;
        mark("replace_allocated");
        *retirements[0].original.lock().unwrap()=Some(RetiredMove {mixed_ledger:true,record:record.as_str().into(),
            reservation:reservation.clone(),candidate:candidate.clone(),runtime,generation,
            observed_commit:Arc::new(AtomicBool::new(false)),successor_playing:None});
        if held_boundaries {
            let pending=read_browser_file(&directory,"sdp-held",runner.as_mut().unwrap(),cutoff).await;
            assert_eq!(pending["target"],candidate);
            // Actual old and retained publishers/renderers must advance before
            // the candidate's original setRemoteDescription even starts.
            let observed=await_incumbent_playout(&progress[..2],cutoff,&directory,"sdp").await;
            assert!(!retirements[0].committed());
            publish_file(&directory,"sdp-held.ack",&json!({"operation_id":MIXED,"incumbent":observed[0],"retained_peer":observed[1],"commit_observed":false}));
        }
        if let Some(track) = held_track {
            let observed = read_browser_file(&directory, "private-decoder-held", runner.as_mut().unwrap(), cutoff).await;
            assert_eq!(observed["operation_id"], MIXED);
            assert_eq!(observed["target"], candidate);
            assert_eq!(observed["held"]["track"], track);
            assert_eq!(observed["held"]["frame_type"], if track == "video" { "key" } else { "audio" });
            assert!(observed["held"]["bytes"].as_u64().is_some_and(|bytes| bytes > 0));
            assert_eq!(observed["held_decoded"], 0);
            let (sibling, minimum) = if track == "video" { ("audio", 960) } else { ("video", 1) };
            assert_eq!(observed["sibling"], sibling);
            assert!(observed["sibling_decoded"].as_u64().is_some_and(|count| count >= minimum));
            for mid in ["sibling_mid", "held_mid"] {
                assert!(observed[mid].as_str().is_some_and(|id| !id.is_empty()));
            }
            assert_ne!(observed["sibling_mid"], observed["held_mid"]);
            let playout = await_incumbent_playout(&progress[..2], cutoff, &directory, "private-decoder-held").await;
            assert!(!retirements[0].committed(), "old Native retired while candidate decoder was held");
            let cuts = publications.for_record(record.as_str());
            assert_eq!(cuts, 0, "physical switch preceded two-track readiness");
            publish_file(&directory, "private-decoder-held.ack", &json!({"operation_id":MIXED,
                "incumbent":playout[0], "retained_peer":playout[1], "core_publications":cuts,"commit_observed":false}));
        }
        let before_ready=read_browser_file(&directory,"before-public-ready",runner.as_mut().unwrap(),cutoff).await;
        if let Some(track) = held_track {
            let proof = &before_ready["decoder_hold"];
            let withheld: Value = serde_json::from_slice(&std::fs::read(directory.join("private-decoder-held.json")).unwrap()).unwrap();
            assert_eq!(proof["record_id"], record.as_str());
            assert_eq!(proof["target"], candidate);
            assert_eq!(proof["released"], withheld["held"]);
            assert_eq!(proof["released"]["track"], track);
            assert!(proof["readiness"]["audio"]["decoded_samples"].as_u64().unwrap() >= 960);
            assert!(proof["readiness"]["video"]["decoded_frames"].as_u64().unwrap() > 0);
            let private_video = &proof["readiness"]["video"];
            assert!((1..=private_video["decoded_frames"].as_u64().unwrap()).contains(&private_video["painted_frames"].as_u64().unwrap()));
            assert_eq!(proof["readiness"]["target_generation"], generation);
            assert!(proof["ready_id"].is_string() && proof["challenge_id"].is_string());
        }
        assert_eq!(before_ready["target"],candidate);assert_eq!(before_ready["record_id"],record.as_str());
        let phase=&before_ready["phase"];
        assert_eq!(phase["phase"],"cut-bound-post-f");
        assert_eq!(phase["operation_record_id"],record.as_str());
        assert_eq!(phase["operation_id"],MIXED);
        assert_eq!(phase["reservation_id"],reservation);
        assert_eq!(phase["target_connection_id"],candidate);
        assert_eq!(phase["target_generation"],generation);
        assert_eq!(publications.for_record(record.as_str()),0);
        assert!(!retirements[0].committed());
        assert!(progress[1].lock().unwrap().publisher_feedback_used>feedback_before,"actual retained Native announced-epoch feedback reached original live encoder");
        assert!(progress[1].lock().unwrap().frames>retained_before,"actual Native OLD camera and retained native decoder advance through F/warm");
        assert!(progress[0].lock().unwrap().frames>=old_before);assert!(progress[0].lock().unwrap().audio_samples>=4800);
        {
            // The real production phase exists and signed B Ready remains
            // unsent. Fresh unrelated Native IO must not invalidate SAME F.
            await_pooled_advancement(&progress[2..],cutoff).await;
            assert_eq!(pooled_bindings(&connections[2..],sessions[1].id(),cutoff).await,pooled_original);
        }
        let seal_probe = (boundary == Boundary::UnpublishedSeal).then(|| {
            f.server.service.arm_original_video_seal_writer_for_test(MIXED).unwrap()
        });
        let paused_projection = hold_first_completion.then(|| {
            assert_eq!(before_ready["private_preview"]["public_draws"], 0);
            assert_eq!(before_ready["private_preview"]["public_audio_samples"], 0);
            assert!(before_ready["native"]["callbacks"].as_u64().unwrap() > 0);
            // This is the actual Session-owner worker after the Core move,
            // before public projection dispatches the first terminal append.
            f.server.service.pause_canonical_replacement_projection_for_test(record.as_str()).unwrap()
        });
        if held_boundaries || hold_first_completion || interrupt_overlap.is_some() {
            // This is the final pre-commit boundary. The original signed Ready
            // has not left the browser, although the private B already decoded.
            let advanced=await_incumbent_playout(&progress[..2],cutoff,&directory,"before-public-ready").await;
            assert!(!retirements[0].committed());
            publish_file(&directory,"before-public-ready.ack",&json!({"operation_id":MIXED,
                "incumbent":advanced[0],"retained_peer":advanced[1],"commit_observed":false}));
        } else {
            publish_file(&directory,"before-public-ready.ack",&json!({"operation_id":MIXED}));
        }
        if let Some(probe) = seal_probe {
            timeout_at(cutoff, probe.deferred()).await.expect("actual original seal must return a restored unpublished deferral");
            assert!(!retirements[0].committed());
            let advanced = await_incumbent_playout(&progress[..2], cutoff, &directory, "unpublished-seal-writer").await;
            assert!(!retirements[0].committed());
            timeout_at(cutoff, probe.release_and_verify()).await.expect("same original writer release").unwrap();
            publish_file(&directory, "restored-seal-writer", &json!({"operation_id": MIXED,
                "record_id": record.as_str(), "incumbent": advanced[0], "retained_peer": advanced[1],
                "restored_original_deferral": true, "commit_during_hold": false}));
        }
        if held_boundaries {
            let pending=read_browser_file(&directory,"ready-reply-held",runner.as_mut().unwrap(),cutoff).await;
            assert_eq!(pending["target"],candidate);
            assert_eq!(pending["record_id"],record.as_str());
            let status=operation.status(fresh_until(cutoff)).await.unwrap();
            assert_eq!(status.record_id.as_ref().unwrap(),&record);
            let (frames,samples)={let p=progress[0].lock().unwrap();(p.frames,p.audio_samples)};
            let old_advanced=if status.state==OperationState::Completed {false} else {
                tokio::select! {
                    signal = operation.wait(fresh_until(cutoff)) => {
                        assert_eq!(signal.unwrap().value.connection.id().as_str(),candidate);
                        false
                    },
                    _ = async {loop {
                        {let p=progress[0].lock().unwrap();if p.frames>=frames+2 && p.audio_samples>=samples+960{break;}}
                        media.changed().await.unwrap();
                    }} => true,
                }
            };
            assert!(old_advanced || retirements[0].committed(),"old output only retires at the same committed root");
            let after={let p=progress[0].lock().unwrap();(p.frames,p.audio_samples)};
            publish_file(&directory,"ready-reply-held.ack",&json!({"operation_id":MIXED,
                "current_state":status.state.as_str(),"old_advanced_before_commit":old_advanced,"commit_observed":retirements[0].committed(),
                "decoded_incumbent_frames":after.0 as i64-frames as i64,
                // The decoder sample count can step back across a reset; report it signed, never wrap.
                "decoded_incumbent_audio_samples":after.1 as i64-samples as i64}));
        }
        let mut revoked_observer: Option<Box<dyn Fn() -> Value + Send + Sync>> = None;
        let held_release = if let Some(release) = &paused_projection {
            timeout_at(cutoff, release.entered()).await.expect("actual original physical Core cut reached the signed receiver release boundary");
            let mut dispatch=(drop_receiver_ack || revoke_pending_ack).then(|| f.server.service
                .session_publication_receipt_observer_for_test(record.as_str(),MIXED).unwrap());
            let scope = [connect_store::AuthorityScope::conversation(
                conversation.id().as_str(), connect_store::AuthorityMode::Write,
            ).unwrap()];
            // The original no-loss control also excludes the Conversation Writer.
            // CO-R046 directly excludes the terminal SQLite write in its loss cases.
            let writer = if drop_first_release || drop_receiver_ack || revoke_pending_ack { None } else {
                let store = f.server.store.clone();
                let wait = connect_store::AuthorityWait::new(cutoff.saturating_duration_since(Instant::now()));
                Some(tokio::task::spawn_blocking(move ||store.acquire_authority(&scope,&wait)).await.unwrap()
                    .expect("own the matching real Conversation Writer before the original cutoff"))
            };
            let sql = rusqlite::Connection::open(&f.config.database).unwrap();
            sql.busy_timeout(cutoff.saturating_duration_since(Instant::now())).unwrap();
            sql.execute_batch("BEGIN IMMEDIATE").expect("actual SQLite write exclusion after physical cut");
            let witness = AssertUnwindSafe(async {
                require_first_completion_unwritten(&sql, record.as_str(), &candidate);
                publish_file(&directory,"first-completion-held",&json!({"operation_id":MIXED,"record_id":record.as_str(),"target":candidate}));
                let released_at_ms = wall_millis();
                release.release();
                timeout_at(cutoff, release.left()).await.expect("same signed target release left its pre-enqueue observation boundary");
                let dropped = if drop_first_release {
                    let proof = read_browser_file(&directory,"first-release-dropped",runner.as_mut().unwrap(),cutoff).await;
                    assert_eq!(proof["operation_id"], MIXED);
                    assert_eq!(proof["record_id"], record.as_str());
                    assert_eq!(proof["target"], candidate);
                    assert_eq!(proof["public_draws"], 0);
                    assert!(proof["envelope_id"].as_str().is_some_and(|s| !s.is_empty()));
                    require_first_completion_unwritten(&sql, record.as_str(), &candidate);
                    eprintln!("CO-R046 dropped first verified connection.ready before SDK delivery under terminal SQL exclusion");
                    Some(proof)
                } else { None };
                if withhold_releases {
                    let proof = read_browser_file(&directory,"withheld-releases",runner.as_mut().unwrap(),cutoff).await;
                    let first=dropped.as_ref().unwrap();
                    assert_eq!(proof["target"],candidate);
                    assert_eq!(proof["first_id"],first["envelope_id"]);
                    assert!(proof["retry_id"].as_str().is_some_and(|s|!s.is_empty()));
                    assert_ne!(proof["retry_id"],proof["first_id"]);
                    assert_eq!(proof["public_draws"],0);
                    assert_eq!(proof["public_audio_samples"],0);
                    assert!(proof["private_decoded_frames"].as_u64().unwrap()>0);
                    await_pooled_advancement(&progress[2..],cutoff).await;
                    require_first_completion_unwritten(&sql,record.as_str(),&candidate);
                    eprintln!("CO-R046 withheld every signed notice under terminal SQL exclusion: zero public video draws and zero public audio samples");
                    return first["signed_receiver_video_release"].clone();
                }
                let lost_ack = if drop_receiver_ack {
                    let first = read_browser_file(&directory,"first-receiver-ack-dropped",runner.as_mut().unwrap(),cutoff).await;
                    assert_eq!(first["operation_id"], MIXED);
                    assert_eq!(first["target"], candidate);
                    assert_eq!(first["family"], "handoff.received");
                    assert_eq!(first["binding"]["profile"], "connect/publication-receipt/1");
                    assert_eq!(publications.for_record(record.as_str()), 1, "original physical cut precedes dropped acknowledgment");
                    let flowing = read_browser_file(&directory,"media-with-receiver-ack-lost",runner.as_mut().unwrap(),cutoff).await;
                    assert_eq!(flowing["target"],candidate);
                    assert_eq!(flowing["record_id"],record.as_str());
                    assert_eq!(flowing["publications"],1);
                    assert!(flowing["frames"].as_u64().unwrap() >= 5);
                    assert!(flowing["audio_samples"].as_u64().unwrap() >= 4800);
                    assert_eq!(flowing["source_hz"],660);
                    let pending = dispatch.as_ref().unwrap()();
                    assert_eq!(pending["acknowledged"],false);
                    assert!(pending["receipt_id"].is_null() && pending["reply_to"].is_null());
                    assert!(pending["attempts"].as_u64().is_some_and(|attempts| (1..=6).contains(&attempts)));
                    require_first_completion_unwritten(&sql, record.as_str(), &candidate);
                    publish_file(&directory,"first-receiver-ack-dropped.ack",&json!({"operation_id":MIXED,"server":pending}));
                    Some(first)
                } else { None };
                let rendered = read_browser_file(&directory,"public-rendered-before-terminal",runner.as_mut().unwrap(),cutoff).await;
                assert_eq!(rendered["target"],candidate);
                assert_eq!(rendered["record_id"],record.as_str());
                assert_eq!(rendered["source"],connections[0].id().as_str());
                assert_eq!(rendered["operation_wait_pending"],true);
                assert_eq!(rendered["preparation_completion_pending"],true);
                assert_eq!(rendered["private_preview_was_public"],false);
                assert!(rendered["video_frames"].as_u64().unwrap()>=5);
                assert!(rendered["audio_samples"].as_u64().unwrap()>=4800);
                assert_eq!(rendered["public_destination"]["source_hz"], 660);
                if count_original_switch {
                    assert!(retirements[0].observe_public_successor(&rendered, publications.for_record(record.as_str())));
                }
                if revoke_pending_ack {
                    assert_eq!(publications.for_record(record.as_str()), 1);
                    let observer = dispatch.take().unwrap();
                    let pending = revoked_receipt::pending(observer.as_ref());
                    revoked_receipt::held(&directory, &rendered, &pending, record.as_str(), &candidate);
                    revoked_observer = Some(observer);
                }
                if let Some(first) = lost_ack {
                    let recovery = &rendered["receiver_ack_recovery"];
                    assert_eq!(recovery["binding"], first["binding"]);
                    assert_eq!(recovery["first_ack"], first["acknowledgment"]);
                    assert_eq!(recovery["first_notice"], first["notice"]);
                    assert_ne!(recovery["retry_ack"], recovery["first_ack"]);
                    assert_ne!(recovery["retry_notice"], recovery["first_notice"]);
                    assert_eq!(recovery["discarded_receipts"], 1);
                    assert_eq!(recovery["publications"], 1, "SDK selected the public output exactly once");
                    // Firefox sent the follow-up signed status on this same
                    // WSS after forwarding the retransmission.
                    let accepted = dispatch.as_ref().unwrap()();
                    assert_eq!(accepted["acknowledged"],true);
                    assert_eq!(accepted["receipt_id"], recovery["retry_ack"]);
                    assert_eq!(accepted["reply_to"], recovery["retry_notice"]);
                    assert!(accepted["attempts"].as_u64().is_some_and(|attempts| (2..=6).contains(&attempts)));
                    for key in ["operation_id", "effect_id", "publication_id", "notice_id", "target_connection_id",
                        "target_generation", "owner_incarnation", "track_set_sha256"] {
                        assert_eq!(accepted["notice"][key], recovery["binding"][key], "same {key} at the receiver and server");
                    }
                    assert_eq!(publications.for_record(record.as_str()), 1);
                    publish_file(&directory,"accepted-receiver-ack",&json!({"operation_id":MIXED,"record_id":record.as_str(),
                        "server":accepted,"core_publications":1,"while_sql_held":true}));
                }
                if let Some(dropped) = dropped {
                    assert_eq!(dropped["signed_receiver_video_release"], rendered["signed_receiver_video_release"]);
                    assert_eq!(dropped["envelope_id"], rendered["release_recovery"]["dropped_id"]);
                    assert!(rendered["release_recovery"]["delivered_id"].as_str().is_some_and(|s| !s.is_empty()));
                    assert_ne!(dropped["envelope_id"], rendered["release_recovery"]["delivered_id"], "retransmission has a fresh signed envelope identity");
                    assert_eq!(rendered["release_recovery"]["publications"], 1);
                    eprintln!("CO-R046 recovered original signed release under terminal SQL exclusion: {} changing-source video frames, {} decoded audio samples, {} Hz",rendered["video_frames"],rendered["audio_samples"],rendered["public_destination"]["source_hz"]);
                }
                let (old_video, old_audio) = {
                    let old = progress[0].lock().unwrap();
                    (old.last_video.unwrap(), old.last_audio.unwrap())
                };
                let observed_at = Instant::now();
                let observed_wall = wall_millis();
                let mut gaps = Vec::new();
                for (medium, old, field) in [("video",old_video,"first_video_ms"),("audio",old_audio,"first_audio_ms")] {
                    let first = rendered[field].as_f64().unwrap();
                    assert!(first >= released_at_ms && first <= observed_wall, "{medium} became public only after the held signed release: {first} not in {released_at_ms}..={observed_wall}");
                    let old_wall = observed_wall - observed_at.saturating_duration_since(old).as_secs_f64() * 1000.0;
                    let gap = first - old_wall;
                    assert!(gap <= 1000.0,"actual OLD to Firefox {medium} playout gap {gap:.3}ms exceeds the existing 1s live fixture limit");
                    gaps.push(json!({"medium":medium,"last_old_ms":old_wall,"first_public_ms":first,"gap_ms":gap}));
                }
                publish_file(&directory,"first-public-continuity",&json!({"operation_id":MIXED,"record_id":record.as_str(),"released_under_sql_ms":released_at_ms,"gaps":gaps}));
                await_pooled_advancement(&progress[2..],cutoff).await;
                require_first_completion_unwritten(&sql, record.as_str(), &candidate);
                assert!(!retirements[0].committed(),"original durable retirement still unwritten during visible successor A/V");
                rendered["signed_receiver_video_release"].clone()
            }).catch_unwind().await;
            // Install the fault while the original writer is still held.
            // The fixture and commit owner never race for a second lock.
            let fault = if fail_terminal_write && witness.is_ok() {
                Some(postcut_terminal_write::AbortOriginalCompletion::install(sql, record.as_str(), &candidate))
            } else {
                sql.execute_batch("ROLLBACK").unwrap();
                None
            };
            drop(writer);
            release.release();
            let witnessed_release = witness.unwrap_or_else(|error| std::panic::resume_unwind(error));
            if withhold_releases {
                publish_file(&directory,"release-withholding-ended",&json!({"operation_id":MIXED}));
                let open = read_browser_file(&directory,"release-withholding-ended.ack",runner.as_mut().unwrap(),cutoff).await;
                assert_eq!(open["operation_id"],MIXED);
            }
            if let Some(fault) = fault {
                fault.require_original(&failed_appends, cutoff).await;
                let parked = operation.status(fresh_until(cutoff)).await.unwrap();
                assert_eq!(parked.record_id.as_ref(), Some(&record));
                let failed = fault.failed_projection(record.as_str(), &candidate, parked.state);
                assert_eq!(publications.for_record(record.as_str()), 1);
                publish_file(&directory,"public-rendered-before-terminal.ack",&json!({"operation_id":MIXED,
                    "failed_record":record.as_str(),"sqlite_extended_code":rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER}));
                let before = clone_progress(&progress[2..]);
                let (_, media) = tokio::join!(
                    await_pooled_advancement(&progress[2..],cutoff),
                    read_browser_file(&directory,"terminal-write-media",runner.as_mut().unwrap(),cutoff)
                );
                assert_eq!(media["record_id"], record.as_str());
                assert_eq!(media["target"], candidate);
                assert_eq!(media["source"], connections[0].id().as_str());
                assert_eq!(media["source_hz"], 660);
                assert_eq!(media["video_identity_luma"], marker(3));
                assert!(media["changing_video_frames"].as_u64().unwrap() >= 2);
                assert!(media["decoded_audio_samples"].as_u64().unwrap() >= 2880);
                let old_medium = retirements[0].require_old_read_deadline(cutoff).await;
                assert!(matches!(old_medium,"audio"|"video"));
                let still_pending = operation.status(fresh_until(cutoff)).await.unwrap();
                assert_eq!(still_pending.record_id.as_ref(), Some(&record));
                assert_eq!(still_pending.revision, parked.revision);
                assert_eq!(fault.failed_projection(record.as_str(), &candidate, still_pending.state), failed);
                assert_eq!(publications.for_record(record.as_str()), 1);
                publish_file(&directory,"terminal-write-failed",&json!({"operation_id":MIXED,
                    "original":failed,"sqlite_extended_code":rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER,
                    "core_publications":1,"firefox_output":media,
                    "old_read":{"source":connections[0].id().as_str(),"medium":old_medium,"kind":"Deadline",
                        "certainty":"ReadOnly","successor_already_playing":true,"still_pending_at_observation":true},
                    "unrelated_native_progress":progress_deltas(&before,&clone_progress(&progress[2..]))}));
                fault.restore();
                // A read cannot retry a failed write. Replay this exact signed
                // command to wake only the original pending settlement.
                let resumed = connections[0].replace_device(move_input, programme::mutation_at(MIXED,cutoff)).await.unwrap();
                assert_eq!(resumed.reference_json(), operation.reference_json());
                publish_file(&directory,"terminal-write-media.ack",&json!({"operation_id":MIXED}));
            } else {
                publish_file(&directory,"public-rendered-before-terminal.ack",&json!({"operation_id":MIXED}));
            }
            Some(witnessed_release)
        } else { None };
        let completed=operation.wait(fresh_until(cutoff)).await.unwrap();mark("replace_completed");assert_eq!(completed.value.connection.id().as_str(),candidate);assert!(retirements[0].committed());
        if let Some(expected) = interrupt_overlap {
            // Both Sessions have made forward progress right up to this
            // physical switch. Withhold the genuine signed presentation, then
            // stop the shared publishers before withdrawing their credential.
            let held=read_browser_file(&directory,"drain-held",runner.as_mut().unwrap(),cutoff).await;
            assert_eq!(held["target"],candidate);
            assert_eq!(held["record_id"],record.as_str());
            assert_eq!(held["source"],connections[0].id().as_str());
            assert_eq!(held["publication_id"],held["presented"]["publication_id"]);
            assert_eq!(held["presented"]["target_generation"],generation);
            assert_eq!(held["presented"]["target_connection_id"],candidate);
            assert_eq!(held["presented"]["presented_track_ids"].as_array().unwrap().len(),1);
            assert_eq!(publications.for_record(record.as_str()),1);
            assert!(drains.ends().is_empty(),"a drain must still be active at the interruption");
            interrupt=Some((expected,held,cutoff));
            return;
        }
        if engine == "firefox" {
            assert_eq!(connections[0].refresh(fresh_until(cutoff)).await.unwrap().state,"retired");
            let stale = connections[0].stream_by_id("representative-video-3".parse().unwrap()).request_keyframe(fresh_until(cutoff)).await;
            assert!(matches!(stale, Err(ref e) if retirements[0].ended_stream_refusal(e,sdk::Certainty::NotSubmitted)
                || (e.kind==sdk::ErrorKind::Cancelled && e.certainty==sdk::Certainty::NotSubmitted
                    && e.operation.is_none() && retirements[0].committed())),
                "retired native decoder must never submit feedback against the replacement lease: {stale:?}");
            publish_file(&directory,"retired-native-fence",&json!({"operation_id":MIXED,"old":connections[0].id(),
                "candidate":candidate,"current":connections[1].id(),"old_feedback_refused":true}));
        }
        let retained_at_commit={let p=progress[1].lock().unwrap();(p.frames,p.audio_samples)};
        let rendered=read_browser_file(&directory,"public-rendered",runner.as_mut().unwrap(),cutoff).await;
        assert_eq!(rendered["target"],candidate);assert_eq!(rendered["same_warmed_element"],true);assert!(rendered["public_draws"].as_u64().unwrap()>=5&&rendered["video_frames"].as_u64().unwrap()>=5&&rendered["audio_samples"].as_u64().unwrap()>=4800);
        if held_boundaries {
            assert_eq!(rendered["isolation"]["sdp"]["target"],candidate);
            assert!(rendered["isolation"]["ready"]["received_audio_packets"].as_u64().unwrap()>0);
            assert!(rendered["isolation"]["ready"]["audio_energy"].as_f64().unwrap()>0.0);
            for stage in ["ready","renderer"] {
                assert!(rendered["isolation"][stage]["decoded_frames"].as_u64().unwrap()>=2);
                assert!(rendered["isolation"][stage]["audio_samples"].as_u64().unwrap()>=960);
            }
        }
        assert!(rendered["changing_video_frames"].as_u64().unwrap()>=3,"actual original Native source texture must change on adopted B");
        assert_eq!(rendered["audio_identity_hz"],330+3*110);
        assert_eq!(rendered["video_identity_luma"],marker(3));
        timeout_at(cutoff,async {loop {let advanced={let p=progress[1].lock().unwrap();p.frames>=retained_at_commit.0+3&&p.audio_samples>=retained_at_commit.1+2880};if advanced{break;}media.changed().await.unwrap();}}).await.expect("same retained Native decoder receives actual newly published RTC camera/audio");
        assert_eq!(clients[0].conversation_by_id(conversation.id().clone()).refresh(fresh_until(cutoff)).await.unwrap().id,conversation.id().clone());
        let auth=f.server.store.authenticate(&configs[0].credential).unwrap().credential_id;
        let actual=f.server.service.replace_operation_for_test(&auth, OperationAction::Get{operation_id:MIXED.into()}).await.unwrap().unwrap();
        assert_eq!(actual.state,OperationState::Completed);
        assert_eq!(actual.record_id,record.as_str());
        let db=rusqlite::Connection::open_with_flags(&f.config.database,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let receipt=movement::finished(&db, connections[0].id().as_str(),
            retirements[0].original.lock().unwrap().as_ref().unwrap()).unwrap();
        let activated=&receipt["webrtc_public_video_phase"];
        assert_eq!(actual.result.as_ref().unwrap()["webrtc_public_video_phase"],*activated);
        for field in ["source_cut_id","binding","public_readiness"] {
            assert_eq!(activated[field],phase[field],"same pre-Ready and activated {field}");
        }
        if receiver_overlap {
            const PROFILES: [&str; 2] = ["connect/publication-receipt/1", "connect/receiver-overlap/2"];
            let wire = &rendered["receiver_overlap"];
            assert_eq!(wire["offered"], json!(PROFILES), "target offered receiver overlap with receipts");
            assert_eq!(wire["selected"], json!(PROFILES), "server selected receiver overlap on the same WSS");
            let published = wire["published"].as_array().unwrap();
            let presented = wire["presented"].as_array().unwrap();
            assert!(!published.is_empty(), "actual publication notice reached the target");
            assert_eq!(presented.len(), 1, "exactly one signed takeover per publication");
            let takeover = &presented[0];
            assert_eq!(takeover["withheld"], withhold_presented);
            assert_eq!(takeover["payload"]["publication_id"], published[0]["publication_id"]);
            assert_eq!(takeover["payload"]["presented_track_ids"].as_array().unwrap().len(), 1);
            assert!(takeover["at"].as_f64().unwrap() >= published[0]["at"].as_f64().unwrap(),
                "takeover follows the actual publication");
            timeout_at(cutoff,drains.ended()).await.expect("Core reported the old receive-only drain end");
            let ends=drains.ends();
            assert_eq!(ends.len(), 1, "one drain per original publication: {ends:?}");
            let end = &ends[0];
            let held = end["held_ms"].as_u64().unwrap();
            assert_eq!(end["limit_ms"], 500);
            if withhold_presented {
                assert_eq!(end["end"], "Expired", "{end}");
                assert!((495..=750).contains(&held), "fixed 500 ms deadline from publication, held {held} ms");
            } else {
                assert_eq!(end["end"], "Takeover", "{end}");
                assert!(held < 500, "takeover ends the drain before the deadline, held {held} ms");
            }
            assert_eq!(publications.for_record(record.as_str()), 1);
            publish_file(&directory, "receiver-overlap-drain", &json!({"operation_id":MIXED,"record_id":record.as_str(),
                "target":candidate,"withheld_takeover":withhold_presented,"core_drain":end,
                "takeover":takeover,"publications":published,"core_publications":1}));
        }
        if fail_terminal_write {
            assert_eq!(completed.snapshot.record_id.as_ref(), Some(&record));
            let reconciled = postcut_terminal_write::projection(&db, record.as_str(), &candidate, completed.snapshot.state);
            assert_eq!(reconciled["state"],"completed");
            assert_eq!(reconciled["activated"],1);
            let failed: Value = serde_json::from_slice(&std::fs::read(directory.join("terminal-write-failed.json")).unwrap()).unwrap();
            assert_eq!(reconciled["confirmed"],1);
            for field in ["original_seq","attempt_seq","effect_id","record_id","target"] {
                assert_eq!(reconciled[field], failed["original"][field], "same original {field}");
            }
            assert_eq!(reconciled["journal_revision"], failed["original"]["journal_revision"].as_u64().unwrap()+1);
            assert_eq!(publications.for_record(record.as_str()),1);
            publish_file(&directory,"terminal-write-reconciled",&json!({"operation_id":MIXED,"original":reconciled,
                "core_publications":1,"signed_wait_target":completed.value.connection.id().as_str()}));
        }
        if drop_first_release || drop_receiver_ack || revoke_pending_ack {
            let counts = movement::cut(&db,record.as_str(),&candidate,true);
            let effect = publications.attempt(record.as_str());
            if let Some(observer) = revoked_observer.as_ref() {
                assert_eq!(revoked_receipt::pending(observer.as_ref())["notice"]["effect_id"], effect);
                assert_eq!(publications.for_record(record.as_str()), 1);
            }
            if drop_receiver_ack {
                let core_publications = publications.for_record(record.as_str());
                assert_eq!(core_publications, 1, "count directly at the Core successful publication result");
                let accepted = std::fs::read(directory.join("accepted-receiver-ack.json")).unwrap();
                let accepted: Value = serde_json::from_slice(&accepted).unwrap();
                assert_eq!(accepted["server"]["notice"]["effect_id"],effect,"same durable original commit effect");
                publish_file(&directory,"receiver-ack-original-commit",&json!({"operation_id":MIXED,"record_id":record.as_str(),
                    "target":candidate,"core_publications":core_publications,"commit_effects":counts["attempts"],"journal_effect":counts["effect"],
                    "attempts":counts["attempts"],"confirmed":counts["confirmed"],"activated":counts["activated"]}));
            }
        }
        drop(db);
        let mut stored_phase=activated.clone();
        // The transaction stores the release under the phase. OperationUpdated
        // exposes those same complete objects as adjacent signed properties.
        let stored_release=stored_phase.as_object_mut().unwrap().remove("receiver_video_release")
            .expect("Activated durable phase contains the exact public receiver release");
        assert_eq!(rendered["activated"],stored_phase,"every signed Activated field matches its persisted original");
        assert_eq!(rendered["signed_receiver_video_release"],stored_release,"every signed receiver release field matches its persisted original");
        if let Some(release) = held_release {
            assert_eq!(release, stored_release, "the signed release used under the actual Writer is the first durable release");
        }
        {
            await_pooled_advancement(&progress[2..],cutoff).await;
            assert_eq!(pooled_bindings(&connections[2..],sessions[1].id(),cutoff).await,pooled_original);
            assert_eq!(clients[0].conversation_by_id(conversation.id().clone()).session_by_id(sessions[1].id().clone()).refresh(fresh_until(cutoff)).await.unwrap().id,sessions[1].id().clone());
        }
        let retained_before_revoke = if revoke_pending_ack {
            Some(connections[1].refresh(fresh_until(cutoff)).await.unwrap())
        } else { None };
        let revocation_started_ms = if hold_first_completion {
            if let Some(observer) = revoked_observer.as_ref() { revoked_receipt::pending(observer.as_ref()); }
            let started = wall_millis();
            let store = f.server.store.clone();
            let admin = f.admin.clone();
            let key = target.credential.clone();
            let mut revoke = tokio::task::spawn_blocking(move || {
                let administrator = store.authenticate(&admin).unwrap();
                let actor = store.authenticate(&key).unwrap();
                store.revoke(&administrator, &actor.credential_id).unwrap();
                assert_eq!(store.authenticate(&key).unwrap_err().code, "unauthorized");
            });
            match timeout_at(cutoff, &mut revoke).await {
                Ok(joined) => joined.unwrap(),
                Err(error) => {
                    revoke.await.unwrap();
                    panic!("actual successor credential revocation exceeded the original cutoff: {error}");
                }
            }
            Some(started)
        } else { None };
        let revocation_committed_ms = revocation_started_ms.map(|_|wall_millis());
        let loss = if lose_target {
            Some(target_loss::Departure::arm(&conversation, &completed.value.connection, &connections[0], generation, cutoff).await)
        } else { None };
        publish_file(&directory,"public-rendered.ack",&json!({"operation_id":MIXED,"revocation_started_ms":revocation_started_ms,"revocation_committed_ms":revocation_committed_ms}));
        if let Some(loss) = loss {
            // CO-R047 after the cut: the published target disappears without
            // connection.end. The original stays published once; the retired
            // source is never restored; the retained and unrelated peers continue.
            let after = Instant::now() + Duration::from_secs(12);
            let lost = read_browser_file(&directory, "target-lost", runner.as_mut().unwrap(), after).await;
            assert_eq!(lost["target"], candidate);
            assert_eq!(lost["rtc_state"], "closed");
            assert_eq!(lost["operation_id"], MIXED);
            assert_eq!(lost["record_id"], record.as_str());
            assert!(lost["sockets"].as_u64().is_some_and(|n| n > 0));
            assert!(lost["socket_states"].as_array().unwrap().iter().all(|s| s == 2 || s == 3));
            let lost_at = Instant::now();
            let departure = loss.disconnected(after).await;
            let target = target_loss::read(&f, &completed.value.connection, after).await;
            assert_eq!(target.id.as_str(), candidate);
            // Retirement ends the lifetime at a generation no live device had.
            assert_eq!(target.generation, generation + 1);
            assert_eq!(target.replaces.as_ref(), Some(connections[0].id()));
            let target_state = target.state;
            let observed_ms = lost_at.elapsed().as_millis() as u64;
            assert_eq!(target_state, "retired", "the lost device has no surviving route");
            let source_state = target_loss::read(&f, &connections[0], after).await.state;
            assert_eq!(source_state, "retired", "a lost successor never restores the retired source");
            let retained_state = target_loss::read(&f, &connections[1], after).await.state;
            assert_eq!(retained_state, "ready", "the other participant remains attached");
            assert_eq!(publications.for_record(record.as_str()), 1, "no second switch after the loss");
            await_pooled_advancement(&progress[2..], after).await;
            assert_eq!(pooled_bindings(&connections[2..], sessions[1].id(), after).await, pooled_original);
            let settled = operation.status(fresh_until(after)).await.unwrap();
            assert_eq!(settled.state, OperationState::Completed, "the published original stays Completed");
            assert_eq!(settled.record_id.as_ref(), Some(&record));
            assert_eq!(settled.revision, completed.snapshot.revision);
            let db = rusqlite::Connection::open_with_flags(&f.config.database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            let historical = movement::finished(&db, connections[0].id().as_str(),
                retirements[0].original.lock().unwrap().as_ref().unwrap()).unwrap();
            assert_eq!(historical, receipt, "the same terminal movement survives the target's loss");
            let cut = movement::cut(&db, record.as_str(), &candidate, true);
            assert_eq!(publications.for_record(record.as_str()), 1);
            publish_file(&directory, "target-lost.ack", &json!({"operation_id":MIXED,"record_id":record.as_str(),"target":candidate,
                "target_state":target_state,"observed_after_ms":observed_ms,"source_state":source_state,"retained_state":retained_state,
                "core_publications":1,"operation_state":settled.state.as_str(),"browser":lost,
                "departure_event":departure,"journal_cut":cut}));
        }
        if hold_first_completion {
            let revoked = read_browser_file(&directory,"exact-revocation",runner.as_mut().unwrap(),cutoff).await;
            assert_eq!(revoked["target"],candidate);
            assert_eq!(revoked["record_id"],record.as_str());
            assert_eq!(revoked["rtc_state"],"closed");
            assert_eq!(revoked["capture_closed"],true);
            assert_eq!(revoked["renderer_closed"],true);
            let peers_before = revoke_pending_ack.then(||clone_progress(&progress[2..]));
            await_pooled_advancement(&progress[2..],cutoff).await;
            assert_eq!(pooled_bindings(&connections[2..],sessions[1].id(),cutoff).await,pooled_original);
            let peers_after = peers_before.as_ref().map(|before|progress_deltas(before, &clone_progress(&progress[2..])));
            publish_file(&directory,"exact-revocation.ack",&json!({"operation_id":MIXED}));
            if let Some(observer) = revoked_observer.as_ref() {
                let quiet = read_browser_file(&directory,"revoked-output-quiet",runner.as_mut().unwrap(),cutoff).await;
                let pending = revoked_receipt::pending(observer.as_ref());
                assert_eq!(quiet["before"], revoked["output_at_close"]);
                assert_eq!(publications.for_record(record.as_str()),1);
                let retained = connections[1].refresh(fresh_until(cutoff)).await.unwrap();
                let original = retained_before_revoke.as_ref().unwrap();
                assert_eq!(retained.id, original.id);
                assert_eq!(retained.generation, original.generation);
                assert_eq!(retained.state, original.state);
                assert_eq!(retained.session_id, *session.id());
                revoked_receipt::result(&directory, record.as_str(), &candidate, peers_after.as_ref().unwrap(),
                    &revoked["receipt"], &quiet, &pending, connections[1].id().as_str(),
                    revocation_started_ms.unwrap(), revocation_committed_ms.unwrap());
            }
        }
        if let Some(endpoint) = return_endpoint {
            return_to_native::run(
                &f, &directory, runner.as_mut().unwrap(), &configs[0], &endpoint,
                conversation.id().as_str(), session.id().as_str(), &candidate, connections[1].id().as_str(),
                &binary, original_master.as_ref().unwrap(), &mut return_owner, &mut works, &progress,
                stop.clone(), began, until,
            ).await;
        }
    }).catch_unwind().await;
    // Every original owner is attempted/joined before any final oracle escapes.
    stop.cancel();
    let mut cleanup = Vec::new();
    let mut original_server = Some(f.server);
    let mut early_shutdown = None;
    if let Some((expected, held, cutoff)) = &interrupt {
        // The source credential is shared with the pooled control, and server
        // shutdown affects every Session. Neither is an ordinary Session End.
        if *expected == "Shutdown" {
            let server = original_server.take().unwrap();
            early_shutdown = Some(tokio::spawn(server.shutdown()));
        } else {
            let store = original_server.as_ref().unwrap().store.clone();
            let key = configs[0].credential.clone();
            let admin = f.admin.clone();
            let revoked = tokio::task::spawn_blocking(move || {
                let administrator = store.authenticate(&admin)?;
                let actor = store.authenticate(&key)?;
                store.revoke(&administrator, &actor.credential_id)?;
                Ok::<_, connect_protocol::Error>(store.authenticate(&key).unwrap_err().code)
            })
            .await;
            if !matches!(&revoked, Ok(Ok(code)) if code == "unauthorized") {
                cleanup.push(format!("old credential withdrawal: {revoked:?}"));
            }
        }
        if timeout_at(*cutoff, drains.ended()).await.is_err() {
            cleanup.push("Core drain did not end before the original cutoff".into());
        }
        let ends = drains.ends();
        if !matches!(ends.as_slice(), [end] if end["end"] == *expected &&
            end["limit_ms"] == 500 && end["held_ms"].as_u64().is_some_and(|elapsed| elapsed < 500))
        {
            cleanup.push(format!("expected one {expected} before expiry: {ends:?}"));
        }
        publish_file(
            &directory,
            "receiver-overlap-drain",
            &json!({"operation_id":MIXED,"interruption":expected,
            "withheld_takeover":true,"proof":held,"core_drain":ends.first(),"core_publications":publications.total()}),
        );
        publish_file(
            &directory,
            "drain-held.ack",
            &json!({"operation_id":MIXED,"interruption":expected}),
        );
    }
    for mut owner in works {
        let result = timeout_at(Instant::now() + Duration::from_secs(5), &mut owner).await;
        match result {
            Ok(Ok(Ok(()))) => {}
            Ok(other) => cleanup.push(format!("original native work: {other:?}")),
            Err(error) => {
                cleanup.push(format!("original native work timeout: {error:?}"));
                owner.abort();
                let _ = owner.await;
            }
        }
    }
    for result in encoder_ready::close_all(encoders).await {
        if !matches!(result, Ok(true)) {
            cleanup.push(format!("original encoder: {result:?}"));
        }
    }
    if let Some(owner) = return_owner.take() {
        if let Err(error) = owner.client.shutdown().await {
            cleanup.push(format!("returned original native device: {error:?}"));
        }
    }
    for (index, session) in sessions.iter().enumerate().filter(|_| interrupt.is_none()) {
        let ended = AssertUnwindSafe(async {
            let snapshot = session.refresh(options()).await?;
            session
                .end(
                    0,
                    "mixed original cleanup".into(),
                    snapshot.topology_revision,
                    mutation(&format!("mixed-end-{index}")),
                )
                .await?
                .wait(options())
                .await?;
            Ok::<(), sdk::Error>(())
        })
        .catch_unwind()
        .await;
        if !matches!(ended, Ok(Ok(()))) {
            cleanup.push(format!("session cleanup: {ended:?}"));
        }
    }
    for client in &clients {
        if let Err(e) = client.close(options()).await {
            cleanup.push(format!("original client: {e:?}"));
        }
    }
    if let Some(child) = runner.as_mut() {
        match tokio::time::timeout(Duration::from_secs(10), child.wait()).await {
            Ok(Ok(status)) if status.success() => {}
            other => {
                cleanup.push(format!("original target runner: {other:?}"));
                let _ = child.kill().await;
                let _ = child.wait().await;
            }
        }
    }
    if let Some(child) = browser.as_mut() {
        let (original_child, disarmed) = child.group_cleanup_parts();
        let joined = retained_artifacts
            .join_browser(original_child, disarmed)
            .await;
        if let Err(error) = joined {
            cleanup.push(format!("original browser group: {error}"));
        }
    }
    if let Some(pilot) = &pilot {
        eprintln!(
            "connect-replace-baseline {}",
            serde_json::to_string(&pilot.report()).unwrap()
        );
    }
    let joined = if let Some(shutdown) = early_shutdown {
        shutdown.await.expect("join original publisher shutdown")
    } else {
        original_server.take().unwrap().shutdown().await
    };
    if count_original_switch && work.is_ok() && cleanup.is_empty() && joined.is_ok() {
        if receiver_overlap {
            assert_eq!(
                drains.ends().len(),
                1,
                "one physical drain through shutdown"
            );
        }
        let after_shutdown = publications.total();
        let count_file = if drop_receiver_ack {
            "receiver-ack-final-switch-count"
        } else {
            "original-final-switch-count"
        };
        publish_file(
            &directory,
            count_file,
            &json!({"operation_id":MIXED,
            "core_publications_after_shutdown":after_shutdown,"browser_and_server_joined":true}),
        );
        assert_eq!(
            after_shutdown, 1,
            "no second switch during cleanup or under another operation"
        );
    }
    let artifact_result = retained_artifacts.save("after-original-cleanup-attempts");
    if joined.is_err() {
        cleanup.push(format!("original server: {joined:?}"));
    }
    if let Err(panic) = work {
        std::panic::resume_unwind(panic);
    }
    artifact_result.expect("actual private Native/B proof files retained");
    assert!(cleanup.is_empty(), "{cleanup:?}");
}
