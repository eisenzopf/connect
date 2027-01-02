//! Actual signed native codec changes, decoded media and original operation custody.
use super::*;
pub(super) fn capabilities() -> Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}},{"name":"pcma","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}
pub(super) struct Running {
    pub(super) f: Fixture,
    pub(super) clients: Vec<CanonicalClient>,
    pub(super) cid: String,
    pub(super) sh: u16,
    pub(super) th: u16,
}
/// The continuing retained publisher uses this exact signed PCMU source,
/// independently of the candidate's selected decoder (which may be Opus).
pub(super) fn assert_pcmu_source(answer: &Envelope, handle: u16) {
    let streams = answer.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap();
    let selected = streams
        .iter()
        .find(|stream| stream["strm_id"] == "codec-voice")
        .unwrap();
    assert_eq!(selected["kind"], "audio");
    assert_eq!(selected["stream_local_id"], handle);
    assert_eq!(selected["codec"]["name"], "pcmu");
    assert_eq!(selected["codec"]["params"]["payload_type"], 0);
    assert_eq!(selected["codec"]["params"]["sample_rate"], 8000);
    assert_eq!(selected["codec"]["params"]["channels"], 1);
}
pub(super) async fn setup() -> Running {
    setup_operations("codec-target-offer", "codec-source-offer").await
}
async fn setup_operations(target_operation: &str, source_operation: &str) -> Running {
    setup_configured(target_operation, source_operation, |_| ())
        .await
        .0
}
pub(super) async fn setup_with_host<T>(configure: impl FnOnce(&Fixture) -> T) -> (Running, T) {
    setup_configured("codec-target-offer", "codec-source-offer", configure).await
}
#[cfg(feature = "test-support")]
pub(super) async fn setup_with_host_and_source<T>(
    configure: impl FnOnce(&Fixture) -> T,
) -> (Running, T, CanonicalClientConfig) {
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    let host = configure(&f);
    setup_started_session_profile_with_source(
        f,
        host,
        "codec-target-offer",
        "codec-source-offer",
        capabilities(),
        None,
        json!({"audio":["g.711-mu","g.711-a"]}),
    )
    .await
}
/// The same call, except that the target caller's credential ends early. A
/// signing key belongs to one credential, so the same device enrolls another.
pub(super) async fn setup_with_client_until(expires_at: i64) -> (Running, CanonicalClientConfig) {
    let mut f = Fixture::with_native_end_scope("EdDSA", 12).await;
    let store = &f.server.store;
    let scope = store.authenticate(&f.client.credential).unwrap().scope;
    let admin = store.authenticate(&f.admin).unwrap().credential_id;
    let short = store
        .issue(&f.client.identity_id, scope, expires_at)
        .unwrap();
    let key_id = "short-grant-key";
    let private = f.temp.path().join("short-grant.der");
    let public = signing(&private, &f.client.signing_algorithm);
    store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::SigningKey {
                operation_id: "enroll-short-grant-key".into(),
                identity_id: f.client.identity_id.clone(),
                credential_id: short.id,
                device_id: f.client.device_id.clone(),
                key_id: key_id.into(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(public),
                not_before: chrono::Utc::now().timestamp() - 1,
                expires_at,
                expected_revision: None,
            },
        )
        .unwrap();
    f.client.credential = short.token;
    f.client.signing_key_id = key_id.into();
    f.client.signing_private_key = private;
    let (running, (), source) = setup_started_session_profile_with_source(
        f,
        (),
        "codec-target-offer",
        "codec-source-offer",
        capabilities(),
        None,
        json!({"audio":["g.711-mu","g.711-a"]}),
    )
    .await;
    (running, source)
}
pub(super) async fn setup_with_telephone<T>(
    configure: impl FnOnce(
        &Fixture,
    ) -> (
        T,
        connect_server::canonical_telephone::CanonicalTelephoneConfig,
    ),
) -> (Running, T) {
    setup_with_telephone_profile("EdDSA", None, configure).await
}
pub(super) async fn setup_with_telephone_dtmf<T>(
    algorithm: &str,
    configure: impl FnOnce(
        &Fixture,
    ) -> (
        T,
        connect_server::canonical_telephone::CanonicalTelephoneConfig,
    ),
) -> (Running, T) {
    let mut source_scope = Scope::collaboration(vec!["*".into()]);
    source_scope.operations.extend([
        "stream.subscribe".into(),
        "stream.unsubscribe".into(),
        "dtmf.send".into(),
        "dtmf.receive".into(),
    ]);
    setup_with_telephone_profile(algorithm, Some(source_scope), configure).await
}
async fn setup_with_telephone_profile<T>(
    algorithm: &str,
    source_scope: Option<Scope>,
    configure: impl FnOnce(
        &Fixture,
    ) -> (
        T,
        connect_server::canonical_telephone::CanonicalTelephoneConfig,
    ),
) -> (Running, T) {
    let f = Fixture::with_native_end_scope(algorithm, 12).await;

    let (host, telephone) = configure(&f);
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
    config.telephone = Some(telephone);
    let path = temp.path().join("configured-canonical.toml");
    std::fs::write(&path, toml::to_string(&config).unwrap()).unwrap();
    config = CanonicalServerConfig::load(&path).unwrap();
    let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
    client.endpoint = server.address;
    let f = Fixture {
        temp,
        config,
        server,
        client,
        peer,
        admin,
        key_revision,
    };
    setup_started_profile(
        f,
        host,
        "codec-target-offer",
        "codec-source-offer",
        capabilities(),
        source_scope,
    )
    .await
}
async fn setup_configured<T>(
    target_operation: &str,
    source_operation: &str,
    configure: impl FnOnce(&Fixture) -> T,
) -> (Running, T) {
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    let host = configure(&f);
    setup_started(f, host, target_operation, source_operation).await
}
pub(super) async fn setup_started<T>(
    f: Fixture,
    host: T,
    target_operation: &str,
    source_operation: &str,
) -> (Running, T) {
    setup_started_capabilities(f, host, target_operation, source_operation, capabilities()).await
}
/// Retain the authenticated sender configuration when a test opens a second
/// control-only connection for the same signed Participant.
pub(super) async fn setup_handoff_with_source(f: Fixture) -> (Running, (), CanonicalClientConfig) {
    setup_started_session_profile_with_source(
        f,
        (),
        "codec-target-offer",
        "codec-source-offer",
        capabilities(),
        None,
        json!({"audio":["g.711-mu","g.711-a"]}),
    )
    .await
}
pub(super) async fn setup_started_capabilities<T>(
    f: Fixture,
    host: T,
    target_operation: &str,
    source_operation: &str,
    target_capabilities: Value,
) -> (Running, T) {
    setup_started_profile(
        f,
        host,
        target_operation,
        source_operation,
        target_capabilities,
        None,
    )
    .await
}
fn dtmf_scope(receive: bool) -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "stream.subscribe".into(),
        "stream.unsubscribe".into(),
        "dtmf.send".into(),
    ]);
    if receive {
        scope.operations.push("dtmf.receive".into());
    }
    scope
}
pub(super) async fn setup_started_dtmf(f: Fixture, receive: bool) -> Running {
    setup_started_profile(
        f,
        (),
        "codec-target-offer",
        "codec-source-offer",
        capabilities(),
        Some(dtmf_scope(receive)),
    )
    .await
    .0
}
async fn setup_started_profile<T>(
    f: Fixture,
    host: T,
    target_operation: &str,
    source_operation: &str,
    target_capabilities: Value,
    source_scope: Option<Scope>,
) -> (Running, T) {
    setup_started_session_profile(
        f,
        host,
        target_operation,
        source_operation,
        target_capabilities,
        source_scope,
        json!({"audio":["g.711-mu","g.711-a"]}),
    )
    .await
}

// Only the Opus preparation-cadence fixtures use this wider Session agreement.
// Initial physical offers and their codecs remain the original G711 programme.
#[cfg(feature = "test-support")]
pub(super) async fn setup_with_opus_session_for_preparation() -> Running {
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    setup_started_session_profile(
        f,
        (),
        "codec-target-offer",
        "codec-source-offer",
        capabilities(),
        None,
        json!({"audio":["g.711-mu","g.711-a","opus"]}),
    )
    .await
    .0
}

async fn setup_started_session_profile<T>(
    f: Fixture,
    host: T,
    target_operation: &str,
    source_operation: &str,
    target_capabilities: Value,
    source_scope: Option<Scope>,
    session_capabilities: Value,
) -> (Running, T) {
    let (running, host, _) = setup_started_session_profile_with_source(
        f,
        host,
        target_operation,
        source_operation,
        target_capabilities,
        source_scope,
        session_capabilities,
    )
    .await;
    (running, host)
}

async fn setup_started_session_profile_with_source<T>(
    f: Fixture,
    host: T,
    target_operation: &str,
    source_operation: &str,
    target_capabilities: Value,
    source_scope: Option<Scope>,
    session_capabilities: Value,
) -> (Running, T, CanonicalClientConfig) {
    let session = open_session(&f, source_scope, session_capabilities).await;
    let (running, config) = start_media(
        f,
        session,
        target_operation,
        source_operation,
        target_capabilities,
    )
    .await;
    (running, host, config)
}

/// Both parties have accepted the Session. Connection offers will bind the
/// audience at negotiation time, so any additional receivers must join first.
pub(super) struct PendingMedia {
    pub(super) cid: String,
    pub(super) target: CanonicalClient,
    source: CanonicalClient,
    pub(super) config: CanonicalClientConfig,
    opus_preparation: bool,
}

pub(super) async fn open_voice_session(f: &Fixture, dtmf: bool) -> PendingMedia {
    open_session(
        f,
        dtmf.then(|| dtmf_scope(true)),
        json!({"audio":["g.711-mu","g.711-a"]}),
    )
    .await
}

async fn open_session(
    f: &Fixture,
    source_scope: Option<Scope>,
    session_capabilities: Value,
) -> PendingMedia {
    ready_endpoint(f).await;
    let config = match source_scope {
        Some(scope) => party_with_scope(f, &f.peer.identity_id, 99, vec!["audio".into()], scope),
        None => party_with_capabilities(f, &f.peer.identity_id, 99, true, vec!["audio".into()]),
    };
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(config.clone()).await.unwrap();
    let opus_preparation = session_capabilities["audio"]
        .as_array()
        .is_some_and(|codecs| codecs.iter().any(|codec| codec == "opus"));
    // This public helper sends both the original Session invitation and its
    // acceptance before any endpoint negotiation or replacement allocation.
    let cid = session_with_peer(
        f,
        &mut target,
        Some(&mut source),
        "native",
        "voice",
        session_capabilities.clone(),
        session_capabilities,
    )
    .await;
    PendingMedia {
        cid,
        target,
        source,
        config,
        opus_preparation,
    }
}

pub(super) async fn start_voice(f: Fixture, session: PendingMedia) -> Running {
    start_media(
        f,
        session,
        "codec-target-offer",
        "codec-source-offer",
        capabilities(),
    )
    .await
    .0
}

async fn start_media(
    f: Fixture,
    session: PendingMedia,
    target_operation: &str,
    source_operation: &str,
    target_capabilities: Value,
) -> (Running, CanonicalClientConfig) {
    let PendingMedia {
        cid,
        mut target,
        mut source,
        config,
        opus_preparation,
    } = session;
    let t=negotiate_media(&mut target,&cid,target_operation,"codec-target",json!([{"id":"codec-monitor","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]),target_capabilities).await;
    let s=negotiate_media(&mut source,&cid,source_operation,"codec-source",json!([{"id":"codec-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]),capabilities()).await;
    assert_pcmu_source(
        &s,
        u16::try_from(
            s.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                .as_u64()
                .unwrap(),
        )
        .unwrap(),
    );
    if opus_preparation {
        for answer in [&t, &s] {
            let streams = answer.original()["payload"]["streams_answered"]
                .as_array()
                .unwrap();
            assert_eq!(streams.len(), 1);
            assert_eq!(streams[0]["codec"]["name"], "pcmu");
            assert_eq!(streams[0]["codec"]["params"]["payload_type"], 0);
            assert_eq!(streams[0]["codec"]["params"]["sample_rate"], 8000);
            assert_eq!(streams[0]["codec"]["params"]["channels"], 1);
        }
    }
    wait_native_operation(&f, &f.client.credential, &cid, target_operation).await;
    wait_native_operation(&f, &config.credential, &cid, source_operation).await;
    checked_control(
        &f,
        &f.client.credential,
        &mut target,
        &cid,
        "codec-target",
        "codec-select-voice",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-voice"}]}),
    )
    .await;
    checked_control(
        &f,
        &config.credential,
        &mut source,
        &cid,
        "codec-source",
        "codec-select-return",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"codec-monitor"}]}),
    )
    .await;
    (
        Running {
            f,
            clients: vec![source, target],
            cid,
            sh: s.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                .as_u64()
                .unwrap() as u16,
            th: t.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                .as_u64()
                .unwrap() as u16,
        },
        config,
    )
}
async fn checked_control(
    f: &Fixture,
    token: &str,
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    revision: u64,
    kind: &str,
    input: Value,
) {
    use futures_util::FutureExt;
    let result = std::panic::AssertUnwindSafe(stream_control(
        client, cid, connection, operation, revision, kind, input,
    ))
    .catch_unwind()
    .await;
    if let Err(error) = result {
        let actor = f.server.store.authenticate(token).unwrap();
        let record = f.server.store.execute_operation_action(
            &actor.credential_id,
            connect_protocol::transitions::OperationAction::Get {
                operation_id: operation.into(),
            },
        );
        eprintln!("failed setup control durable record: {record:?}");
        std::panic::resume_unwind(error);
    }
}

fn scope(cid: &str, operation: &str, revision: u64) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("codec-target".into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(revision),
    }
}
pub(super) async fn answer(
    client: &mut CanonicalClient,
    callback: &Envelope,
    scope: &CommandScope,
    wrong: bool,
) {
    let p = &callback.original()["payload"];
    let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
    let mut v = json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":capabilities(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]});
    if wrong {
        v["substrate_setup"]["revision"] = json!(999);
    }
    client
        .answer_connection_offer(callback, serde_json::from_value(v).unwrap(), scope)
        .await
        .unwrap();
}
pub(super) async fn completed(client: &mut CanonicalClient, state: &str) -> Envelope {
    let e = client.receive_control().await.unwrap();
    assert_eq!(e.kind(), "operation.updated", "{:?}", e.original());
    assert_eq!(
        e.original()["payload"]["state"],
        state,
        "{:?}",
        e.original()
    );
    assert_eq!(client.receive_control().await.unwrap().kind(), "ack");
    e
}
pub(super) async fn decoded_pcma(clients: &mut [CanonicalClient], sh: u16, th: u16, sequence: u32) {
    let (source, target) = clients.split_at_mut(1);
    decoded_audio(&source[0], &mut target[0], sh, 0, th, 8, sequence).await;
}
pub(super) async fn decoded_return(
    clients: &mut [CanonicalClient],
    sh: u16,
    th: u16,
    sequence: u32,
) {
    let (target, source) = clients.split_at_mut(1);
    decoded_audio(&source[0], &mut target[0], th, 8, sh, 0, sequence).await;
}
pub(super) async fn decoded_audio(
    source: &CanonicalClient,
    target: &mut CanonicalClient,
    sh: u16,
    source_pt: u8,
    th: u16,
    target_pt: u8,
    sequence: u32,
) {
    use rvoip_uctp::substrate::{
        pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload,
    };
    let send = async {
        for seq in sequence..sequence + 60 {
            source
                .send_native_media_datagram(
                    &pack_rtp_datagram(&RtpDatagram {
                        flags: 0,
                        stream_local_id: sh,
                        seq,
                        rtp: RtpMediaPayload {
                            payload: (0..160)
                                .map(|n| {
                                    if source_pt == 8 {
                                        if n % 16 < 8 {
                                            0xaa
                                        } else {
                                            0x2a
                                        }
                                    } else if n % 16 < 8 {
                                        0x80
                                    } else {
                                        0x00
                                    }
                                })
                                .collect::<Vec<_>>()
                                .into(),
                            payload_type: source_pt,
                            sequence_number: seq as u16,
                            timestamp: seq * 160,
                            ssrc: 0x6463_7001,
                        },
                    })
                    .unwrap(),
                )
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let receive = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let bytes = target.receive_native_media_datagram().await.unwrap();
            let packet = unpack_rtp_datagram(&bytes).unwrap();
            if packet.rtp.payload_type != target_pt {
                continue;
            }
            assert_eq!(packet.stream_local_id, th);
            // Skip only exact digital silence. Running a process on the
            // executor for every idle packet can starve the paired sender
            // and both physical readers, particularly in current-thread tests.
            let silence = if target_pt == 8 { 0x55 } else { 0x7f };
            if packet
                .rtp
                .payload
                .iter()
                .all(|byte| *byte & 0x7f == silence)
            {
                continue;
            }
            let signal = tokio::task::spawn_blocking(move || {
                // Independent FFmpeg G.711 decoding proves real non-silent audio,
                // rather than trusting a negotiated codec name or payload type.
                use std::{
                    io::Write,
                    process::{Command, Stdio},
                };
                let mut decoder = Command::new("ffmpeg")
                    .args([
                        "-v",
                        "error",
                        "-f",
                        if target_pt == 8 { "alaw" } else { "mulaw" },
                        "-ar",
                        "8000",
                        "-ac",
                        "1",
                        "-i",
                        "pipe:0",
                        "-f",
                        "s16le",
                        "pipe:1",
                    ])
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap();
                decoder
                    .stdin
                    .take()
                    .unwrap()
                    .write_all(&packet.rtp.payload)
                    .unwrap();
                let output = decoder.wait_with_output().unwrap();
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                output
                    .stdout
                    .chunks_exact(2)
                    .map(|s| i16::from_le_bytes([s[0], s[1]]))
                    .any(|s| s.unsigned_abs() > 500)
            })
            .await
            .expect("G.711 decoder worker");
            if signal {
                break;
            }
        }
    });
    let (_, r) = tokio::join!(send, receive);
    r.unwrap_or_else(|_| panic!("native codec replacement must deliver decoded audio (source PT {source_pt}, target PT {target_pt}, first sequence {sequence})"));
}
#[tokio::test]
async fn production_native_codec_change_confirms_decoded_pcma_preserves_old_audio_and_replays_without_reapplying(
) {
    codec_change(false).await;
}
#[tokio::test]
async fn production_native_codec_captured_commit_recovers_after_recording_failure_role_writer_and_cancel(
) {
    codec_change(true).await;
}
async fn codec_status(
    f: &Fixture,
    cid: &str,
    operation: &str,
) -> Result<rvoip_uctp::v2::payloads::OperationUpdated, connect_client::ClientError> {
    let mut http = CanonicalHttpClient::open(canonical_http_config(f))
        .await
        .unwrap();
    http.operation_get(
        operation,
        CommandScope {
            conversation_id: Some(cid.into()),
            session_id: Some("native-session".into()),
            connection_id: Some("codec-target".into()),
            ..Default::default()
        },
    )
    .await
}
pub(super) async fn topology_revision(f: &Fixture, cid: &str) -> u64 {
    let mut http = CanonicalHttpClient::open(canonical_http_config(f))
        .await
        .unwrap();
    let page = http
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    page.items
        .iter()
        .find(|item| item["kind"] == "session" && item["data"]["id"] == "native-session")
        .and_then(|item| item["data"]["topology_revision"].as_u64())
        .unwrap()
}
async fn codec_change(recording_failure: bool) {
    let Running {
        f,
        mut clients,
        cid,
        sh,
        th,
    } = setup().await;
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 30000).await;
    let scope = scope(&cid, "codec-to-pcma", 2);
    let payload = json!({"action":"codec-renegotiate","streams":["codec-monitor"],"codec_preferences":["pcma"]});
    clients[1]
        .send_value("connection.update", payload.clone(), scope.clone())
        .await
        .unwrap();
    let callback = clients[1].receive_control().await.unwrap();
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{:?}",
        callback.original()
    );
    let selected = &callback.original()["payload"]["substrate_setup"]["streams"][0];
    assert_eq!(selected["codec"]["name"], "pcma");
    assert_eq!(selected["codec"]["params"]["payload_type"], 8);
    let changed = selected["stream_local_id"].as_u64().unwrap() as u16;
    assert_ne!(changed, th);
    answer(&mut clients[1], &callback, &scope, true).await;
    assert_eq!(clients[1].receive_control().await.unwrap().kind(), "error");
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 30200).await;
    let c = rusqlite::Connection::open(&f.config.database).unwrap();
    if recording_failure {
        refuse_fact(
            &c,
            "controlled_codec_record_failure",
            "codec-to-pcma",
            "$.change.Device.Result",
        );
    }
    answer(&mut clients[1], &callback, &scope, false).await;
    // A result that could not be saved is still answered: the command is
    // told as not finished.
    let result = completed(
        &mut clients[1],
        if recording_failure {
            // The device has applied the change; only its saved result lacks.
            "committing"
        } else {
            "completed"
        },
    )
    .await;
    decoded_pcma(&mut clients, sh, changed, 30400).await;
    decoded_return(&mut clients, sh, changed, 30500).await;
    if recording_failure {
        let pending = codec_status(&f, &cid, "codec-to-pcma").await.unwrap();
        assert_eq!(
            pending.state,
            rvoip_uctp::v2::payloads::OperationState::Committing
        );
        assert!(pending.result.is_none());
        assert_eq!(command_facts(&c, "codec-to-pcma").results, 0);
        let revision = topology_revision(&f, &cid).await;
        // The connection whose result is not saved yet still gets answers.
        tokio::time::timeout(
            Duration::from_secs(2),
            clients[1].session_command(Request {
                operation_id: "role-during-codec-recording".into(),
                conversation_id: cid.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(revision),
                action: Action::Role {
                    participant_id: callback.original()["payload"]["by_participant"]
                        .as_str()
                        .unwrap()
                        .into(),
                    role: "speaker".into(),
                },
            }),
        )
        .await
        .unwrap()
        .unwrap();
        let mut permission = Scope::collaboration(vec!["*".into()]);
        permission.operations.push("operation.cancel".into());
        let cancellation = f
            .server
            .store
            .issue(
                &f.client.identity_id,
                permission,
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut config = canonical_http_config(&f);
        config.credential = cancellation.token;
        let mut canceller = CanonicalHttpClient::open(config).await.unwrap();
        canceller
            .request(
                super::payload("operation.cancel", json!({"operation_id":"codec-to-pcma"})),
                CommandScope {
                    conversation_id: Some(cid.clone()),
                    operation_id: Some("cancel-captured-codec".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(command_facts(&c, "codec-to-pcma").results, 0);
        c.execute_batch("DROP TRIGGER controlled_codec_record_failure")
            .unwrap();
        // The waiting result is saved with the next successful save; no
        // timer retries it. Any saved command will do.
        canceller
            .request(
                super::payload("operation.cancel", json!({"operation_id":"codec-to-pcma"})),
                CommandScope {
                    conversation_id: Some(cid.clone()),
                    operation_id: Some("cancel-captured-codec-again".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        wait_native_operation(&f, &f.client.credential, &cid, "codec-to-pcma").await;
        assert_eq!(command_facts(&c, "codec-to-pcma").results, 1);
    }
    clients[1]
        .send_value("connection.update", payload, scope)
        .await
        .unwrap();
    let replay = completed(&mut clients[1], "completed").await;
    if !recording_failure {
        assert_eq!(replay.original()["payload"], result.original()["payload"]);
    }
    let observed = &replay.original()["payload"]["result"];
    assert_eq!(observed["stream_revision"], 3);
    assert_eq!(observed["codec_bindings"][0]["codec"]["name"], "pcma");
    assert_eq!(observed["codec_bindings"][0]["stream_local_id"], changed);
    decoded_pcma(&mut clients, sh, changed, 30600).await;
    // The replay added nothing.
    assert_eq!(
        command_facts(&c, "codec-to-pcma"),
        CommandFacts {
            accepted: 1,
            issued: 1,
            results: 1
        }
    );
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .connections,
        2
    );
    for client in &mut clients {
        client.close();
    }
    f.server.shutdown().await.unwrap();
}
#[tokio::test]
async fn production_native_codec_refusals_and_foreign_physical_replay_preserve_audio_and_pending_original(
) {
    let Running {
        f,
        mut clients,
        cid,
        sh,
        th,
    } = setup().await;
    let c = rusqlite::Connection::open(&f.config.database).unwrap();
    for (operation, revision, stream, codec) in [
        ("codec-unsupported", 2, "codec-monitor", "vp9"),
        ("codec-stale", 1, "codec-monitor", "pcma"),
        ("codec-unknown-stream", 2, "unrelated-stream", "pcma"),
    ] {
        clients[1].send_value("connection.update",json!({"action":"codec-renegotiate","streams":[stream],"codec_preferences":[codec]}),scope(&cid,operation,revision)).await.unwrap();
        completed(&mut clients[1], "failed").await;
        // A refused command reaches no device.
        assert_eq!(command_facts(&c, operation).issued, 0, "{operation}");
    }
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 31000).await;
    let payload = json!({"action":"codec-renegotiate","streams":["codec-monitor"],"codec_preferences":["pcma"]});
    refuse_fact(
        &c,
        "controlled_codec_begin_failure",
        "pending-codec",
        "$.change.Issue",
    );
    clients[1]
        .send_value(
            "connection.update",
            payload.clone(),
            scope(&cid, "pending-codec", 2),
        )
        .await
        .unwrap();
    // The issue to the device could not be saved: the command fails as a
    // known failure before any device work.
    let refused = completed(&mut clients[1], "failed").await;
    assert_eq!(refused.original()["payload"]["problem"]["code"], "refused");
    let failed = codec_status(&f, &cid, "pending-codec").await.unwrap();
    assert_eq!(
        failed.state,
        rvoip_uctp::v2::payloads::OperationState::Failed
    );
    assert_eq!(
        serde_json::to_value(&failed).unwrap()["problem"]["code"],
        "refused"
    );
    // Nothing reached the device: no issue was saved, one known failure.
    assert_eq!(
        command_facts(&c, "pending-codec"),
        CommandFacts {
            accepted: 1,
            issued: 0,
            results: 1
        }
    );
    // Somebody else, and the same person on another physical connection, may
    // not command this connection.
    let mut foreign = CanonicalClient::open(f.client.clone()).await.unwrap();
    for (commander, operation) in [
        (&mut clients[0], "somebody-elses-codec"),
        (&mut foreign, "foreign-new-codec"),
    ] {
        commander
            .send_value(
                "connection.update",
                payload.clone(),
                scope(&cid, operation, 2),
            )
            .await
            .unwrap();
        let answer = commander.receive_control().await.unwrap();
        assert_eq!(
            answer.kind(),
            "error",
            "{operation}: {:?}",
            answer.original()
        );
        assert_eq!(
            answer.original()["payload"]["reason"],
            "forbidden",
            "{operation}: {:?}",
            answer.original()
        );
        assert!(codec_status(&f, &cid, operation).await.is_err());
        assert_eq!(
            command_facts(&c, operation),
            CommandFacts {
                accepted: 0,
                issued: 0,
                results: 0
            }
        );
    }
    // The same person repeating the settled command after a reconnect reads
    // the recorded result; nothing is done a second time.
    foreign
        .send_value(
            "connection.update",
            payload.clone(),
            scope(&cid, "pending-codec", 2),
        )
        .await
        .unwrap();
    let repeated = completed(&mut foreign, "failed").await;
    assert_eq!(
        repeated.original()["payload"]["problem"],
        refused.original()["payload"]["problem"]
    );
    assert_eq!(
        repeated.original()["payload"]["record_id"],
        refused.original()["payload"]["record_id"]
    );
    let failed = codec_status(&f, &cid, "pending-codec").await.unwrap();
    assert_eq!(
        failed.state,
        rvoip_uctp::v2::payloads::OperationState::Failed
    );
    assert_eq!(
        serde_json::to_value(&failed).unwrap()["problem"]["code"],
        "refused"
    );
    // Nothing reached the device: no issue was saved, one known failure.
    assert_eq!(
        command_facts(&c, "pending-codec"),
        CommandFacts {
            accepted: 1,
            issued: 0,
            results: 1
        }
    );
    c.execute_batch("DROP TRIGGER controlled_codec_begin_failure")
        .unwrap();
    // The same id replays the identical failure, also once storage works.
    clients[1]
        .send_value(
            "connection.update",
            payload.clone(),
            scope(&cid, "pending-codec", 2),
        )
        .await
        .unwrap();
    let replay = completed(&mut clients[1], "failed").await;
    assert_eq!(replay.original()["payload"], refused.original()["payload"]);
    // A new id succeeds.
    clients[1]
        .send_value(
            "connection.update",
            payload,
            scope(&cid, "retried-codec", 2),
        )
        .await
        .unwrap();
    let callback = clients[1].receive_control().await.unwrap();
    assert_eq!(callback.kind(), "connection.offer");
    let changed = callback.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    answer(
        &mut clients[1],
        &callback,
        &scope(&cid, "retried-codec", 2),
        false,
    )
    .await;
    completed(&mut clients[1], "completed").await;
    decoded_pcma(&mut clients, sh, changed, 31200).await;
    foreign.close();
    for client in &mut clients {
        client.close();
    }
    f.server.shutdown().await.unwrap();
}
#[tokio::test]
async fn production_native_main_session_end_and_successor_cancel_follow_explicit_conversation_closure_policy(
) {
    use connect_client::conversations::CloseOptions;
    let Running {
        f,
        mut clients,
        cid,
        sh,
        th,
    } = setup().await;
    let room = clients[1]
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|c| c.id == cid)
        .unwrap();
    let source = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 32000).await;
    let end = Request {
        operation_id: "end-main-native-session".into(),
        conversation_id: cid.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: Some(1),
        action: Action::End {
            reason_code: 1000,
            reason: "finished main media".into(),
        },
    };
    let first = clients[1].session_command(end.clone()).await.unwrap();
    assert_eq!(clients[1].session_command(end).await.unwrap(), first);
    wait_slots(&f, 0).await;
    let counts = f.server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(counts.connections, 0);
    assert_eq!(counts.live_sessions, 0);
    let room = clients[1]
        .list_conversations(Default::default())
        .await
        .unwrap()
        .conversations
        .into_iter()
        .find(|c| c.id == cid)
        .unwrap();
    assert!(!room.closed);
    let invited = clients[1]
        .session_command(Request {
            operation_id: "invite-successor-session".into(),
            conversation_id: cid.clone(),
            session_id: "successor-session".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![source.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    let Outcome::SessionControl(ref update) = invited else {
        panic!()
    };
    assert!(update.session.is_main);
    assert_eq!(update.session.state, "invited");
    clients[1]
        .session_command(Request {
            operation_id: "cancel-successor-session".into(),
            conversation_id: cid.clone(),
            session_id: "successor-session".into(),
            by_participant: None,
            expected_revision: Some(0),
            action: Action::Cancel {
                reason_code: 1000,
                reason: "no longer needed".into(),
            },
        })
        .await
        .unwrap();
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .live_sessions,
        0,
        "a cancelled main Session must retire its disposable coordinator"
    );
    clients[1]
        .session_command(Request {
            operation_id: "invite-rejected-main".into(),
            conversation_id: cid.clone(),
            session_id: "rejected-successor".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![source],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    // A synchronous identity writer on this single-thread runtime would stop
    // the pending invitation's actual IO from releasing its reader. Admin
    // Store work belongs on the blocking pool, including in this fixture.
    let store = f.server.store.clone();
    let identity = f.peer.identity_id.clone();
    let expires = chrono::Utc::now().timestamp() + 600;
    let recipient = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::task::spawn_blocking(move || {
            store.issue(&identity, Scope::collaboration(vec!["*".into()]), expires)
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    let state = session_item(&mut clients[1], &cid, "rejected-successor").await["state"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        state, "invited",
        "credential setup must not settle the pending invitation"
    );
    let mut config = canonical_http_config(&f);
    config.credential = recipient.token;
    let mut http = CanonicalHttpClient::open(config).await.unwrap();
    http.session_command(Request {
        operation_id: "reject-successor-main".into(),
        conversation_id: cid.clone(),
        session_id: "rejected-successor".into(),
        by_participant: None,
        expected_revision: Some(0),
        action: Action::Reject {
            reason_code: 1000,
            reason: "declined".into(),
        },
    })
    .await
    .unwrap();
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .live_sessions,
        0,
        "an HTTP rejection must also retire the native coordinator"
    );
    let closed = clients[1]
        .close_conversation("close-settled-native-room", &cid, CloseOptions::default())
        .await
        .unwrap();
    assert!(closed.closed);
    assert_eq!(
        clients[1]
            .close_conversation("close-settled-native-room", &cid, CloseOptions::default())
            .await
            .unwrap(),
        closed
    );
    for client in &mut clients {
        client.close();
    }
    f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_native_admissions_keep_equal_owner_scoped_operation_ids_distinct() {
    let Running {
        f,
        mut clients,
        cid,
        sh,
        th,
    } = setup_operations("same-native-operation", "same-native-operation").await;
    // Each owner reads its own completed operation under the shared name,
    // and the two are different records.
    let status_scope = CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some("native-session".into()),
        ..Default::default()
    };
    let mut records = Vec::new();
    for client in &mut clients {
        let record = client
            .operation_get("same-native-operation", status_scope.clone())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(record.state).unwrap(), "completed");
        records.push(record.record_id.unwrap());
    }
    assert_eq!(records.len(), 2);
    assert_ne!(records[0], records[1]);
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 801).await;
    clients.swap(0, 1);
    assert_audio_reaches_other_participant(&mut clients, th, &[sh], 802).await;
    assert!(!cid.is_empty());
    for client in clients {
        client.close();
    }
    f.server.shutdown().await.unwrap();
}

/// The Session as a member reads it in the Conversation's snapshot.
async fn session_item(client: &mut CanonicalClient, cid: &str, sid: &str) -> Value {
    client
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap()
        .items
        .into_iter()
        .find(|item| item["kind"] == "session" && item["data"]["id"] == sid)
        .map(|item| item["data"].clone())
        .unwrap()
}

// connect-uctp.md: an explicit `conversation.close` blocks new work and ends
// owned Sessions.
/// Sends 30 loud packets and counts the packets with sound that the other
/// person receives. The mixer numbers its packets itself, so only the sound
/// tells whether somebody is heard.
async fn loud_packets_heard(
    clients: &mut [CanonicalClient],
    from: usize,
    handle: u16,
    first: u32,
) -> usize {
    use rvoip_uctp::substrate::{
        pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload,
    };
    let mut heard = 0;
    for seq in first..first + 30 {
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: handle,
            seq,
            rtp: RtpMediaPayload {
                payload: [[0x80; 8], [0x00; 8]].concat().repeat(10).into(),
                payload_type: 0,
                sequence_number: seq as u16,
                timestamp: seq * 160,
                ssrc: 0x4736_0001,
            },
        })
        .unwrap();
        let _ = clients[from].send_native_media_datagram(&packet);
        let arrival = tokio::time::timeout(
            Duration::from_millis(20),
            clients[1 - from].receive_native_media_datagram(),
        )
        .await;
        if let Ok(Ok(bytes)) = arrival {
            let packet = unpack_rtp_datagram(&bytes).unwrap();
            let silent = |b: &u8| matches!(*b, 0xff | 0x7f);
            heard += usize::from(!packet.rtp.payload.iter().all(silent));
        }
    }
    heard
}
#[tokio::test]
async fn production_native_conversation_close_ends_its_live_session_and_sound_and_blocks_new_work()
{
    use connect_client::conversations::CloseOptions;
    let Running {
        f,
        mut clients,
        cid,
        sh,
        th,
    } = setup().await;
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 32000).await;
    // The same count that must be zero after the close is not zero before it.
    for (from, handle) in [(0usize, sh), (1usize, th)] {
        let heard = loud_packets_heard(&mut clients, from, handle, 36000).await;
        assert!(heard > 5, "person {from} was heard in {heard} packets");
    }
    let closed = clients[1]
        .close_conversation("close-live-native-room", &cid, CloseOptions::default())
        .await
        .unwrap();
    assert!(closed.closed);
    // Sound that was sent before the close may still be on its way.
    for client in &mut clients {
        let quiet = Duration::from_millis(100);
        while let Ok(Ok(_)) =
            tokio::time::timeout(quiet, client.receive_native_media_datagram()).await
        {}
    }
    // No sound of either person reaches the other any more.
    for (from, handle) in [(0usize, sh), (1usize, th)] {
        let heard = loud_packets_heard(&mut clients, from, handle, 40000).await;
        assert_eq!(heard, 0, "sound from person {from} arrived after the close");
    }
    let counts = f.server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!(counts.connections, 0);
    assert_eq!(counts.live_sessions, 0);
    // A member who connects afresh reads the ended Session with its reason.
    let mut member = CanonicalClient::open(f.client.clone()).await.unwrap();
    let session = session_item(&mut member, &cid, "native-session").await;
    assert_eq!(session["state"], "ended");
    assert_eq!(session["ended_reason"], "explicit closure");
    // A member on a fresh connection cannot join the call that was closed.
    let scope = CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some("native-session".into()),
        connection_id: Some("joins-after-the-close".into()),
        operation_id: Some("join-after-close".into()),
        expected_revision: Some(0),
    };
    let offer = json!({
        "substrate": "quic",
        "capabilities": {
            "audio_codecs": [{"name": "pcmu", "params": {"sample_rate": 8000, "channels": 1}}],
            "max_streams_per_connection": 8,
            "identity_assurance_offered": "identified"
        },
        "streams_offered": [{"id": "voice", "kind": "audio", "direction": "sendrecv",
            "codec_preferences": ["g.711-mu"]}]
    });
    let asked = member
        .send(payload("connection.offer", offer), scope)
        .await
        .unwrap();
    let answer = loop {
        let frame = member.receive_control().await.unwrap();
        if frame.original()["in_reply_to"] == asked.as_str() {
            break frame;
        }
    };
    let told = &answer.original()["payload"];
    println!("joining after the close: {} {told}", answer.kind());
    assert_ne!(answer.kind(), "connection.answer", "joined a closed call");
    assert_eq!(answer.kind(), "error", "{told}");
    assert_eq!(told["code"], 403, "{told}");
    assert_eq!(told["reason"], "forbidden", "{told}");
    let counts = f.server.service.canonical_runtime_snapshot().unwrap();
    assert_eq!((counts.connections, counts.live_sessions), (0, 0));
    // The closed Conversation takes no new call.
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let refused = http
        .session_command(Request {
            operation_id: "invite-after-close".into(),
            conversation_id: cid.clone(),
            session_id: "after-close".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![f.peer.identity_id.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await;
    assert!(
        matches!(refused, Err(connect_client::ClientError::Application(ref e)) if e.code == "conversation-closed"),
        "{refused:?}"
    );
    member.close();
    f.server.shutdown().await.unwrap();
}
