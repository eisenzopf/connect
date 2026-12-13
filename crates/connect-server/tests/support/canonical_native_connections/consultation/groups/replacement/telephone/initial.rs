//! Actual signed public Session invite, configured initial agent and UDP SIP answer.
use super::*;
#[path = "initial/activation.rs"]
mod activation;
#[path = "initial/dtmf.rs"]
mod dtmf;
#[path = "initial/gateways.rs"]
mod gateways;
#[cfg(feature = "test-support")]
#[path = "initial/native_cut.rs"]
mod native_cut;
#[path = "initial/private_candidate.rs"]
mod private_candidate;
#[path = "initial/received.rs"]
mod received;
#[cfg(unix)]
#[path = "initial/remote.rs"]
mod remote;
#[cfg(feature = "test-support")]
#[path = "initial/subscriptions.rs"]
mod subscriptions;
use rusqlite::OptionalExtension;
#[cfg(unix)]
#[path = "initial/crash.rs"]
mod crash;
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_public_invite_records_real_answer_and_guarded_admission_once()
{
    initial_case(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_public_end_confirms_original_cleanup_after_generation_fence()
{
    initial_case(true).await;
}
struct ConfiguredInitial {
    f: Fixture,
    peer: PeerSip,
    phone_credential: String,
    target_reference: String,
}
async fn configured_initial(payload: Option<u8>, timeout_seconds: u32) -> ConfiguredInitial {
    configured_initial_for("EdDSA", payload, timeout_seconds).await
}
async fn configured_initial_for(
    algorithm: &str,
    payload: Option<u8>,
    timeout_seconds: u32,
) -> ConfiguredInitial {
    configured_initial_transport(
        algorithm,
        payload,
        timeout_seconds,
        EndpointTransport::Telephone,
    )
    .await
}
async fn configured_initial_transport(
    algorithm: &str,
    payload: Option<u8>,
    timeout_seconds: u32,
    transport: EndpointTransport,
) -> ConfiguredInitial {
    configured_initial_profile(algorithm, payload, timeout_seconds, transport, false, true).await
}
async fn configured_initial_profile(
    algorithm: &str,
    payload: Option<u8>,
    timeout_seconds: u32,
    transport: EndpointTransport,
    dtmf: bool,
    receive_dtmf: bool,
) -> ConfiguredInitial {
    configured_initial_with_target(
        algorithm,
        payload,
        timeout_seconds,
        transport,
        dtmf,
        receive_dtmf,
        None,
    )
    .await
}

async fn configured_initial_human(algorithm: &str) -> ConfiguredInitial {
    configured_initial_with_target(
        algorithm,
        Some(0),
        30,
        EndpointTransport::Telephone,
        true,
        true,
        Some(IdentityKind::Human),
    )
    .await
}

// A deliberately unready provider keeps this AI consultation unclaimed. The
// account alias in the default demo fixture does not imply an AI identity.
async fn configured_initial_quarantined_ai(algorithm: &str) -> ConfiguredInitial {
    configured_initial_with_target(
        algorithm,
        Some(0),
        30,
        EndpointTransport::Telephone,
        false,
        true,
        Some(IdentityKind::Ai),
    )
    .await
}

async fn configured_initial_with_target(
    algorithm: &str,
    payload: Option<u8>,
    timeout_seconds: u32,
    transport: EndpointTransport,
    dtmf: bool,
    receive_dtmf: bool,
    target_kind: Option<IdentityKind>,
) -> ConfiguredInitial {
    let peer = PeerSip::with_audio_for_user(
        payload,
        if transport == EndpointTransport::Sip {
            "callee"
        } else {
            "+14155550123"
        },
    )
    .await;
    let (f, phone_credential, target_reference) = configured_initial_at(
        algorithm,
        timeout_seconds,
        transport,
        dtmf,
        receive_dtmf,
        target_kind,
        peer.address,
    )
    .await;
    *peer.ledger.lock().unwrap() = Some(f.config.database.clone());
    ConfiguredInitial {
        f,
        peer,
        phone_credential,
        target_reference,
    }
}

// The route may terminate in another process; the peer remains owned by its
// caller so crash tests can keep the actual external resource alive.
async fn configured_initial_at(
    algorithm: &str,
    timeout_seconds: u32,
    transport: EndpointTransport,
    dtmf: bool,
    receive_dtmf: bool,
    target_kind: Option<IdentityKind>,
    peer_address: std::net::SocketAddr,
) -> (Fixture, String, String) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "connect_service=debug".into()),
        )
        .with_test_writer()
        .try_init();
    let mut f = if dtmf {
        Fixture::with_native_dtmf_scope(algorithm, 12).await
    } else {
        Fixture::with_native_end_scope(algorithm, 12).await
    };
    if let Some(kind) = target_kind {
        // Provision the requested kind explicitly; never relabel an existing
        // identity or infer its kind from its alias.
        let alias = match kind {
            IdentityKind::Human => "private-sip-human-target",
            IdentityKind::Ai => "private-sip-unready-ai-target",
            _ => panic!("unsupported private SIP fixture target"),
        };
        let admin = f.server.store.authenticate(&f.admin).unwrap();
        let ProvisioningOutcome::Identity { identity_id, .. } = f
            .server
            .store
            .execute_provisioning(
                &admin.credential_id,
                ProvisioningCommand::Identity {
                    operation_id: alias.into(),
                    alias: alias.into(),
                    kind,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        let issued = f
            .server
            .store
            .issue(
                &identity_id,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        f.peer.identity_id = identity_id;
        f.peer.credential_id = issued.id;
        f.peer.credential = issued.token;
    }
    let store = &f.server.store;
    let admin = store.authenticate(&f.admin).unwrap();
    let ProvisioningOutcome::Identity {
        identity_id: route_owner,
        ..
    } = store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::Identity {
                operation_id: "initial-route-owner".into(),
                alias: "initial-route-owner".into(),
                kind: IdentityKind::System,
                display_name: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let route_key = store
        .issue(
            &route_owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let phone_scope = if receive_dtmf {
        Scope::operator()
    } else {
        Scope {
            operations: vec![
                "connect:control".into(),
                "connection.offer".into(),
                "session.accept".into(),
                "stream.subscribe".into(),
            ],
            recipients: vec!["*".into()],
        }
    };
    let phone_key = store
        .issue(
            &f.peer.identity_id,
            phone_scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let address = if transport == EndpointTransport::Sip {
        format!("sip:callee@{}", peer_address)
    } else {
        "+14155550123".into()
    };
    let target_reference = if transport == EndpointTransport::Sip {
        address.clone()
    } else {
        format!("tel:{address}")
    };
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = store
        .execute_provisioning(
            &route_key.id,
            ProvisioningCommand::Endpoint {
                operation_id: "initial-phone-endpoint".into(),
                identity_id: f.peer.identity_id.clone(),
                device: DeviceSpec {
                    id: "initial-phone-device".into(),
                    kind: "telephone".into(),
                    platform: "isolated-canonical-fixture".into(),
                },
                transport,
                address,
                capabilities: vec!["audio".into()],
                secret_ref: Some("config_initial_callback".into()),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    store
        .execute_provisioning(
            &route_key.id,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify-initial-phone".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "isolated-fixture".into(),
            },
        )
        .unwrap();
    let policy = connect_store::InitialTelephonePolicy {
        endpoint_id: endpoint_id.clone(),
        endpoint_credential_id: phone_key.id.clone(),
        route_credential_id: route_key.id.clone(),
        route_reference: "config_initial_callback".into(),
        sip_authority: peer_address.to_string(),
        timeout_seconds,
    };
    let Fixture {
        temp,
        mut config,
        server,
        mut client,
        peer: peer_config,
        admin,
        key_revision,
    } = f;
    server.shutdown().await.unwrap();
    config.telephone = Some(
        connect_server::canonical_telephone::CanonicalTelephoneConfig {
            media_bind_ip: None,
            advertised: None,
            media_public_ip: None,
            bind: std::net::UdpSocket::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap(),
            media_port_start: 20200,
            media_port_end: 20263,
            outbound: None,
            routes: vec![],
            initial: vec![policy],
        },
    );
    let path = temp.path().join("initial-canonical.toml");
    std::fs::write(&path, toml::to_string(&config).unwrap()).unwrap();
    config = CanonicalServerConfig::load(&path).unwrap();
    let server = RunningCanonicalServer::start(config.clone()).await.unwrap();
    client.endpoint = server.address;
    let f = Fixture {
        temp,
        config,
        server,
        client,
        peer: peer_config,
        admin,
        key_revision,
    };
    (f, phone_key.id, target_reference)
}
async fn initial_case(public_end: bool) {
    initial_selected_case(
        public_end,
        "EdDSA",
        EndpointTransport::Telephone,
        "participant",
        false,
    )
    .await;
}
async fn initial_selected_case(
    public_end: bool,
    algorithm: &str,
    transport: EndpointTransport,
    reference_kind: &str,
    http_first: bool,
) {
    initial_selected_signal_case(
        public_end,
        algorithm,
        transport,
        reference_kind,
        http_first,
        None,
    )
    .await;
}
async fn initial_selected_signal_case(
    public_end: bool,
    algorithm: &str,
    transport: EndpointTransport,
    reference_kind: &str,
    http_first: bool,
    signal: Option<&str>,
) {
    let ConfiguredInitial {
        f,
        peer,
        phone_credential,
        target_reference,
        ..
    } = configured_initial_profile(
        algorithm,
        Some(0),
        30,
        transport,
        signal.is_some(),
        signal != Some("missing-receive"),
    )
    .await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut room_input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    room_input.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation("initial-room", room_input)
        .await
        .unwrap();
    let caller = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.client.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let target = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let request = connect_protocol::session_control::Request {
        operation_id: "public-initial-invite".into(),
        conversation_id: room.id.clone(),
        session_id: "native-session".into(),
        by_participant: Some(caller),
        expected_revision: None,
        action: connect_protocol::session_control::Action::Invite {
            participants: vec![match reference_kind {
                "uri" => target_reference.clone(),
                "identity" => f.peer.identity_id.clone(),
                _ => target.clone(),
            }],
            medium: "voice".into(),
            intent: "call".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    let mut http = if reference_kind != "participant" {
        Some(
            connect_client::canonical::CanonicalHttpClient::open(canonical_http_config(&f))
                .await
                .unwrap(),
        )
    } else {
        None
    };
    let receipt = if http_first {
        http.as_mut()
            .unwrap()
            .session_command(request.clone())
            .await
            .unwrap()
    } else {
        client.session_command(request.clone()).await.unwrap()
    };
    if let Some(http) = http.as_mut() {
        assert_eq!(
            http.session_command(request.clone()).await.unwrap(),
            receipt
        );
        assert_eq!(
            client.session_command(request.clone()).await.unwrap(),
            receipt
        );
        let mut changed = request.clone();
        let connect_protocol::session_control::Action::Invite { participants, .. } =
            &mut changed.action
        else {
            unreachable!()
        };
        *participants = vec![target.clone()];
        assert!(
            client.session_command(changed).await.is_err(),
            "original reference is part of immutable intent"
        );
    }
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let admission_deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        let state:Option<String>=db.query_row("SELECT o.state FROM operations o JOIN initial_telephone_operations i ON i.operation_record_id=o.record_id",[],|r|r.get(0)).optional().unwrap();
        if state.as_deref() == Some("completed") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < admission_deadline,
            "actual initial admission did not complete: {state:?}"
        );
        assert!(
            !matches!(state.as_deref(), Some("failed" | "unknown" | "cancelled")),
            "initial call failed: {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(peer.unique(), 1);
    assert_eq!(db.query_row("SELECT count(*) FROM initial_telephone_answers WHERE accepted=1 AND connected_at IS NOT NULL AND retired_at IS NULL",[],|r|r.get::<_,u64>(0)).unwrap(),1);
    assert_eq!(db.query_row("SELECT state FROM session_participants WHERE session_id='native-session' AND participant_id=?1",[&target],|r|r.get::<_,String>(0)).unwrap(),"present");
    client.session_command(request.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(peer.unique(), 1);
    assert!(peer.methods.lock().unwrap().contains(&Method::Ack));
    // The same canonical Core now admits an actual signed native endpoint and
    // routes marked PCMU through the guarded initial telephone controller.
    ready_endpoint(&f).await;
    let answer = negotiate_named(
        &mut client,
        &room.id,
        "initial-native-offer",
        "initial-native",
        "initial-native-audio",
    )
    .await;
    wait_native_operation(&f, &f.client.credential, &room.id, "initial-native-offer").await;
    assert_eq!(db.query_row("SELECT c.state FROM connections c JOIN operations o ON o.connection_id=c.id JOIN initial_telephone_operations i ON i.operation_record_id=o.record_id",[],|r|r.get::<_,String>(0)).unwrap(),"ready");
    let selected = {
        #[cfg(feature = "test-support")]
        {
            if signal == Some("subscription-binding-busy") {
                subscriptions::binding_busy(&f, &mut client, &room.id).await;
                true
            } else {
                false
            }
        }
        #[cfg(not(feature = "test-support"))]
        {
            false
        }
    };
    if !selected {
        stream_control(
            &mut client,
            &room.id,
            "initial-native",
            "initial-select-phone",
            1,
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":"telephone-audio"}]}),
        )
        .await;
    }
    #[cfg(feature = "test-support")]
    if signal == Some("subscription-rehearsal") {
        subscriptions::replay(&f, &mut client, &room.id).await;
    }
    let handle = answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let mut native = [Peer {
        client,
        config: Some(f.client.clone()),
        identity: f.client.identity_id.clone(),
        participant: room
            .participants
            .iter()
            .find(|p| p.identity_id == f.client.identity_id)
            .unwrap()
            .participant_id
            .clone(),
        id: "initial-native".into(),
        handle,
        clock: tokio::time::Instant::now(),
        sequence: 0,
        live: true,
    }];
    #[cfg(feature = "test-support")]
    let registration = if signal == Some("registration-held") {
        let runtime_id: String = db
            .query_row(
                "SELECT runtime_connection_id FROM initial_telephone_operations",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let held = hold_sip_registration(&f, runtime_id.clone()).await;
        let before = f
            .server
            .service
            .initial_sip_watcher_turns_for_test(&runtime_id)
            .unwrap();
        Some((held, runtime_id, before, std::time::Instant::now()))
    } else {
        None
    };
    sip_native_duplex(&peer, &mut native, 0, "initial-public-native-duplex").await;
    #[cfg(feature = "test-support")]
    if signal == Some("native-cut-held-ready") {
        use futures_util::FutureExt;
        use std::panic::AssertUnwindSafe;
        let outcome = AssertUnwindSafe(native_cut::exercise(&f, &peer, &mut native[0], &room.id))
            .catch_unwind()
            .await;
        // This case owns a retired original and a separately joined successor.
        // It must never continue through the old client's command/media checks.
        native[0].client.close();
        f.server.shutdown().await.unwrap();
        if let Err(failure) = outcome {
            std::panic::resume_unwind(failure);
        }
        assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
        return;
    }
    #[cfg(feature = "test-support")]
    if matches!(
        signal,
        Some(
            "mixed-credential-refresh" | "mixed-credential-reduced" | "mixed-credential-begin-busy"
        )
    ) {
        use futures_util::FutureExt;
        use std::panic::AssertUnwindSafe;
        let result = AssertUnwindSafe(async {
            if signal == Some("mixed-credential-begin-busy") {
                subscriptions::credential_refresh::begin_busy(&f, &peer, &mut native[0]).await;
            } else {
                subscriptions::credential_refresh::exercise(
                    &f,
                    &peer,
                    &mut native[0],
                    &room.id,
                    &phone_credential,
                    signal == Some("mixed-credential-reduced"),
                )
                .await;
            }
        })
        .catch_unwind()
        .await;
        let [native] = native;
        let (client, server) = tokio::join!(native.client.shutdown(), f.server.shutdown());
        let mut peer = peer;
        peer.task.abort();
        let sip = (&mut peer.task).await;
        if let Err(problem) = result {
            eprintln!("mixed credential fixture shutdown: client={client:?}, server={server:?}, sip={sip:?}");
            std::panic::resume_unwind(problem);
        }
        client.unwrap();
        server.unwrap();
        assert!(sip.unwrap_err().is_cancelled());
        assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
        return;
    }
    #[cfg(feature = "test-support")]
    let held_writer_observation = if signal == Some("matching-store-writer") {
        subscriptions::scoped_writer_case(&f, &room.id, &peer, &mut native[0]).await
    } else {
        Ok(())
    };
    #[cfg(feature = "test-support")]
    if let Some(((release, holder), runtime_id, before, started)) = registration {
        let after = f
            .server
            .service
            .initial_sip_watcher_turns_for_test(&runtime_id)
            .unwrap();
        eprintln!(
            "Initial SIP original watcher and duplex under registration and mapping writers: elapsed_ms={} watcher_turns={}",
            started.elapsed().as_millis(),
            after.saturating_sub(before),
        );
        assert!(
            after.saturating_sub(before) >= 2,
            "initial SIP watcher did not advance twice while both writers were held"
        );
        release.send(()).unwrap();
        holder.await.unwrap();
        subscriptions::assert_receive_projection_settled(
            &db,
            &request.operation_id,
            &native[0].participant,
        )
        .await;
        assert_eq!(peer.unique(), 1);
    }
    if signal == Some("received-primary") {
        received::private_primary::exercise(f, peer, native, &room.id, algorithm).await;
        return;
    }
    if signal == Some("received-retained") {
        received::retained::exercise(f, peer, native, &room.id, algorithm).await;
        return;
    }
    if signal == Some("received-private") {
        received::privacy::exercise(f, peer, native, &room.id, algorithm).await;
        return;
    }
    if signal == Some("received-outcome-restart") {
        received::restart::exercise(f, peer, native, &room.id, algorithm).await;
        return;
    }
    if signal == Some("received-fanout") {
        received::fanout::exercise(&f, &peer, &mut native[0], &room.id, algorithm).await;
    }
    if signal == Some("received-custody") {
        received::exercise(&f, &peer, &mut native[0], &room.id, algorithm).await;
    }
    if signal == Some("received-rejected-timing") {
        received::rejected_timing(&f, &peer, &mut native[0], &room.id, algorithm).await;
    }
    if signal == Some("received-authority") {
        received::authority::exercise(
            &f,
            &peer,
            &mut native,
            &room.id,
            &phone_credential,
            algorithm,
        )
        .await;
    }
    if signal == Some("received-outcome-recovery") {
        received::outcomes::exercise(
            &f,
            &peer,
            &mut native[0],
            &room.id,
            &phone_credential,
            algorithm,
        )
        .await;
    }
    if let Some(method) = signal.filter(|v| {
        !matches!(
            *v,
            "subscription-binding-busy"
                | "subscription-rehearsal"
                | "registration-held"
                | "matching-store-writer"
                | "received-custody"
                | "received-rejected-timing"
                | "received-authority"
                | "received-outcome-recovery"
                | "received-fanout"
        )
    }) {
        if method.starts_with("signal-only-") {
            dtmf::signal_only(&f, &peer, &mut native, &phone_credential).await;
        }
        peer.reject_info.store(
            method == "info-refusal",
            std::sync::atomic::Ordering::Release,
        );
        dtmf::exercise(
            &f,
            &peer,
            &mut native[0].client,
            &room.id,
            algorithm,
            method,
        )
        .await;
        if method == "info-refusal" {
            peer.reject_info
                .store(false, std::sync::atomic::Ordering::Release);
            peer.info.lock().unwrap().clear();
            dtmf::exercise(
                &f,
                &peer,
                &mut native[0].client,
                &room.id,
                algorithm,
                "info",
            )
            .await;
            assert_eq!(db.query_row("SELECT count(DISTINCT g.frame_id) FROM native_dtmf_gateways g JOIN operations o ON o.record_id=g.operation_record_id WHERE o.operation_id IN ('native-sip-info-refusal','native-sip-info') AND g.attempted=1",[],|r|r.get::<_,u64>(0)).unwrap(),2);
        }
    }
    if reference_kind != "participant" {
        gateways::capture(
            &f,
            &peer,
            &mut native[0].client,
            &request,
            &receipt,
            algorithm,
            &target_reference,
            reference_kind,
            http_first,
        )
        .await;
    }
    if public_end {
        let actor = f.server.store.authenticate(&f.client.credential).unwrap();
        let session = f
            .server
            .store
            .session_view(&actor.credential_id, &room.id, "native-session")
            .unwrap();
        native[0]
            .client
            .session_command(connect_protocol::session_control::Request {
                operation_id: "public-initial-end".into(),
                conversation_id: room.id.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(session.topology_revision),
                action: connect_protocol::session_control::Action::End {
                    reason_code: 1000,
                    reason: "complete".into(),
                },
            })
            .await
            .unwrap();
        until(||db.query_row("SELECT count(*) FROM connections c JOIN operations o ON o.connection_id=c.id JOIN initial_telephone_operations i ON i.operation_record_id=o.record_id WHERE c.state='retired' AND c.generation=2",[],|r|r.get::<_,u64>(0)).unwrap()==1).await;
    }
    native[0].client.close();

    f.server.shutdown().await.unwrap();
    #[cfg(feature = "test-support")]
    if let Err(failure) = held_writer_observation {
        std::panic::resume_unwind(failure);
    }
    assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM initial_telephone_answers WHERE retired_at IS NOT NULL",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    BeforeStart,
    RingingEnd,
    RingingRevoke,
    Deadline,
    Codec,
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_refusal_before_allocation_does_not_poison_drain() {
    refusal_case(Refusal::BeforeStart).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_public_end_while_ringing_cancels_exact_dialog() {
    refusal_case(Refusal::RingingEnd).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_revocation_while_ringing_preserves_uncertainty_and_cleans_up()
{
    refusal_case(Refusal::RingingRevoke).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_no_answer_deadline_replay_never_redials() {
    refusal_case(Refusal::Deadline).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_codec_refusal_preserves_answer_without_acceptance() {
    refusal_case(Refusal::Codec).await;
}
async fn refusal_case(mode: Refusal) {
    let ConfiguredInitial {
        f,
        peer,
        phone_credential,
        ..
    } = configured_initial(
        if mode == Refusal::Codec {
            Some(8)
        } else {
            None
        },
        if mode == Refusal::Deadline { 3 } else { 5 },
    )
    .await;
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    if mode == Refusal::BeforeStart {
        f.server.store.revoke(&admin, &phone_credential).unwrap();
    }
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation("refusal-room", input)
        .await
        .unwrap();
    let target = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let request = connect_protocol::session_control::Request {
        operation_id: "public-initial-refusal".into(),
        conversation_id: room.id.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: None,
        action: connect_protocol::session_control::Action::Invite {
            participants: vec![target.clone()],
            medium: "voice".into(),
            intent: "call".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    client.session_command(request.clone()).await.unwrap();
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    if mode == Refusal::BeforeStart {
        // The host has already been proven by the positive cases. Let this
        // ordinary queued notification execute before closing its intake.
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(peer.unique(), 0);
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM initial_telephone_operations",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
        client.session_command(request).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        client.close();
        f.server
            .shutdown()
            .await
            .expect("a pre-allocation policy refusal owns no uncertain Core work");
        assert_eq!(peer.unique(), 0);
        return;
    }
    until(|| peer.unique() == 1).await;
    let binding: (String, String) = db
        .query_row(
            "SELECT runtime_connection_id,sip_call_id FROM initial_telephone_operations",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    if mode == Refusal::RingingEnd {
        let actor = f.server.store.authenticate(&f.client.credential).unwrap();
        let view = f
            .server
            .store
            .session_view(&actor.credential_id, &room.id, "native-session")
            .unwrap();
        client
            .session_command(connect_protocol::session_control::Request {
                operation_id: "end-ringing".into(),
                conversation_id: room.id.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(view.topology_revision),
                action: connect_protocol::session_control::Action::End {
                    reason_code: 1000,
                    reason: "cancel ringing".into(),
                },
            })
            .await
            .unwrap();
    } else if mode == Refusal::RingingRevoke {
        f.server.store.revoke(&admin, &phone_credential).unwrap();
    }
    until(||db.query_row("SELECT count(*) FROM connections c JOIN operations o ON o.connection_id=c.id JOIN initial_telephone_operations i ON i.operation_record_id=o.record_id WHERE c.state='retired'",[],|r|r.get::<_,u64>(0)).unwrap()==1).await;
    assert_eq!(db.query_row("SELECT count(*) FROM initial_telephone_answers WHERE accepted=1 OR connected_at IS NOT NULL",[],|r|r.get::<_,u64>(0)).unwrap(),0);
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM journal WHERE kind='connection_ready'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    if mode == Refusal::Codec {
        assert_eq!(db.query_row("SELECT count(*) FROM initial_telephone_answers WHERE accepted=0 AND retired_at IS NOT NULL AND codec='g.711-a'",[],|r|r.get::<_,u64>(0)).unwrap(),1);
        assert_eq!(
            db.query_row(
                "SELECT state FROM external_operation_effects WHERE compensates_effect_id IS NULL",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "confirmed"
        );
        assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
    } else {
        assert_eq!(
            db.query_row("SELECT count(*) FROM initial_telephone_answers", [], |r| {
                r.get::<_, u64>(0)
            })
            .unwrap(),
            0
        );
        assert_eq!(
            db.query_row(
                "SELECT state FROM external_operation_effects WHERE compensates_effect_id IS NULL",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "unknown"
        );
        assert!(peer.methods.lock().unwrap().contains(&Method::Cancel));
        assert!(!peer.methods.lock().unwrap().contains(&Method::Bye));
    }
    assert_eq!(db.query_row("SELECT count(*) FROM external_operation_effects WHERE compensates_effect_id IS NOT NULL AND state='confirmed'",[],|r|r.get::<_,u64>(0)).unwrap(),1);
    // Replay the original public invitation. Ended Sessions may refuse current
    // access; either response must retain the original once-only attempt.
    let _ = client.session_command(request).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let after: (String, String) = db
        .query_row(
            "SELECT runtime_connection_id,sip_call_id FROM initial_telephone_operations",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(binding, after);
    assert_eq!(peer.unique(), 1);
    client.close();
    f.server
        .shutdown()
        .await
        .expect("settled original resources and terminal replay drain cleanly");
}

/// How the callee ends an outbound call before answering.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum UnansweredEnd {
    Busy,
    NoAnswer,
    CancelWhileRinging,
}
// Ported from gate3_sip_media's
// sdk_sip_busy_cancel_and_no_answer_have_stable_terminal_states, which dialled
// through the refused legacy sip_dial and read sip_status. On the canonical
// API the Invite completes at once; the phone leg is the caller's own child
// connection.offer operation, read here with public operation.get. Busy and
// no-answer end failed; cancel while ringing ends cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_busy_ends_failed_in_public_status() {
    unanswered_public_status_case(UnansweredEnd::Busy).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_no_answer_ends_failed_in_public_status() {
    unanswered_public_status_case(UnansweredEnd::NoAnswer).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_cancel_while_ringing_ends_cancelled_in_public_status() {
    unanswered_public_status_case(UnansweredEnd::CancelWhileRinging).await;
}
async fn unanswered_public_status_case(mode: UnansweredEnd) {
    let ConfiguredInitial { f, peer, .. } =
        configured_initial(None, if mode == UnansweredEnd::NoAnswer { 3 } else { 30 }).await;
    if mode == UnansweredEnd::Busy {
        peer.reject_invite
            .store(true, std::sync::atomic::Ordering::Release);
    }
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation("unanswered-room", input)
        .await
        .unwrap();
    let target = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let invite = connect_protocol::session_control::Request {
        operation_id: "public-unanswered-invite".into(),
        conversation_id: room.id.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: None,
        action: connect_protocol::session_control::Action::Invite {
            participants: vec![target.clone()],
            medium: "voice".into(),
            intent: "call".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    };
    client.session_command(invite).await.unwrap();
    let scope = || CommandScope {
        conversation_id: Some(room.id.clone()),
        ..Default::default()
    };
    let parent = serde_json::to_value(
        client
            .operation_get("public-unanswered-invite", scope())
            .await
            .unwrap(),
    )
    .unwrap();
    let parent_record = parent["record_id"].as_str().unwrap().to_owned();
    let leg = format!(
        "tinit_{}",
        hex::encode(<sha2::Sha256 as sha2::Digest>::digest(format!("{parent_record}\0{target}")))
    );
    until(|| peer.unique() == 1).await;
    if mode == UnansweredEnd::CancelWhileRinging {
        let actor = f.server.store.authenticate(&f.client.credential).unwrap();
        let view = f
            .server
            .store
            .session_view(&actor.credential_id, &room.id, "native-session")
            .unwrap();
        client
            .session_command(connect_protocol::session_control::Request {
                operation_id: "public-unanswered-end".into(),
                conversation_id: room.id.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(view.topology_revision),
                action: connect_protocol::session_control::Action::End {
                    reason_code: 1000,
                    reason: "cancel ringing".into(),
                },
            })
            .await
            .unwrap();
    }
    let expected = if mode == UnansweredEnd::CancelWhileRinging {
        "cancelled"
    } else {
        "failed"
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let settled = loop {
        let value = serde_json::to_value(client.operation_get(&leg, scope()).await.unwrap())
            .unwrap();
        if matches!(
            value["state"].as_str(),
            Some("completed" | "failed" | "cancelled" | "unknown" | "interrupted")
        ) {
            break value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{mode:?} phone leg did not settle: {value}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(settled["state"], expected, "{mode:?}: {settled}");
    if mode == UnansweredEnd::NoAnswer {
        // Ruling D2: a deadline fails as expired.
        assert_eq!(settled["problem"]["code"], "expired", "{settled}");
    }
    // Stable: a later read reports the same terminal state.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let again = serde_json::to_value(client.operation_get(&leg, scope()).await.unwrap()).unwrap();
    assert_eq!(again["state"], settled["state"], "{mode:?}");
    assert_eq!(peer.unique(), 1, "{mode:?} redialled");
    client.close();
}
