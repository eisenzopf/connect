//! Actual signed public Session invite, configured initial agent and UDP SIP answer.
use super::*;
#[path = "initial/activation.rs"]
mod activation;
#[path = "initial/after_end.rs"]
mod after_end;
#[path = "initial/answer.rs"]
mod answer;
#[path = "initial/dtmf.rs"]
mod dtmf;
#[path = "initial/gateways.rs"]
mod gateways;
#[path = "initial/handoff.rs"]
mod handoff;
#[path = "initial/journal.rs"]
pub(super) mod journal;
#[path = "initial/lost_packet.rs"]
mod lost_packet;
#[path = "initial/membership.rs"]
mod membership;
#[cfg(feature = "test-support")]
#[path = "initial/native_cut.rs"]
mod native_cut;
#[path = "initial/original_receiver.rs"]
mod original_receiver;
#[cfg(feature = "test-support")]
#[path = "initial/own_phone.rs"]
mod own_phone;
#[path = "initial/private_candidate.rs"]
mod private_candidate;
#[path = "initial/received.rs"]
mod received;
#[cfg(unix)]
#[path = "initial/remote.rs"]
mod remote;
#[cfg(feature = "test-support")]
#[path = "initial/session_start.rs"]
mod session_start;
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
        f.server
            .service
            .provision_identity_durable_keys(&identity_id)
            .await
            .unwrap();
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
    f.server
        .service
        .provision_identity_durable_keys(&route_owner)
        .await
        .unwrap();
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
        release_unanswered: false,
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
            carrier_networks: Default::default(),
            media_bind_ip: None,
            advertised: None,
            media_public_ip: None,
            bind: std::net::UdpSocket::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap(),
            media_port_start: media_ports(2).0,
            media_port_end: media_ports(2).1,
            outbound: None,
            routes: vec![],
            initial: vec![policy],
            unanswered_check: Vec::new(),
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
    let configured = configured_initial_profile(
        algorithm,
        Some(0),
        30,
        transport,
        signal.is_some(),
        signal != Some("missing-receive"),
    )
    .await;
    #[cfg(feature = "test-support")]
    let (configured, own_phone) = own_phone::provide(configured, signal).await;
    let (configured, rings) = if signal.is_some_and(handoff::stopped::another_phone_rings) {
        let (configured, phone, identity) = dtmf::fanout::second_phone(configured).await;
        // Nobody picks it up before the test does.
        phone
            .unattended
            .store(true, std::sync::atomic::Ordering::Release);
        (configured, Some((phone, identity)))
    } else {
        (configured, None)
    };
    let ConfiguredInitial {
        f,
        peer,
        phone_credential,
        target_reference,
        ..
    } = configured;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut identities = vec![f.peer.identity_id.clone()];
    identities.extend(rings.iter().map(|(_, identity)| identity.clone()));
    let mut room_input = connect_client::conversations::CreateRequest::persistent(identities);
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
    let mut participants = vec![match reference_kind {
        "uri" => target_reference.clone(),
        "identity" => f.peer.identity_id.clone(),
        _ => target.clone(),
    }];
    if let Some((_, identity)) = &rings {
        let second = room
            .participants
            .iter()
            .find(|p| p.identity_id == *identity);
        participants.push(second.unwrap().participant_id.clone());
    }
    // Everyone who may hear the phone is named by the invitation that dials it.
    let handoff = handoff::case(signal);
    let with_cameras = signal == Some(handoff::WATCHES_SOMEBODY);
    let named = match handoff {
        Some((_, handoff::Way::ToALaterGuest)) => vec![],
        Some((_, way)) if way.beside_others() => vec![
            ("phone-handoff-listener", IdentityKind::Human),
            ("phone-handoff-person", IdentityKind::Human),
        ],
        Some((_, handoff::Way::Later(_))) => vec![
            ("phone-handoff-colleague", IdentityKind::Human),
            ("phone-handoff-person", IdentityKind::Human),
        ],
        Some((handoff::From::Agent, _)) => vec![("phone-handoff-person", IdentityKind::Human)],
        Some((handoff::From::Ai, _)) => vec![
            ("phone-handoff-ai", IdentityKind::Ai),
            ("phone-handoff-person", IdentityKind::Human),
        ],
        None if signal == Some("received-private") => {
            vec![("received-private-candidate", IdentityKind::Human)]
        }
        None => vec![],
    };
    let mut receivers = Vec::new();
    for (index, (name, kind)) in named.into_iter().enumerate() {
        let receiver = original_receiver::add(
            &f,
            &mut client,
            &room.id,
            room.revision + index as u64,
            name,
            kind,
            |identity| {
                let scope = if handoff.is_some() {
                    handoff::scope()
                } else {
                    received::privacy::signal_scope()
                };
                let capabilities = if with_cameras {
                    vec!["audio".into(), "video".into()]
                } else {
                    vec!["audio".into()]
                };
                party_with_scope(&f, identity, 152 + index, capabilities, scope)
            },
        )
        .await;
        participants.push(receiver.participant.clone());
        receivers.push(receiver);
    }
    // A phone with another codec can only join a call that offered it.
    let codecs = if signal == Some(own_phone::PCMA) {
        vec!["g.711-mu", "g.711-a"]
    } else {
        vec!["g.711-mu"]
    };
    let mut capabilities = json!({"audio": codecs});
    if with_cameras {
        capabilities["video"] = json!(["vp8"]);
    }
    let request = connect_protocol::session_control::Request {
        operation_id: "public-initial-invite".into(),
        conversation_id: room.id.clone(),
        session_id: "native-session".into(),
        by_participant: Some(caller),
        expected_revision: None,
        action: connect_protocol::session_control::Action::Invite {
            participants,
            medium: if with_cameras { "voice+video" } else { "voice" }.into(),
            intent: "call".into(),
            capabilities,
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
    let another = rings.is_some();
    let admission = journal::Admission::arm_beside(&f, &room.id, &request.session_id, another);
    let mut caller_requests = Vec::new();
    let receipt = if http_first {
        http.as_mut()
            .unwrap()
            .session_command(request.clone())
            .await
            .unwrap()
    } else {
        let signed = signed_invite(&mut client, &request).await;
        for receiver in &mut receivers {
            original_receiver::invited(receiver, &request, &signed.record).await;
        }
        caller_requests.push(signed.request);
        signed.receipt
    };
    if let Some(http) = http.as_mut() {
        assert_eq!(
            http.session_command(request.clone()).await.unwrap(),
            receipt
        );
        let signed = signed_invite(&mut client, &request).await;
        caller_requests.push(signed.request);
        assert_eq!(signed.receipt, receipt);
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
    let connected = admission.wait(&db, false).await;
    assert_eq!(peer.unique(), 1);
    // The Session host owns appearances. Bind its live Session and the
    // original target epoch to the observed, connected public answer.
    let actor = f.server.store.authenticate(&f.client.credential).unwrap();
    let session = unless_busy(|| {
        f.server
            .store
            .session_view(&actor.credential_id, &room.id, &request.session_id)
    })
    .unwrap();
    assert!(matches!(
        session.state.as_str(),
        "accepted" | "ready" | "active"
    ));
    let appearance = f
        .server
        .store
        .membership_snapshot(&actor.credential_id, &room.id)
        .unwrap()
        .participants
        .into_iter()
        .find(|member| member.active && member.participant_id == target)
        .unwrap();
    assert_eq!(appearance.identity_id, f.peer.identity_id);
    assert_eq!(connected.participant, appearance.participant_id);
    assert_eq!(connected.epoch, appearance.membership_epoch);
    // The phone answered, and the app that invited hears it unasked. Whoever
    // asks again hears the recorded answer.
    let accepted = json!({"audio":["g.711-mu"]});
    acceptance_relay(&mut client, &request, &target, &accepted, caller_requests).await;
    let replay = signed_invite(&mut client, &request).await;
    assert_eq!(replay.receipt, receipt);
    acceptance_relay(
        &mut client,
        &request,
        &target,
        &accepted,
        vec![replay.request.clone()],
    )
    .await;
    // A handoff brings its people in later. The Session starts only when
    // everyone who accepted is connected.
    if handoff.is_none() {
        for receiver in &mut receivers {
            original_receiver::accept(&f, &mut client, receiver, &request, replay.request.clone())
                .await;
        }
    }
    assert_eq!(peer.unique(), 1);
    // The phone's answer is acknowledged by the call's own worker. Nothing
    // above waits for that, so wait for it here, with a limit.
    until(|| peer.methods.lock().unwrap().contains(&Method::Ack)).await;
    assert_eq!(peer.unique(), 1);
    if signal == Some("received-outcome-restart") {
        received::restart::before_native_offer(&peer, &db).await;
    }
    // The same canonical Core now admits an actual signed native endpoint and
    // routes marked PCMU through the guarded initial telephone controller.
    ready_endpoint(&f).await;
    // Each receiver's offer snapshots its eligible audience. The retained
    // sibling must already be an accepted member of the public Session.
    #[cfg(feature = "test-support")]
    let retained = if signal == Some("native-cut-held-ready") {
        Some(enroll(&f, &mut client, &room.id, "sip-cut-retained", 460, true).await)
    } else {
        None
    };
    let answer = if with_cameras {
        let voice = json!([{"id":"initial-native-audio","kind":"audio","direction":"sendrecv",
            "codec_preferences":["g.711-mu"]}]);
        let (operation, line) = ("initial-native-offer", "initial-native");
        crate::canonical_native_connections::negotiate_av(
            &mut client,
            &room.id,
            operation,
            line,
            voice,
        )
        .await
    } else {
        negotiate_named(
            &mut client,
            &room.id,
            "initial-native-offer",
            "initial-native",
            "initial-native-audio",
        )
        .await
    };
    wait_native_operation(&f, &f.client.credential, &room.id, "initial-native-offer").await;
    assert!(!admission.read(&db).unwrap().retired);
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
        let runtime_id = connected.runtime.clone();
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
    if lost_packet::exercise(signal, &peer, &mut native).await {
        f.server.shutdown().await.unwrap();
        return;
    }
    #[cfg(feature = "test-support")]
    if own_phone.is_some() && handoff.is_none() {
        let [person] = native;
        own_phone::exercise(f, peer, own_phone.unwrap(), person, &room.id, &target).await;
        return;
    }
    #[cfg(feature = "test-support")]
    if let Some(then) = native_cut::Then::case(signal) {
        use futures_util::FutureExt;
        use std::panic::AssertUnwindSafe;
        let [mut person] = native;
        let outcome = AssertUnwindSafe(native_cut::beside_a_phone(
            &f,
            &peer,
            &mut person,
            &room.id,
            then,
        ))
        .catch_unwind()
        .await;
        person.client.close();
        let drain = tokio::time::timeout(Duration::from_secs(30), f.server.shutdown()).await;
        if let Err(failure) = outcome {
            std::panic::resume_unwind(failure);
        }
        drain.expect("the server drains").unwrap();
        return;
    }
    #[cfg(feature = "test-support")]
    if let Some(retained) = retained {
        use futures_util::FutureExt;
        use std::panic::AssertUnwindSafe;
        let outcome = tokio::time::timeout(
            Duration::from_secs(60),
            AssertUnwindSafe(native_cut::exercise(
                &f,
                &peer,
                &mut native[0],
                retained,
                &room.id,
            ))
            .catch_unwind(),
        )
        .await;
        // A refused Start cannot deliver another callback. Bound draining as
        // well as media observation, without masking the original failure.
        native[0].client.close();
        let drain = tokio::time::timeout(Duration::from_secs(30), f.server.shutdown()).await;
        if let Err(failure) = outcome.expect("native SIP cut exceeded the fixture deadline") {
            std::panic::resume_unwind(failure);
        }
        drain
            .expect("native SIP cut shutdown exceeded the drain deadline")
            .unwrap();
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
            subscriptions::credential_refresh::exercise(
                &f,
                &peer,
                &mut native[0],
                &room.id,
                &phone_credential,
                &connected.runtime,
                signal == Some("mixed-credential-reduced"),
                signal == Some("mixed-credential-begin-busy"),
            )
            .await;
            assert_eq!(
                admission.read(&db).as_ref(),
                Some(&connected),
                "rotating or revoking the native credential must leave the same SIP child live"
            );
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
        let turns = || {
            f.server
                .service
                .initial_sip_watcher_turns_for_test(&runtime_id)
                .unwrap()
        };
        // The watcher waits for events, so cause two commits while both
        // writers are held. Each must be answered by a turn of its own.
        for name in ["held-registration-first", "held-registration-second"] {
            let seen = turns();
            f.server.store.create_identity(name).unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while turns() == seen {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("a watcher turn for a commit under both held writers");
        }
        let after = turns();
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
            &f,
            &db,
            &request.operation_id,
            &native[0].participant,
        )
        .await;
        assert_eq!(peer.unique(), 1);
    }
    if let Some(case) = handoff {
        let [agent] = native;
        handoff::exercise(
            f,
            peer,
            agent,
            receivers,
            &target,
            &room.id,
            case,
            (own_phone, rings.map(|(phone, _)| phone)),
        )
        .await;
        return;
    }
    if signal == Some("received-primary") {
        received::private_primary::exercise(f, &admission, peer, native, &room.id, algorithm).await;
        return;
    }
    if signal == Some("received-retained") {
        received::retained::exercise(f, &admission, peer, native, &room.id, algorithm).await;
        return;
    }
    if signal == Some("received-private") {
        received::privacy::exercise(
            f,
            &admission,
            peer,
            native,
            receivers.pop().unwrap(),
            &room.id,
            algorithm,
        )
        .await;
        return;
    }
    if signal == Some("received-outcome-restart") {
        received::restart::exercise(f, peer, native, &room.id, algorithm).await;
        return;
    }
    if signal == Some("received-waiting") {
        let native = &mut native[0];
        received::waiting::audio_beside_a_waiting_key_press(&f, &peer, native, &room.id).await;
        return;
    }
    if signal == Some("received-fanout") {
        received::fanout::exercise(&f, &peer, &mut native[0], &room.id, algorithm).await;
    }
    if signal == Some("received-custody") {
        received::exercise(&f, &peer, &mut native[0], &room.id, algorithm).await;
    }
    #[cfg(feature = "test-support")]
    if signal == Some(received::busy::SIGNAL) {
        received::busy::exercise(&f, &peer, &mut native[0]).await;
    }
    #[cfg(feature = "test-support")]
    if signal == Some(received::busy::SLOW) {
        received::busy::beside_a_slow_listener(&f, &peer, &mut native[0], &room.id).await;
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
            &admission,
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
                | "received-while-busy"
                | "received-beside-slow"
                | "received-rejected-timing"
                | "received-authority"
                | "received-outcome-recovery"
                | "received-fanout"
        )
    }) {
        let mut restored = None;
        if method.starts_with("signal-only-") {
            restored = Some(dtmf::signal_only(&f, &peer, &mut native, &phone_credential).await);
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
        if let Some(operations) = restored {
            dtmf::media_returns(&f, &peer, &mut native, &phone_credential, operations).await;
        }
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
            assert_eq!(db.query_row(signal_evidence!("SELECT count(DISTINCT g.frame_id) FROM sent_initial g JOIN signals o ON o.record_id=g.operation_record_id WHERE o.operation_id IN ('native-sip-info-refusal','native-sip-info') AND g.attempted=1"),[],|r|r.get::<_,u64>(0)).unwrap(),2);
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
        if signal.is_some() {
            after_end::key_from_the_phone_arrives(&peer, &mut native[0].client, &db).await;
        }
        let actor = f.server.store.authenticate(&f.client.credential).unwrap();
        let session = unless_busy(|| {
            f.server
                .store
                .session_view(&actor.credential_id, &room.id, "native-session")
        })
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
        admission.wait(&db, true).await;
        // The end fenced generation one; its cleanup made no third.
        after_end::retired_once_at_generation_two(&db, &connected);
        if signal.is_some() {
            after_end::keys_are_refused(&peer, &mut native[0].client, &room.id, &db).await;
        }
    }
    native[0].client.close();

    f.server.shutdown().await.unwrap();
    if public_end {
        after_end::retired_once_at_generation_two(&db, &connected);
    }
    #[cfg(feature = "test-support")]
    if let Err(failure) = held_writer_observation {
        std::panic::resume_unwind(failure);
    }
    assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
    assert!(admission.read(&db).unwrap().retired);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    BeforeStart,
    RingingEnd,
    RingingRevoke,
    Deadline,
    Codec,
    /// The phone rings and answers that it is busy.
    Busy,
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
/// Stands, with the cancel and the deadline cases beside it, for the old
/// `sdk_sip_busy_cancel_and_no_answer_have_stable_terminal_states`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_busy_phone_fails_once_without_cancel_bye_or_redial() {
    refusal_case(Refusal::Busy).await;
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
        assert_eq!(journal::attempt(&db), None);
        client.session_command(request).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(journal::attempt(&db), None);
        client.close();
        f.server
            .shutdown()
            .await
            .expect("a pre-allocation policy refusal owns no uncertain Core work");
        assert_eq!(peer.unique(), 0);
        return;
    }
    until(|| peer.unique() == 1).await;
    // The attempt is recorded before the wire carries it.
    let ringing = journal::attempt(&db).unwrap();
    assert!(journal::submitted_once(&db, &ringing.allocated.1));
    if mode == Refusal::RingingEnd {
        let actor = f.server.store.authenticate(&f.client.credential).unwrap();
        let view = unless_busy(|| {
            f.server
                .store
                .session_view(&actor.credential_id, &room.id, "native-session")
        })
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
    } else if mode == Refusal::Busy {
        until(|| peer.ringing.lock().unwrap().is_some()).await;
        peer.decline(StatusCode::BusyHere, "busy").await;
    }
    until(|| journal::attempt(&db).unwrap().retired.is_some()).await;
    let settled = journal::attempt(&db).unwrap();
    assert_eq!(settled.allocated, ringing.allocated);
    assert_eq!(settled.signals, 1);
    // Its cleanup is confirmed: this exact call is gone from the server.
    let proof = settled.retired.as_ref().unwrap();
    assert_eq!(proof["kind"], "owned-runtime-absent");
    assert_eq!(proof["runtime_connection_id"], ringing.allocated.0);
    assert_eq!(proof["call_id"], ringing.allocated.1);
    assert!(!settled.accepted && !settled.ready, "{settled:?}");
    // This phone answers a CANCEL with 487, so it has no call. The old test
    // still demanded "unknown" here; what a silent phone should give is open.
    assert_eq!(settled.state, "failed", "{settled:?}");
    if mode == Refusal::Codec {
        // The phone answered, with a format that nobody had offered.
        assert_eq!(settled.codec.as_deref(), Some("g.711-a"));
        assert!(settled.rejected);
        assert!(peer.methods.lock().unwrap().contains(&Method::Bye));
    } else if mode == Refusal::Busy {
        // The phone ended the dial itself: there is nothing to take back.
        assert_eq!(settled.codec, None);
        assert_eq!(proof["refused"], 486, "{proof}");
        assert!(peer.methods.lock().unwrap().contains(&Method::Ack));
        assert!(!peer.methods.lock().unwrap().contains(&Method::Cancel));
        assert!(!peer.methods.lock().unwrap().contains(&Method::Bye));
    } else {
        assert_eq!(settled.codec, None);
        assert!(peer.methods.lock().unwrap().contains(&Method::Cancel));
        assert!(!peer.methods.lock().unwrap().contains(&Method::Bye));
    }
    // Replay the original public invitation. Ended Sessions may refuse current
    // access; either response must retain the original once-only attempt.
    let _ = client.session_command(request).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(journal::attempt(&db), Some(settled));
    assert_eq!(peer.unique(), 1);
    client.close();
    f.server
        .shutdown()
        .await
        .expect("settled original resources and terminal replay drain cleanly");
}
