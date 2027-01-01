//! Which of a person's devices the server picks, over HTTP, and what a caller
//! of another tenant is told.
#![allow(clippy::unwrap_used)]
use connect_client::ClientConfig;
use connect_protocol::{provisioning::*, routing::*, Operation, Outcome, Response};
use connect_server::{cli::init, config::ServerConfig, runtime::RunningServer};
use connect_store::{EndpointObservation, ObservationSource, Scope};

/// Choosing a person's device over HTTP: the caller learns which device and
/// why, and never where it is. The provisioned addresses are private.
#[tokio::test]
async fn http_selects_current_participant_devices_and_never_shows_their_private_addresses() {
    let dir = tempfile::tempdir().unwrap();
    let directory = dir.path().join("state");
    init::initialize(&directory, true, "127.0.0.1:0".parse().unwrap()).unwrap();
    let start = || async {
        RunningServer::start_local(
            ServerConfig::load(&directory.join("server.toml")).unwrap(),
            Some("127.0.0.1:0".parse().unwrap()),
            false,
        )
        .await
        .unwrap()
    };
    let server = start().await;
    let admin = ClientConfig::load(&directory.join("operator.toml")).unwrap();
    let caller = ClientConfig::load(&directory.join("reviews.toml")).unwrap();
    let peer = ClientConfig::load(&directory.join("agent.toml")).unwrap();
    let expires = chrono::Utc::now().timestamp() + 600;
    let key = server
        .store
        .issue(
            &caller.identity_id,
            Scope::collaboration(vec![peer.identity_id.clone()]),
            expires,
        )
        .unwrap();
    let Outcome::Conversation(room) = server
        .store
        .execute(
            &key.id,
            &Operation::Create {
                request_id: "conversation".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![peer
                    .identity_id
                    .clone()]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let address = server.http_address.unwrap();
    // Every answer of this test passes through here, refusals included.
    let ask = |address: std::net::SocketAddr, token: String, ask: serde_json::Value| {
        let http = http.clone();
        async move {
            let response = http
                .post(format!("http://{address}/v1/operations"))
                .bearer_auth(token)
                .json(&ask)
                .send()
                .await
                .unwrap();
            let status = response.status().as_u16();
            let headers = format!("{:?}", response.headers());
            let text = response.text().await.unwrap();
            for secret in ["private-", "quic://", "route_id", "local-fixture-proof"] {
                assert!(
                    !text.contains(secret) && !headers.contains(secret),
                    "{secret} was shown: {status} {text}"
                );
            }
            (status, text)
        }
    };
    let route = |request: &ParticipantRouteRequest| {
        serde_json::to_value(Operation::ParticipantRoute {
            request: request.clone(),
        })
        .unwrap()
    };
    let chosen = |(status, text): (u16, String)| {
        assert_eq!(status, 200, "{text}");
        let response: Response = serde_json::from_str(&text).unwrap();
        let Outcome::ParticipantRoute(route) = response.result.unwrap() else {
            panic!("route: {text}")
        };
        route
    };
    let (status, text) = ask(
        address,
        key.token.clone(),
        serde_json::to_value(Operation::Capabilities {
            address: "connect:agent@local".into(),
            conversation_id: Some(room.id.clone()),
        })
        .unwrap(),
    )
    .await;
    assert_eq!(status, 200, "{text}");
    let Outcome::Capabilities(known) = serde_json::from_str::<Response>(&text)
        .unwrap()
        .result
        .unwrap()
    else {
        panic!("capabilities: {text}")
    };
    let participant_id = known.participant_id.unwrap();
    let mut endpoints = vec![];
    for (device, address) in [
        ("laptop", "quic://private-laptop.example:4433"),
        ("phone", "quic://private-phone.example:4433"),
    ] {
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = server
            .store
            .execute_provisioning(
                &admin.credential_id,
                ProvisioningCommand::Endpoint {
                    operation_id: format!("provision-{device}"),
                    identity_id: peer.identity_id.clone(),
                    device: DeviceSpec {
                        id: device.into(),
                        kind: "fixture".into(),
                        platform: "fixture".into(),
                    },
                    transport: EndpointTransport::Quic,
                    address: address.into(),
                    capabilities: vec!["audio".into()],
                    secret_ref: None,
                },
            )
            .unwrap()
        else {
            panic!("endpoint")
        };
        server
            .store
            .execute_provisioning(
                &admin.credential_id,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: format!("verify-{device}"),
                    endpoint_id: endpoint_id.clone(),
                    expected_revision: 0,
                    evidence_ref: "local-fixture-proof".into(),
                },
            )
            .unwrap();
        endpoints.push(endpoint_id);
    }
    let observe = |endpoint: &str, sequence, state| {
        let now = chrono::Utc::now().timestamp();
        server.service.observe_endpoint(EndpointObservation {
            installation_id: server.store.installation_id().unwrap(),
            runtime_epoch: server.service.endpoint_observation_epoch().into(),
            endpoint_id: endpoint.into(),
            endpoint_revision: 1,
            sequence,
            observed_at: now,
            expires_at: now + 60,
            state,
            source: ObservationSource::LocalFixture,
        })
    };
    let mut request = ParticipantRouteRequest {
        conversation_id: room.id,
        participant_id,
        purpose: RoutePurpose::Session,
        direction: RouteDirection::Outgoing,
        media: vec![RouteMedium::Audio],
        transports: vec![EndpointTransport::Quic],
        preferred_device_id: Some("laptop".into()),
        failover: FailoverPolicy::None,
        reachability: ReachabilityPolicy::RequireFresh,
    };
    let unknown = chosen(ask(address, key.token.clone(), route(&request)).await);
    assert_eq!(unknown.reason, RouteReason::Unknown);
    assert!(unknown.selected.is_none());
    for endpoint in &endpoints {
        observe(endpoint, 1, EndpointReachability::Reachable)
            .await
            .unwrap();
    }
    let answer = ask(address, key.token.clone(), route(&request)).await;
    if let Some(path) = std::env::var_os("CONNECT_GATE6_ROUTING_SAMPLES") {
        let path = std::path::PathBuf::from(path);
        std::fs::create_dir_all(&path).unwrap();
        let body: serde_json::Value = serde_json::from_str(&answer.1).unwrap();
        std::fs::write(
            path.join("selected.json"),
            serde_json::to_vec_pretty(
                &serde_json::json!({"request":route(&request),"response":body}),
            )
            .unwrap(),
        )
        .unwrap();
    }
    let selected = chosen(answer).selected.unwrap();
    assert_eq!(selected.endpoint_id, endpoints[0]);
    assert_eq!(selected.device_id, "laptop");
    // The person asks about their own devices and is not shown them either.
    let own = server
        .store
        .issue(
            &peer.identity_id,
            Scope {
                operations: vec![
                    "resolve".into(),
                    "availability_get".into(),
                    "session_accept".into(),
                ],
                recipients: vec![],
            },
            expires,
        )
        .unwrap();
    let mut incoming = request.clone();
    incoming.direction = RouteDirection::Incoming;
    assert_eq!(
        chosen(ask(address, own.token, route(&incoming)).await)
            .selected
            .unwrap()
            .endpoint_id,
        endpoints[0]
    );
    // The caller cannot add a reachability assertion to the public request,
    // nor ask for the address by name.
    for (field, value) in [
        ("reachability", serde_json::json!("reachable")),
        ("include_address", serde_json::json!(true)),
    ] {
        let mut forged = route(&request);
        forged["request"][field] = value;
        let (status, text) = ask(address, key.token.clone(), forged).await;
        assert!((400..500).contains(&status), "{field}: {status} {text}");
    }
    observe(&endpoints[0], 2, EndpointReachability::Offline)
        .await
        .unwrap();
    let offline = chosen(ask(address, key.token.clone(), route(&request)).await);
    assert_eq!(offline.reason, RouteReason::Offline);
    assert!(offline.selected.is_none());
    request.failover = FailoverPolicy::OtherAvailableDevice;
    let other = chosen(ask(address, key.token.clone(), route(&request)).await);
    assert_eq!(other.selected.unwrap().endpoint_id, endpoints[1]);
    server.shutdown().await.unwrap();
    // Provisioning survives restart; ephemeral observation hints do not.
    let server = start().await;
    let restarted = ask(
        server.http_address.unwrap(),
        key.token.clone(),
        route(&request),
    )
    .await;
    assert_eq!(chosen(restarted).reason, RouteReason::Unknown);
    server.shutdown().await.unwrap();
}

/// One HTTP operation under a bearer credential: status and the answer.
async fn operation(
    http: &reqwest::Client,
    address: std::net::SocketAddr,
    token: &str,
    operation: &Operation,
) -> (u16, serde_json::Value) {
    let response = http
        .post(format!("http://{address}/v1/operations"))
        .bearer_auth(token)
        .json(operation)
        .send()
        .await
        .unwrap();
    (response.status().as_u16(), response.json().await.unwrap())
}

#[tokio::test]
async fn a_person_of_another_tenant_is_refused_through_the_server_even_with_wildcard_recipients() {
    let dir = tempfile::tempdir().unwrap();
    let directory = dir.path().join("state");
    init::initialize(&directory, true, "127.0.0.1:0".parse().unwrap()).unwrap();
    let server = RunningServer::start_local(
        ServerConfig::load(&directory.join("server.toml")).unwrap(),
        Some("127.0.0.1:0".parse().unwrap()),
        false,
    )
    .await
    .unwrap();
    let address = server.http_address.unwrap();
    let admin = ClientConfig::load(&directory.join("operator.toml")).unwrap();
    let caller = ClientConfig::load(&directory.join("reviews.toml")).unwrap();
    let expires = chrono::Utc::now().timestamp() + 600;
    // The caller may reach every recipient its tenant has.
    let key = server
        .store
        .issue(
            &caller.identity_id,
            Scope::collaboration(vec!["*".into()]),
            expires,
        )
        .unwrap();
    // No command creates a second tenant, so the fixture registers its person.
    let foreign = server
        .store
        .create_identity_in_tenant_for_test("foreigner", "tnt_other")
        .unwrap()
        .id;
    let foreign_key = server
        .store
        .issue(&foreign, Scope::collaboration(vec!["*".into()]), expires)
        .unwrap();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let asks = |address: &str, identity: &str| {
        vec![
            Operation::Resolve {
                address: address.into(),
            },
            Operation::Capabilities {
                address: address.into(),
                conversation_id: None,
            },
            Operation::AvailabilityGet {
                identity_id: identity.into(),
            },
        ]
    };
    for ask in asks("connect:foreigner@local", &foreign) {
        let (status, body) = operation(&http, address, &key.token, &ask).await;
        assert_eq!(
            (status, &body["result"]["Err"]["code"]),
            (403, &serde_json::json!("forbidden")),
            "{ask:?}: {body}"
        );
    }
    // The other tenant's own person is answered about itself: the person
    // exists, and only the tenant boundary refuses the caller.
    let (status, body) = operation(
        &http,
        address,
        &foreign_key.token,
        &Operation::Resolve {
            address: "connect:foreigner@local".into(),
        },
    )
    .await;
    assert_eq!(status, 200, "{body}");
    // And the same asks about a person of the caller's tenant are answered.
    let peer = ClientConfig::load(&directory.join("agent.toml")).unwrap();
    for ask in asks("connect:agent@local", &peer.identity_id) {
        let (status, body) = operation(&http, address, &key.token, &ask).await;
        assert_eq!(status, 200, "{ask:?}: {body}");
    }
    // A voice route is bound by the operator's command, which calls this
    // function on the installation; no listener offers it. An operator
    // credential names every recipient, and still binds nothing to a
    // Conversation of another tenant.
    let Outcome::Conversation(foreign_room) = server
        .store
        .execute(
            &foreign_key.id,
            &Operation::Create {
                request_id: "foreign".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![]),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    let foreign_room = foreign_room.id;
    let route = |conversation: &str, identity: &str| connect_store::VoiceRoute {
        id: "tenant-boundary".into(),
        conversation_id: conversation.into(),
        identity_id: identity.into(),
        assistant_id: uuid::Uuid::new_v4().to_string(),
        phone_number_id: uuid::Uuid::new_v4().to_string(),
        destinations: vec!["+12025550123".into()],
        enabled: true,
    };
    assert_eq!(
        server
            .store
            .configure_voice_route(&admin.credential_id, &route(&foreign_room, &foreign))
            .unwrap_err()
            .code,
        "forbidden"
    );
    // A route request for that Conversation is refused as well.
    let (status, body) = operation(
        &http,
        address,
        &key.token,
        &Operation::ParticipantRoute {
            request: ParticipantRouteRequest {
                conversation_id: foreign_room,
                participant_id: "part_unknown".into(),
                purpose: RoutePurpose::Session,
                direction: RouteDirection::Outgoing,
                media: vec![RouteMedium::Audio],
                transports: vec![EndpointTransport::Quic],
                preferred_device_id: None,
                failover: FailoverPolicy::None,
                reachability: ReachabilityPolicy::RequireFresh,
            },
        },
    )
    .await;
    assert_eq!(
        (status, &body["result"]["Err"]["code"]),
        (403, &serde_json::json!("forbidden")),
        "{body}"
    );
    server.shutdown().await.unwrap();
}
