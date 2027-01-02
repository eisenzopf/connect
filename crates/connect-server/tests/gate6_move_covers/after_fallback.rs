//! Somebody controls a call from a client whose UDP connection is lost and who
//! goes on over WebSocket. Consultation, handoff and device move then answer as
//! they do over the native connection: the same admission, refusal, repeat,
//! cancellation and end. This is about the commands. It proves no sound.
use super::*;
use connect_client::canonical::payloads::OperationUpdated;
use futures_util::{SinkExt, StreamExt};
use private_support::{Desk, PRIMARY, REMOTE};
use replace_support::{Call, OLD_SSRC, RETAINED_SSRC, SESSION};
use rvoip_auth_core::sig9421::{
    ResolvedVerificationKey, Sig9421Signer, Sig9421Verifier, SignatureVerificationContext,
    StaticKeyResolver,
};
use rvoip_uctp::v2::{Envelope, Payload, MAX_ENVELOPE_BYTES};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};
use tokio_util::sync::CancellationToken;

const ORIGIN: &str = "https://browser.fixture.invalid";
const MOUNT: &str = "/connect";
const SOON: Duration = Duration::from_secs(5);

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

/// The network between the client and the server's UDP port. Once it is cut, it
/// carries nothing either way and tells nobody.
struct Network {
    address: std::net::SocketAddr,
    cut: CancellationToken,
}
impl Network {
    async fn to(server: std::net::SocketAddr) -> Self {
        let near = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let far = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let network = Self {
            address: near.local_addr().unwrap(),
            cut: CancellationToken::new(),
        };
        let cut = network.cut.clone();
        tokio::spawn(async move {
            let (mut out, mut back) = ([0; 65536], [0; 65536]);
            let mut client = None;
            loop {
                tokio::select! { biased;
                    () = cut.cancelled() => break,
                    Ok((n, from)) = near.recv_from(&mut out) => {
                        client = Some(from);
                        let _ = far.send_to(&out[..n], server).await;
                    }
                    Ok((n, _)) = far.recv_from(&mut back) => {
                        if let Some(client) = client {
                            let _ = near.send_to(&back[..n], client).await;
                        }
                    }
                }
            }
            // The ports stay taken, so nothing says that they are closed.
            std::future::pending::<()>().await;
            drop((near, far));
        });
        network
    }
}

enum Line {
    Udp {
        _endpoint: quinn::Endpoint,
        connection: quinn::Connection,
        _session: web_transport_quinn::Session,
        writer: web_transport_quinn::SendStream,
        reader: web_transport_quinn::RecvStream,
        buffered: Vec<u8>,
    },
    WebSocket(Box<Socket>),
}

/// One client with its own device, sign-in and key. Only its line changes.
struct Browser {
    config: CanonicalClientConfig,
    line: Line,
    signer: Sig9421Signer,
    verifier: Sig9421Verifier,
    context: SignatureVerificationContext,
}

fn trusting(config: &CanonicalClientConfig) -> rustls::ClientConfig {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    let certificate = std::fs::read(&config.trust_certificate).unwrap();
    roots.add(certificate.into()).unwrap();
    rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth()
}

async fn over_udp(config: &CanonicalClientConfig, network: &Network, port: u16) -> Line {
    let mut tls = trusting(config);
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let tls = quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap();
    let mut settings = quinn::ClientConfig::new(Arc::new(tls));
    let mut limits = quinn::TransportConfig::default();
    limits.datagram_receive_buffer_size(Some(64 * 1024));
    // So the client notices by itself that nothing comes any more.
    limits.keep_alive_interval(Some(Duration::from_millis(300)));
    limits.max_idle_timeout(Some(Duration::from_millis(1500).try_into().unwrap()));
    settings.transport_config(Arc::new(limits));
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(settings);
    let connecting = endpoint.connect(network.address, "localhost").unwrap();
    let connection = tokio::time::timeout(SOON, connecting)
        .await
        .unwrap()
        .unwrap();
    let mut request = web_transport_quinn::proto::ConnectRequest::from(
        url::Url::parse(&format!("https://localhost:{port}{MOUNT}")).unwrap(),
    );
    request.headers.append("origin", ORIGIN.parse().unwrap());
    let session = web_transport_quinn::Session::connect(connection.clone(), request);
    let session = tokio::time::timeout(SOON, session).await.unwrap().unwrap();
    let (writer, reader) = session.open_bi().await.unwrap();
    Line::Udp {
        _endpoint: endpoint,
        connection,
        _session: session,
        writer,
        reader,
        buffered: Vec::new(),
    }
}

async fn over_websocket(config: &CanonicalClientConfig, address: std::net::SocketAddr) -> Line {
    let connecting = async {
        let tcp = tokio::net::TcpStream::connect(address).await.unwrap();
        let tls = tokio_rustls::TlsConnector::from(Arc::new(trusting(config)))
            .connect("localhost".try_into().unwrap(), tcp)
            .await
            .unwrap();
        let request = format!("wss://{address}{MOUNT}");
        let mut request = request.into_client_request().unwrap();
        request
            .headers_mut()
            .append("origin", ORIGIN.parse().unwrap());
        tokio_tungstenite::client_async(request, tls)
            .await
            .unwrap()
            .0
    };
    let socket = tokio::time::timeout(SOON, connecting).await.unwrap();
    Line::WebSocket(Box::new(socket))
}

fn envelope(kind: &str, payload: Value) -> Value {
    json!({"v":2,"type":kind,"id":format!("env_{}",uuid::Uuid::new_v4().simple()),
        "ts":chrono::Utc::now(),"payload":payload})
}

impl Browser {
    async fn open(config: CanonicalClientConfig, line: Line) -> Self {
        let secret = std::fs::read(&config.signing_private_key).unwrap();
        let signer = Sig9421Signer::ed25519(&config.signing_key_id, &secret).unwrap();
        let context =
            SignatureVerificationContext::new("connect-server", config.server_key_id.clone())
                .unwrap();
        let mut resolver = StaticKeyResolver::new();
        resolver.insert_contextual(
            &context,
            &config.server_key_id,
            ResolvedVerificationKey {
                public_key: std::fs::read(&config.server_public_key).unwrap(),
                algorithm: config.server_algorithm.clone(),
                not_before: Some(config.server_key_not_before),
                expires_at: Some(config.server_key_expires_at),
                revoked: false,
            },
        );
        let mut browser = Self {
            config,
            line,
            signer,
            verifier: Sig9421Verifier::new(Arc::new(resolver)),
            context,
        };
        browser.sign_in().await;
        browser
    }

    async fn sign_in(&mut self) {
        let device = json!({"id":self.config.device_id,"kind":self.config.device_kind,
            "platform":self.config.device_platform,"sdk_version":"after-fallback"});
        let hello = json!({"device":device,"auth_methods":["bearer"],
            "application_profiles":["connect/2"]});
        self.send(envelope("auth.hello", hello), false).await;
        let challenge = self.read().await;
        assert_eq!(challenge.kind(), "auth.challenge");
        let response = json!({"method":"bearer","credential":self.config.credential});
        let mut response = envelope("auth.response", response);
        response["in_reply_to"] = json!(challenge.id());
        self.send(response, true).await;
        let session = self.read().await;
        assert_eq!(session.kind(), "auth.session", "{:?}", session.original());
        let who = &session.original()["payload"]["identity_id"];
        assert_eq!(who, &json!(self.config.identity_id));
    }

    async fn send(&mut self, value: Value, signed: bool) {
        let value = match signed {
            true => self.signer.sign(&value).unwrap(),
            false => value,
        };
        let text = serde_json::to_string(&value).unwrap();
        let sent = async {
            match &mut self.line {
                Line::Udp { writer, .. } => {
                    let mut frame = (text.len() as u32).to_be_bytes().to_vec();
                    frame.extend(text.as_bytes());
                    writer.write_all(&frame).await.unwrap();
                }
                Line::WebSocket(socket) => socket.send(Message::Text(text.into())).await.unwrap(),
            }
        };
        tokio::time::timeout(SOON, sent).await.unwrap();
    }

    async fn read(&mut self) -> Envelope {
        let bytes = async {
            match &mut self.line {
                Line::Udp {
                    reader, buffered, ..
                } => loop {
                    if let Some(size) = buffered.first_chunk::<4>() {
                        let size = u32::from_be_bytes(*size) as usize;
                        assert!(size <= MAX_ENVELOPE_BYTES);
                        if buffered.len() >= size + 4 {
                            let rest = buffered.split_off(size + 4);
                            return std::mem::replace(buffered, rest).split_off(4);
                        }
                    }
                    let mut chunk = [0; 65536];
                    let size = reader.read(&mut chunk).await.unwrap().unwrap();
                    buffered.extend_from_slice(&chunk[..size]);
                },
                Line::WebSocket(socket) => loop {
                    match socket.next().await {
                        Some(Ok(Message::Text(text))) => return text.as_bytes().to_vec(),
                        Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                        other => panic!("unexpected frame: {other:?}"),
                    }
                },
            }
        };
        let bytes = tokio::time::timeout(SOON, bytes).await.expect("an answer");
        let frame = Envelope::parse(&bytes).unwrap();
        self.verifier
            .verify_with_context(frame.original(), &self.context)
            .await
            .unwrap();
        frame
    }

    async fn request(&mut self, kind: &str, payload: Value, scope: &CommandScope) -> Vec<Envelope> {
        let mut value = envelope(kind, payload);
        for (name, part) in [
            ("cid", json!(scope.conversation_id)),
            ("sid", json!(scope.session_id)),
            ("connid", json!(scope.connection_id)),
            ("operation_id", json!(scope.operation_id)),
            ("expected_revision", json!(scope.expected_revision)),
        ] {
            if !part.is_null() {
                value[name] = part;
            }
        }
        let id = value["id"].clone();
        self.send(value, true).await;
        let mut frames = Vec::new();
        // Notices about the call may come in between.
        for _ in 0..256 {
            let frame = self.read().await;
            if frame.original().get("in_reply_to") == Some(&id) {
                let last = matches!(frame.kind(), "ack" | "error");
                frames.push(frame);
                if last {
                    return frames;
                }
            }
        }
        panic!("{kind} got no answer")
    }

    /// The network is gone, the client finds out by itself, and the same
    /// device signs in again over WebSocket.
    async fn falls_back(&mut self, network: &Network, websocket: std::net::SocketAddr) {
        let Line::Udp { connection, .. } = &self.line else {
            panic!("not over UDP");
        };
        assert!(connection.close_reason().is_none());
        let cut = Instant::now();
        network.cut.cancel();
        let lost = tokio::time::timeout(SOON, connection.closed()).await;
        // Nobody told it: it took the client's own idle time. The WebTransport
        // library then closes what is left, which may hide the first reason.
        assert!(cut.elapsed() > Duration::from_secs(1), "{lost:?}");
        use quinn::ConnectionError::{LocallyClosed, TimedOut};
        assert!(matches!(lost, Ok(TimedOut | LocallyClosed)), "{lost:?}");
        self.line = over_websocket(&self.config, websocket).await;
        self.sign_in().await;
    }
}

/// Who gives the commands. Both answer with the operation, or with the
/// server's code of the refusal.
enum Talker {
    Browser(Box<Browser>),
    Native(Box<CanonicalClient>),
}
impl Talker {
    async fn ask(
        &mut self,
        kind: &str,
        payload: Value,
        scope: &CommandScope,
    ) -> Result<Value, String> {
        let frames = match self {
            Self::Browser(browser) => browser.request(kind, payload, scope).await,
            Self::Native(client) => {
                let batch = client.request_value(kind, payload, scope.clone()).await;
                batch.unwrap().frames
            }
        };
        match frames.last().unwrap().payload() {
            Payload::Ack(_) => {}
            Payload::Error(refused) => {
                let problem = connect_protocol::canonical_http::Problem {
                    code: refused.code as u16,
                    category: refused.category.clone(),
                    reason: refused.reason.clone(),
                };
                return Err(problem.server_code().expect("a known refusal").into());
            }
            other => panic!("{kind}: {other:?}"),
        }
        let told = frames.iter().find_map(|frame| match frame.payload() {
            Payload::OperationUpdated(operation) => Some(operation),
            _ => None,
        });
        Ok(serde_json::to_value::<Option<&OperationUpdated>>(told).unwrap())
    }

    async fn give(&mut self, command: &TransitionCommand) -> Result<Value, String> {
        let mut payload = serde_json::to_value(&command.intent).unwrap();
        let payload_of = payload.as_object_mut().unwrap();
        payload_of.retain(|name, part| name != "type" && !part.is_null());
        let scope = CommandScope {
            conversation_id: Some(command.conversation_id.clone()),
            session_id: Some(command.session_id.clone()),
            connection_id: command.connection_id.clone(),
            operation_id: Some(command.operation_id.clone()),
            expected_revision: Some(command.expected_revision),
        };
        self.ask(command.intent.required_scope(), payload, &scope)
            .await
    }

    async fn look(&mut self, command: &TransitionCommand) -> Result<Value, String> {
        let scope = replace_support::scope(&command.conversation_id, Some(PRIMARY), None);
        let which = json!({"operation_id":command.operation_id});
        self.ask("operation.get", which, &scope).await
    }

    async fn cancel(&mut self, command: &TransitionCommand) -> Result<(), String> {
        let name = format!("{}-cancel", command.operation_id);
        let scope = replace_support::scope(&command.conversation_id, Some(PRIMARY), Some(&name));
        let which = json!({"operation_id":command.operation_id,"reason":"not now"});
        self.ask("operation.cancel", which, &scope).await.map(drop)
    }

    /// The operation once it has ended.
    async fn end_of(&mut self, command: &TransitionCommand) -> Value {
        let until = Instant::now() + SOON;
        loop {
            let now = self.look(command).await.unwrap();
            if !["accepted", "preparing", "committing"].contains(&now["state"].as_str().unwrap()) {
                return now;
            }
            assert!(Instant::now() < until, "it stays open: {now}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

fn consult(call: &Call, desk: &Desk, name: &str, revision: u64) -> TransitionCommand {
    TransitionCommand {
        payload_extensions: Default::default(),
        operation_id: name.into(),
        conversation_id: call.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(PRIMARY.into()),
        expected_revision: revision,
        intent: TransitionIntent::Consult {
            retained_connid: REMOTE.into(),
            private_participants: vec![desk.primary.clone(), desk.target.clone()],
            hold_treatment: HoldTreatment::Silence,
        },
    }
}

/// The same operation as `first`, however far it has come.
#[track_caller]
fn same(later: &Value, first: &Value) {
    for field in [
        "operation_id",
        "record_id",
        "command_type",
        "expected_revision",
    ] {
        assert_eq!(later[field], first[field], "{field}: {later} / {first}");
    }
}

/// What is told about an operation beyond its names.
fn told(operation: &Value) -> Value {
    json!([
        operation["command_type"],
        operation["state"],
        operation["expected_revision"],
        operation["problem"],
        operation["result"]
    ])
}

/// Gives every command in every way that is asked about, and returns what was
/// answered. Each answer is checked here, and the callers compare the lists.
async fn answers(
    call: &Call,
    desk: &Desk,
    talker: &mut Talker,
    name: &str,
    device: usize,
) -> Vec<Value> {
    let before = replace_support::topology_revision(call).await;
    let (_, endpoint) = replace_support::replacement_device(&call.f, device);
    let commands = [
        consult(call, desk, &format!("{name}-consult"), before),
        replace_support::command(call, &format!("{name}-replace"), &endpoint, before),
    ];
    let mut answers = Vec::new();
    for command in commands {
        let first = talker.give(&command).await.expect("it is admitted");
        assert_eq!(first["state"], "accepted", "{first}");
        assert_eq!(first["operation_id"], command.operation_id);
        // A repeat is the same operation.
        same(&talker.give(&command).await.unwrap(), &first);
        // The same name for something else is refused.
        let mut other_revision = command.clone();
        other_revision.expected_revision += 9;
        let other_revision = talker.give(&other_revision).await.unwrap_err();
        assert_eq!(other_revision, "conflict");
        let mut other_call = command.clone();
        other_call.session_id = "another-call".into();
        let other_call = talker.give(&other_call).await.unwrap_err();
        // One change of the call at a time.
        let second = consult(
            call,
            desk,
            &format!("{}-second", command.operation_id),
            before,
        );
        let meanwhile = talker.give(&second).await.unwrap_err();
        assert_eq!(talker.look(&second).await.unwrap_err(), "forbidden");
        // None of this touched it.
        same(&talker.look(&command).await.unwrap(), &first);
        talker.cancel(&command).await.expect("it is cancelled");
        let end = talker.end_of(&command).await;
        same(&end, &first);
        assert_eq!(end["state"], "cancelled", "{end}");
        // From now on a repeat tells the end, and begins nothing.
        assert_eq!(talker.give(&command).await.unwrap(), end);
        talker.cancel(&command).await.expect("the same answer");
        assert_eq!(talker.look(&command).await.unwrap(), end);
        answers.push(json!([
            told(&first),
            other_revision,
            other_call,
            meanwhile,
            told(&end)
        ]));
    }
    // Nobody prepared the connection that this handoff names.
    let handoff = TransitionCommand {
        intent: TransitionIntent::Handoff {
            source_participant: desk.primary.clone(),
            target_participant: desk.target.clone(),
            retained_connid: REMOTE.into(),
            candidate_connid: Some("never-offered".into()),
            outgoing: OutgoingDisposition::Leave,
            role_scope: RoleScope::Session,
            expected_conversation_revision: None,
        },
        ..consult(call, desk, &format!("{name}-handoff"), before)
    };
    for _ in 0..2 {
        let refused = talker.give(&handoff).await.unwrap_err();
        assert_eq!(refused, "forbidden");
        // It left nothing to read or to cancel.
        assert_eq!(talker.look(&handoff).await.unwrap_err(), "forbidden");
        answers.push(json!(refused));
    }
    let cancelled = talker.cancel(&handoff).await.unwrap_err();
    assert_eq!(cancelled, "forbidden");
    answers.push(json!(cancelled));
    let after = replace_support::topology_revision(call).await;
    assert_eq!(after, before, "something moved the call");
    answers
}

/// A server that also listens for browsers, over HTTP/3 and over WebSocket.
async fn with_browsers() -> Fixture {
    let mut f = Fixture::with_extra_scopes("EdDSA", 16, true, true, true, &[]).await;
    f.server.shutdown().await.unwrap();
    f.config.webtransport = Some(
        connect_server::canonical_webtransport::CanonicalWebTransportConfig {
            mount_path: MOUNT.into(),
            allowed_origins: vec![ORIGIN.into()],
            advertised_url: None,
        },
    );
    f.config.websocket = Some(
        connect_server::canonical_websocket::CanonicalWebSocketConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            mount_path: MOUNT.into(),
            allowed_origins: vec![ORIGIN.into()],
            advertised_url: None,
        },
    );
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    f.client.endpoint = f.server.address;
    f
}

/// Two people talk, as in `replace_support::call`, on that server.
async fn two_people_talk() -> Call {
    let f = with_browsers().await;
    let sound = || vec!["audio".to_owned()];
    canonical_native_connections::ready_endpoint_with_capabilities(&f, sound()).await;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    let party = canonical_native_connections::party_with_scope;
    let retained_config = party(&f, &f.peer.identity_id, 99, sound(), scope);
    let mut old = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut retained = CanonicalClient::open(retained_config.clone())
        .await
        .unwrap();
    let mut room =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    room.tenant_id = Some("tnt_default".into());
    let room = old
        .create_conversation("fallback-room", room)
        .await
        .unwrap();
    let member = |identity: &str| {
        let mut all = room.participants.iter();
        let found = all.find(|p| p.identity_id == identity).unwrap();
        found.participant_id.clone()
    };
    let (owner, peer) = (member(&f.client.identity_id), member(&f.peer.identity_id));
    let capabilities = json!({"audio":["g.711-mu"]});
    let request = |name: &str, action| Request {
        operation_id: name.into(),
        conversation_id: room.id.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(0),
        action,
    };
    let invite = Action::Invite {
        participants: vec![peer.clone()],
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: capabilities.clone(),
    };
    // A call that does not exist yet has no revision.
    let mut invite = request("fallback-invite", invite);
    invite.expected_revision = None;
    old.session_command(invite).await.unwrap();
    let accept = request("fallback-accept", Action::Accept { capabilities });
    retained.session_command(accept).await.unwrap();
    // Both read what they are told of it before they offer their sound.
    let told = async {
        retained.receive_session_invitation().await.unwrap();
        while old.receive().await.unwrap().kind() != "session.accept" {}
    };
    tokio::time::timeout(SOON, told)
        .await
        .expect("both are told");
    let offer = replace_support::offer_audio;
    let old_handle = offer(&mut old, &room.id, "offer-old", PRIMARY, "codec-monitor").await;
    let retained_handle = offer(&mut retained, &room.id, "offer-kept", REMOTE, "codec-voice").await;
    for (config, operation) in [(&f.client, "offer-old"), (&retained_config, "offer-kept")] {
        let mut http = replace_support::http_as(&f, &config.credential).await;
        replace_support::wait_state(
            (&f, &config.identity_id),
            &mut http,
            &room.id,
            None,
            operation,
            &["completed"],
            SOON,
        )
        .await;
    }
    let hear = replace_support::select_remote;
    hear(
        &mut old,
        &room.id,
        PRIMARY,
        "hear-kept",
        "codec-voice",
        1,
        true,
    )
    .await;
    hear(
        &mut retained,
        &room.id,
        REMOTE,
        "hear-old",
        "codec-monitor",
        1,
        true,
    )
    .await;
    // The call counts as begun once both are heard.
    let audio_epoch = Instant::now();
    let heard = |client: &CanonicalClient| {
        let mut reader = client.claim_native_datagrams().unwrap();
        async move {
            for _ in 0..25 {
                reader.receive().await.unwrap();
            }
        }
    };
    let both = async { tokio::join!(heard(&old), heard(&retained)) };
    let speakers = [
        (&old, old_handle, OLD_SSRC),
        (&retained, retained_handle, RETAINED_SSRC),
    ];
    let talk = replace_support::speak(audio_epoch, &speakers, both);
    tokio::time::timeout(SOON, talk)
        .await
        .expect("both are heard");
    let begun = async { while old.receive().await.unwrap().kind() != "session.started" {} };
    tokio::time::timeout(SOON, begun)
        .await
        .expect("the call begins");
    let all = Scope::collaboration(vec!["*".into()]);
    let observer = party(&f, &f.peer.identity_id, 98, sound(), all);
    Call {
        audio_epoch,
        cid: room.id.clone(),
        retained,
        retained_config,
        retained_handle,
        old,
        old_handle,
        observer,
        owner_participant: owner,
        peer_participant: peer,
        f,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_after_a_fallback_to_websocket_answer_as_over_the_native_connection() {
    let mut call = two_people_talk().await;
    let (desk, candidate) = Desk::new(&mut call).await;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend(
        [
            "session.consult",
            "session.handoff",
            "connection.replace",
            "operation.cancel",
            "operation.get",
        ]
        .map(String::from),
    );
    let agent = &call.f.client.identity_id;
    let party = canonical_native_connections::party_with_scope;
    let sound = || vec!["audio".to_owned()];
    let browser = party(&call.f, agent, 223, sound(), scope.clone());
    let native = party(&call.f, agent, 224, sound(), scope);

    // The client is connected over UDP, and asks for a private talk there.
    let server = call.f.server.address;
    let network = Network::to(server).await;
    let line = over_udp(&browser, &network, server.port()).await;
    let mut talker = Talker::Browser(Box::new(Browser::open(browser, line).await));
    let revision = replace_support::topology_revision(&call).await;
    let asked = consult(&call, &desk, "asked-over-udp", revision);
    let first = talker.give(&asked).await.expect("it is admitted over UDP");
    assert_eq!(first["state"], "accepted");

    // UDP fails. The same client goes on over WebSocket.
    let websocket = call.f.server.websocket_address.unwrap();
    let Talker::Browser(client) = &mut talker else {
        unreachable!()
    };
    client.falls_back(&network, websocket).await;

    // The loss ended nothing, and a repeat is the operation from before.
    assert_eq!(talker.give(&asked).await.unwrap(), first);
    let mut changed = asked.clone();
    changed.expected_revision += 9;
    assert_eq!(talker.give(&changed).await.unwrap_err(), "conflict");
    talker.cancel(&asked).await.unwrap();
    assert_eq!(talker.end_of(&asked).await["state"], "cancelled");

    let over_websocket = answers(&call, &desk, &mut talker, "websocket", 230).await;
    let native = CanonicalClient::open(native).await.unwrap();
    let mut native = Talker::Native(Box::new(native));
    let over_native = answers(&call, &desk, &mut native, "native", 231).await;
    assert_eq!(over_websocket, over_native);

    drop((talker, native));
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}
