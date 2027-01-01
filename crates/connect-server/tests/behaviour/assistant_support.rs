//! Public-interface helpers for the assistant behaviour tests.
//!
//! The assistant is an AI member whose voice runs at a provider. Here the
//! provider is a loopback fixture that speaks the provider's public HTTP and
//! WebSocket protocol and counts what it is asked to do. Everything the tests
//! assert is read through the signed client, the HTTP clients, the legacy
//! client's `context_deliveries` receipt page, the provider fixture's own
//! counters and the server's assistant host. Nothing reads SQL or names a
//! table. Setup that has no client API yet (the operator voice route and the
//! fixture's signing keys) uses the same operator calls the CLI uses.
use super::*;
use axum::{
    extract::{
        ws::{Message, WebSocket},
        State, WebSocketUpgrade,
    },
    routing::{get, post},
    Json, Router,
};
use connect_protocol::routing::{ReachabilityPolicy, RouteMedium};
use connect_server::{assistant_vapi::*, private_vapi::ProviderSecrets};
use connect_store::{DiscoveryRuntime, EndpointProfile, EndpointRuntime, VoiceRoute};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

pub(super) const ASSISTANT_ID: &str = "12345678-1234-1234-1234-123456789012";
const SECRET_REF: &str = "assistant_behaviour_secret";
const TOKEN: &str = "assistant-behaviour-token";

/// What the provider was asked to do. Counters, not assertions: a handler
/// panic would not fail the test, so the test checks the counts.
#[derive(Clone, Default)]
pub(super) struct Provider {
    pub(super) base: String,
    pub(super) creates: Arc<AtomicUsize>,
    pub(super) exports: Arc<AtomicUsize>,
    pub(super) ends: Arc<AtomicUsize>,
    pub(super) audio: Arc<AtomicUsize>,
    heard: Arc<tokio::sync::Notify>,
    pub(super) unauthorized: Arc<AtomicUsize>,
    pub(super) hold_end: Arc<std::sync::atomic::AtomicBool>,
    pub(super) ending: Arc<tokio::sync::Notify>,
    pub(super) confirm_end: Arc<tokio::sync::Notify>,
    /// Answer creations with an error.
    pub(super) refuse: Arc<std::sync::atomic::AtomicBool>,
    /// Take the call's socket and close it before anything is said.
    pub(super) hang_up: Arc<std::sync::atomic::AtomicBool>,
    /// Lose the running call's socket without a word about its end.
    pub(super) vanish: Arc<tokio::sync::Notify>,
    /// What each call was told and how much it heard, by creation number.
    calls: Arc<std::sync::Mutex<BTreeMap<usize, Record>>>,
    recorded: Arc<tokio::sync::Notify>,
}
#[derive(Default)]
struct Record {
    told: Vec<String>,
    heard: usize,
}
impl Provider {
    pub(super) fn creates(&self) -> usize {
        self.creates.load(Ordering::SeqCst)
    }
    pub(super) fn exports(&self) -> usize {
        self.exports.load(Ordering::SeqCst)
    }
    pub(super) fn ends(&self) -> usize {
        self.ends.load(Ordering::SeqCst)
    }
    pub(super) fn audio(&self) -> usize {
        self.audio.load(Ordering::SeqCst)
    }
    pub(super) fn told_to(&self, call: usize) -> Vec<String> {
        self.calls
            .lock()
            .unwrap()
            .get(&call)
            .map(|c| c.told.clone())
            .unwrap_or_default()
    }
    pub(super) fn heard_by(&self, call: usize) -> usize {
        self.calls.lock().unwrap().get(&call).map_or(0, |c| c.heard)
    }
    async fn recorded(&self, what: &str, done: impl Fn() -> bool) {
        let wait = async {
            loop {
                let next = self.recorded.notified();
                tokio::pin!(next);
                next.as_mut().enable();
                if done() {
                    return;
                }
                next.await;
            }
        };
        let done = tokio::time::timeout(Duration::from_secs(15), wait).await;
        assert!(done.is_ok(), "the provider never saw {what}");
    }
    /// Wait until this many calls were asked for.
    pub(super) async fn created(&self, calls: usize) {
        self.recorded("the next creation", || self.creates() >= calls)
            .await;
    }
    pub(super) async fn told(&self, call: usize, text: &str) {
        self.recorded(text, || {
            self.told_to(call).iter().any(|told| told.contains(text))
        })
        .await;
    }
    fn record(&self, call: usize, change: impl FnOnce(&mut Record)) {
        change(self.calls.lock().unwrap().entry(call).or_default());
        self.recorded.notify_waiters();
    }
}
fn authorized(s: &Provider, headers: &axum::http::HeaderMap) {
    if headers.get("authorization").and_then(|v| v.to_str().ok())
        != Some(&format!("Bearer {TOKEN}"))
    {
        s.unauthorized.fetch_add(1, Ordering::SeqCst);
    }
}
async fn create_call(
    State(s): State<Provider>,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, axum::http::StatusCode> {
    authorized(&s, &headers);
    let n = s.creates.fetch_add(1, Ordering::SeqCst);
    s.recorded.notify_waiters();
    if s.refuse.load(Ordering::SeqCst) {
        return Err(axum::http::StatusCode::BAD_REQUEST);
    }
    // A different provisioned endpoint must never pass by hitting the same
    // loopback transport. Reject the actual request before opening media.
    if body["assistantId"].as_str() != Some(ASSISTANT_ID) {
        return Err(axum::http::StatusCode::BAD_REQUEST);
    }
    Ok(Json(json!({
        "id": format!("assistant-call-{n}"),
        "transport": {"websocketCallUrl": format!("{}/assistant-call-{n}/transport", s.base.replace("http:", "ws:"))}
    })))
}
async fn upgrade(
    State(s): State<Provider>,
    headers: axum::http::HeaderMap,
    axum::extract::Path(call): axum::extract::Path<String>,
    ws: WebSocketUpgrade,
) -> impl axum::response::IntoResponse {
    authorized(&s, &headers);
    let call = call.trim_start_matches("assistant-call-").parse().unwrap();
    ws.on_upgrade(move |ws| socket(s, call, ws))
}
async fn socket(s: Provider, call: usize, mut ws: WebSocket) {
    if s.hang_up.load(Ordering::SeqCst) {
        return;
    }
    loop {
        let frame = tokio::select! {
            _ = s.vanish.notified() => return,
            frame = ws.recv() => match frame {
                Some(Ok(frame)) => frame,
                _ => return,
            },
        };
        match frame {
            Message::Text(text) => {
                let v: Value = serde_json::from_str(&text).unwrap_or_default();
                if v["type"] == "add-message" {
                    s.exports.fetch_add(1, Ordering::SeqCst);
                    s.record(call, |c| c.told.push(v["message"].to_string()));
                    let _ = ws
                        .send(Message::Text(
                            json!({"type":"conversation-update","messagesOpenAIFormatted":[v["message"].clone()]})
                                .to_string()
                                .into(),
                        ))
                        .await;
                }
                if v["type"] == "end-call" {
                    s.ends.fetch_add(1, Ordering::SeqCst);
                    if s.hold_end.swap(false, Ordering::SeqCst) {
                        s.ending.notify_one();
                        s.confirm_end.notified().await;
                    }
                    let _ = ws
                        .send(Message::Text(
                            json!({"type":"status-update","status":"ended"})
                                .to_string()
                                .into(),
                        ))
                        .await;
                }
            }
            Message::Binary(bytes) => {
                if bytes.iter().any(|b| !matches!(*b, 0xff | 0x7f)) {
                    s.audio.fetch_add(1, Ordering::SeqCst);
                    s.record(call, |c| c.heard += 1);
                    s.heard.notify_one();
                }
            }
            Message::Close(_) => return,
            _ => {}
        }
    }
}

pub(super) async fn start_provider() -> (Provider, tokio::task::JoinHandle<()>) {
    logs::install();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p = Provider {
        base: format!("http://{}", listener.local_addr().unwrap()),
        ..Default::default()
    };
    let app = Router::new()
        .route("/call", post(create_call))
        .route("/{call}/transport", get(upgrade))
        .with_state(p.clone());
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (p, task)
}

/// The assistant member and everything the server needs to host it.
pub(super) struct Assistant {
    pub(super) identity: String,
    pub(super) participant: String,
    pub(super) epoch: u64,
    pub(super) config: CanonicalClientConfig,
    pub(super) endpoint: String,
    pub(super) provider: Provider,
    pub(super) provider_task: tokio::task::JoinHandle<()>,
}
impl Drop for Assistant {
    fn drop(&mut self) {
        self.provider_task.abort();
    }
}

pub(super) fn assistant_scope() -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    scope
}

async fn admin(f: &Fixture) -> ApplicationClient {
    ApplicationClient::open(http_config(f, &f.admin))
        .await
        .unwrap()
}

/// Provision the AI identity, add it to the room, give it a signed native
/// peer and a verified provider endpoint, and route its voice. Does not
/// invite it.
pub(super) async fn add_assistant(r: &mut Room, scope: Scope) -> Assistant {
    let a = add_unrouted_assistant(r, scope).await;
    route_assistant(r, &a);
    a
}

/// The operator's act that gives this conversation its assistant.
pub(super) fn route_assistant(r: &Room, a: &Assistant) {
    // Operator voice route: the CLI's `voice route` call, no client API yet.
    let operator =
        r.f.server
            .store
            .authenticate(&r.f.admin)
            .unwrap()
            .credential_id;
    r.f.server
        .store
        .configure_voice_route(
            &operator,
            &VoiceRoute {
                id: "assistant-voice".into(),
                conversation_id: r.cid.clone(),
                identity_id: a.identity.clone(),
                assistant_id: ASSISTANT_ID.into(),
                phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
                destinations: vec!["+15555550100".into()],
                enabled: true,
            },
        )
        .unwrap();
}

/// As `add_assistant`, but no operator has given this conversation the
/// assistant: it is a member with a peer and a verified provider endpoint.
pub(super) async fn add_unrouted_assistant(r: &mut Room, scope: Scope) -> Assistant {
    let mut admin = admin(&r.f).await;
    let ProvisioningOutcome::Identity { identity_id, .. } = admin
        .provision(ProvisioningCommand::Identity {
            operation_id: "assistant-identity".into(),
            alias: "assistant-behaviour".into(),
            kind: IdentityKind::Ai,
            display_name: None,
        })
        .await
        .unwrap()
    else {
        panic!("identity outcome")
    };
    let mut host = http(&r.f, &r.f.client.credential).await;
    let revision = host
        .conversation_snapshot(&r.cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap()
        .revision;
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = host
        .participant_change(
            &r.cid,
            "assistant-member",
            Some(revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":identity_id,"kind":"ai","role":"participant"}),
            ),
        )
        .await
        .unwrap()
    else {
        panic!("participant outcome")
    };
    let config = identities::party_with_scope(&r.f, &identity_id, 301, vec!["audio".into()], scope);
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = admin
        .provision(ProvisioningCommand::Endpoint {
            operation_id: "assistant-endpoint".into(),
            identity_id: identity_id.clone(),
            device: DeviceSpec {
                id: "assistant-provider-service".into(),
                kind: "service".into(),
                platform: "loopback-fixture".into(),
            },
            transport: EndpointTransport::VapiVoice,
            address: ASSISTANT_ID.into(),
            capabilities: vec!["audio".into()],
            secret_ref: Some(SECRET_REF.into()),
        })
        .await
        .unwrap()
    else {
        panic!("endpoint outcome")
    };
    admin
        .provision(ProvisioningCommand::VerifyEndpoint {
            operation_id: "assistant-endpoint-verified".into(),
            endpoint_id: endpoint_id.clone(),
            expected_revision: 0,
            evidence_ref: "designated-local-fixture".into(),
        })
        .await
        .unwrap();
    let (provider, provider_task) = start_provider().await;
    Assistant {
        identity: identity_id,
        participant: participant.participant_id,
        epoch: participant.membership_epoch,
        config,
        endpoint: endpoint_id,
        provider,
        provider_task,
    }
}

/// Install the server's assistant host for this assistant (the composition a
/// server does at start-up from its public assistant configuration).
pub(super) fn host_assistant(f: &Fixture, a: &Assistant) -> Arc<PublicVapiCoordinator> {
    host_assistant_with(f, a, ReachabilityPolicy::AllowUnknown, false)
}

/// The same with the reachability setting named, and, when `bound`, with the
/// binding a server makes at start-up between this host and the assistant's
/// provider Endpoint.
pub(super) fn host_assistant_with(
    f: &Fixture,
    a: &Assistant,
    reachability: ReachabilityPolicy,
    bound: bool,
) -> Arc<PublicVapiCoordinator> {
    let mut endpoints = EndpointRuntime::new(vec![EndpointProfile {
        transport: EndpointTransport::VapiVoice,
        media: vec![RouteMedium::Audio],
    }])
    .unwrap()
    .with_secret_refs(vec![(EndpointTransport::VapiVoice, SECRET_REF.into())])
    .unwrap();
    if bound {
        let credential_id = f
            .server
            .store
            .authenticate(&a.config.credential)
            .unwrap()
            .credential_id;
        endpoints = endpoints
            .with_assistant_hosts(vec![connect_store::AssistantEndpointHost {
                endpoint_id: a.endpoint.clone(),
                identity_id: a.identity.clone(),
                credential_id,
                native_device_id: a.config.device_id.clone(),
                native_device_kind: a.config.device_kind.clone(),
                native_device_platform: a.config.device_platform.clone(),
                signing_key_id: a.config.signing_key_id.clone(),
                signing_algorithm: a.config.signing_algorithm.clone(),
                secret_ref: SECRET_REF.into(),
            }])
            .unwrap();
    }
    let secrets: ProviderSecrets = Arc::new(|reference| {
        if reference != SECRET_REF {
            return Err(connect_protocol::Error::forbidden());
        }
        connect_server::secrets::SecretValue::new(TOKEN.into())
            .map_err(|_| connect_protocol::Error::forbidden())
    });
    PublicVapiCoordinator::install(
        &f.server.service,
        vec![PublicVapiTarget {
            native_peer: a.config.clone(),
            provider_endpoint: a.endpoint.clone(),
            profile: AssistantVapiProfile {
                api_base: format!("{}/", a.provider.base).parse().unwrap(),
                websocket_origin: format!("{}/", a.provider.base.replace("http:", "ws:"))
                    .parse()
                    .unwrap(),
                loopback_fixture: true,
                model: "designated-behaviour-model".into(),
                application_prompt: "Use only the supplied authorized public history.".into(),
                context_timing: AssistantProviderTiming::AfterCreation,
                observations: None,
            },
            routing: DiscoveryRuntime {
                endpoints,
                ..Default::default()
            },
            reachability,
        }],
        secrets,
    )
    .unwrap()
}

/// The Session's current topology revision, from the public snapshot.
pub(super) async fn topology(f: &Fixture, cid: &str) -> u64 {
    let mut client = http(f, &f.client.credential).await;
    let page = serde_json::to_value(
        client
            .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "session" && item["data"]["id"] == SESSION)
        .and_then(|item| item["data"]["topology_revision"].as_u64())
        .unwrap_or_else(|| panic!("no session topology revision in {page}"))
}

pub(super) fn invite_request(
    cid: &str,
    operation: &str,
    participant: &str,
    revision: u64,
) -> Request {
    Request {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action: Action::Invite {
            participants: vec![participant.into()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    }
}

pub(super) fn accept_request(
    cid: &str,
    operation: &str,
    participant: &str,
    revision: u64,
) -> Request {
    Request {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: SESSION.into(),
        by_participant: Some(participant.into()),
        expected_revision: Some(revision),
        action: Action::Accept {
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    }
}

pub(super) fn leave_request(
    cid: &str,
    operation: &str,
    participant: &str,
    revision: u64,
) -> Request {
    Request {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action: Action::Leave {
            participant_id: participant.into(),
        },
    }
}

/// Wait until the host reports the assistant settled (context delivered or
/// stopped) and return that status.
pub(super) async fn settled(
    host: &PublicVapiCoordinator,
    cid: &str,
    a: &Assistant,
) -> AssistantVapiStatus {
    settled_for(host, cid, a, "assistant-accept").await
}

pub(super) async fn settled_for(
    host: &PublicVapiCoordinator,
    cid: &str,
    a: &Assistant,
    acceptance: &str,
) -> AssistantVapiStatus {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut state = host
            .watch_job(cid, SESSION, &a.identity, a.epoch, acceptance)
            .await
            .unwrap();
        let settled = state
            .wait_for(|s| {
                matches!(
                    s,
                    AssistantVapiStatus::ContextReady | AssistantVapiStatus::Stopped { .. }
                )
            })
            .await
            .unwrap();
        settled.clone()
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "assistant did not settle: {:?}",
            host.status(cid, SESSION, &a.identity, a.epoch)
        )
    })
}

pub(super) async fn stopped(
    host: &PublicVapiCoordinator,
    cid: &str,
    a: &Assistant,
    within: Duration,
) -> Option<String> {
    tokio::time::timeout(within, async {
        let mut state = host
            .watch_job(cid, SESSION, &a.identity, a.epoch, "assistant-accept")
            .await
            .unwrap();
        let stopped = state
            .wait_for(|s| matches!(s, AssistantVapiStatus::Stopped { .. }))
            .await
            .unwrap();
        let AssistantVapiStatus::Stopped { problem } = &*stopped else {
            unreachable!()
        };
        problem.clone()
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "assistant did not stop: {:?}",
            host.status(cid, SESSION, &a.identity, a.epoch)
        )
    })
}

pub(super) fn send_audio_frame(sender: &CanonicalClient, handle: u16, seq: u32) {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    sender
        .send_native_media_datagram(
            &pack_rtp_datagram(&RtpDatagram {
                flags: 0,
                stream_local_id: handle,
                seq,
                rtp: RtpMediaPayload {
                    payload: (0..160)
                        .map(|n| if n % 16 < 8 { 0x90 } else { 0x10 })
                        .collect::<Vec<_>>()
                        .into(),
                    payload_type: 0,
                    sequence_number: seq as u16,
                    timestamp: seq.wrapping_mul(160),
                    ssrc: 0x4736_0a11,
                },
            })
            .unwrap(),
        )
        .unwrap();
}

/// Send host audio until the provider hears it, or give up after `limit`.
pub(super) async fn feed_until_heard(
    sender: &CanonicalClient,
    handle: u16,
    provider: &Provider,
    sequence: u32,
    limit: Duration,
) -> bool {
    let before = provider.audio();
    send_audio_frame(sender, handle, sequence);
    let feed = async {
        // Only the RTP sender has a clock. Reception wakes its own waiter.
        let period = Duration::from_millis(20);
        let mut frames = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        frames.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut seq = sequence.wrapping_add(1);
        loop {
            frames.tick().await;
            send_audio_frame(sender, handle, seq);
            seq = seq.wrapping_add(1);
        }
    };
    let heard = async {
        // A stored permit covers arrival before this waiter is polled. The
        // counter also covers multiple frames coalescing into one wake.
        while provider.audio() <= before + 1 {
            provider.heard.notified().await;
        }
    };
    tokio::select! {
        result = tokio::time::timeout(limit, heard) => result.is_ok(),
        _ = feed => unreachable!(),
    }
}

/// The assistant's receipts in this conversation, as a member (the guest)
/// reads them over the HTTP application API.
pub(super) async fn receipts(
    f: &Fixture,
    credential: &str,
    cid: &str,
) -> Vec<connect_protocol::ContextDelivery> {
    let mut member = ApplicationClient::open(http_config(f, credential))
        .await
        .unwrap();
    let operation = connect_protocol::Operation::ContextDeliveries {
        conversation_id: cid.into(),
        before: None,
        limit: 50,
    };
    match member.execute(operation.try_into().unwrap()).await.unwrap() {
        connect_protocol::Outcome::ContextDeliveries(page) => page.deliveries,
        other => panic!("receipt page: {other:?}"),
    }
}

/// The host publishes ContextReady and Stopped only after recording the
/// corresponding receipt. Require it to be visible on the first read.
pub(super) async fn assert_receipts(
    f: &Fixture,
    credential: &str,
    cid: &str,
    what: &str,
    done: impl Fn(&[connect_protocol::ContextDelivery]) -> bool,
) -> Vec<connect_protocol::ContextDelivery> {
    let all = receipts(f, credential, cid).await;
    assert!(done(&all), "{what}: receipts {all:?}");
    all
}

/// The server's log lines about hosted assistants, as fields. The tests of one
/// program share one subscriber, so a test reads the lines of its own
/// conversation.
pub(super) mod logs {
    use std::{
        collections::BTreeMap,
        sync::{Mutex, Once},
    };
    use tracing_subscriber::{filter, layer::SubscriberExt, util::SubscriberInitExt, Layer};

    const TARGET: &str = "connect_server::assistant_vapi";
    pub type Line = BTreeMap<String, String>;
    static LINES: Mutex<Vec<Line>> = Mutex::new(Vec::new());
    static INSTALLED: Once = Once::new();

    struct Fields<'a>(&'a mut Line);
    impl tracing::field::Visit for Fields<'_> {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().into(), value.into());
        }
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().into(), format!("{value:?}"));
        }
    }
    struct Capture;
    impl<S: tracing::Subscriber> Layer<S> for Capture {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if !default_setting(event.metadata()) {
                return;
            }
            let mut line = Line::new();
            line.insert("level".into(), event.metadata().level().to_string());
            event.record(&mut Fields(&mut line));
            LINES.lock().unwrap().push(line);
        }
    }

    /// What the server's default setting (`connect_server=info`) prints
    /// about hosted assistants.
    fn default_setting(meta: &tracing::Metadata<'_>) -> bool {
        meta.target() == TARGET && *meta.level() <= tracing::Level::INFO
    }

    /// Capture what the server's default setting prints about hosted
    /// assistants, and print those lines and what RUST_LOG asks for. One
    /// filter decides for both layers, so that neither can hide a line from
    /// the other.
    pub fn install() {
        INSTALLED.call_once(|| {
            let asked = std::env::var("RUST_LOG")
                .ok()
                .and_then(|text| text.parse::<filter::Targets>().ok());
            let printed = asked
                .is_some()
                .then(|| tracing_subscriber::fmt::layer().with_test_writer());
            let wanted = filter::filter_fn(move |meta| {
                default_setting(meta)
                    || asked
                        .as_ref()
                        .is_some_and(|asked| asked.would_enable(meta.target(), meta.level()))
            });
            tracing_subscriber::registry()
                .with(wanted)
                .with(Capture)
                .with(printed)
                .try_init()
                .expect("the assistant tests install the only log subscriber");
        });
    }

    /// The lines that name this conversation, in the order they were written.
    pub fn of(conversation: &str) -> Vec<Line> {
        LINES
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.get("conversation").map(String::as_str) == Some(conversation))
            .cloned()
            .collect()
    }

    /// Every captured line, of every conversation and delivery.
    pub fn all() -> Vec<Line> {
        LINES.lock().unwrap().clone()
    }
}
