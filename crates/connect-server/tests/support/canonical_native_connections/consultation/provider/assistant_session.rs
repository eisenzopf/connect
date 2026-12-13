//! Behaviour of one public assistant session (command C1 of the phase-4
//! map), observed only through public interfaces: the server's assistant
//! session API, the service context read, the provider's HTTP/WebSocket
//! surface and the application HTTP API. No SQL, table names or fault
//! triggers, so the same checks hold before and after the owner path.
use super::*;
use connect_client::application::{ApplicationClient, ApplicationOperation};
use connect_protocol::{ContextDelivery, Operation, Outcome};
use connect_server::assistant_vapi::*;
use futures_util::SinkExt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Creates, accepts the export with an exact echo, ends on request.
    Ack,
    /// Creates, then closes the socket before acknowledging the export.
    LostAck,
    /// Answers the creation with a server error: the outcome is unknown.
    Unknown,
    /// Never answers the creation.
    Stall,
    /// Creates, then never acknowledges the export.
    StallExport,
}

#[derive(Clone)]
struct Provider {
    base: String,
    reference: String,
    mode: Mode,
    creations: Arc<AtomicUsize>,
    exports: Arc<AtomicUsize>,
    ends: Arc<AtomicUsize>,
}

async fn create(
    State(s): State<Provider>,
    headers: HeaderMap,
    Json(_body): Json<Value>,
) -> axum::response::Response {
    assert_eq!(
        headers.get("authorization").unwrap(),
        "Bearer public-fixture-token"
    );
    s.creations.fetch_add(1, Ordering::SeqCst);
    match s.mode {
        Mode::Unknown => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error":"designated unknown outcome"})),
        )
            .into_response(),
        Mode::Stall => {
            std::future::pending::<()>().await;
            unreachable!()
        }
        Mode::Ack | Mode::LostAck | Mode::StallExport => Json(json!({"id":s.reference,"transport":{"websocketCallUrl":format!("{}/{}/transport",s.base.replace("http:","ws:"),s.reference)}})).into_response(),
    }
}

async fn upgrade(State(s): State<Provider>, upgrade: WebSocketUpgrade) -> impl IntoResponse {
    upgrade.on_upgrade(move |socket| transport(socket, s))
}

async fn transport(mut socket: WebSocket, s: Provider) {
    while let Some(Ok(frame)) = socket.recv().await {
        let Message::Text(text) = frame else {
            if matches!(frame, Message::Close(_)) {
                break;
            }
            continue;
        };
        let value: Value = serde_json::from_str(&text).unwrap();
        if value["type"] == "end-call" {
            s.ends.fetch_add(1, Ordering::SeqCst);
            let _ = socket
                .send(Message::Text(
                    json!({"type":"status-update","status":"ended"})
                        .to_string()
                        .into(),
                ))
                .await;
            continue;
        }
        if value["type"] != "add-message" {
            continue;
        }
        s.exports.fetch_add(1, Ordering::SeqCst);
        if s.mode == Mode::LostAck {
            let _ = socket.close().await;
            return;
        }
        if s.mode == Mode::StallExport {
            continue;
        }
        let body = value["message"]["content"].as_str().unwrap().to_owned();
        socket.send(Message::Text(json!({"type":"conversation-update","messagesOpenAIFormatted":[{"role":"system","content":body}]}).to_string().into())).await.unwrap();
    }
}

struct Running {
    provider: Provider,
    profile: AssistantVapiProfile,
    task: tokio::task::JoinHandle<()>,
}

async fn provider(mode: Mode, reference: &str) -> Running {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let provider = Provider {
        base: base.clone(),
        reference: reference.into(),
        mode,
        creations: Arc::new(AtomicUsize::new(0)),
        exports: Arc::new(AtomicUsize::new(0)),
        ends: Arc::new(AtomicUsize::new(0)),
    };
    let app = Router::new()
        .route("/call", post(create))
        .route(&format!("/{reference}/transport"), get(upgrade))
        .with_state(provider.clone());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let profile = AssistantVapiProfile {
        observations: None,
        context_timing: AssistantProviderTiming::AfterCreation,
        api_base: format!("{base}/").parse().unwrap(),
        websocket_origin: format!("{}/", base.replace("http:", "ws:"))
            .parse()
            .unwrap(),
        loopback_fixture: true,
        model: "designated-behaviour-model".into(),
        application_prompt: "You are the configured public assistant.".into(),
    };
    Running {
        provider,
        profile,
        task,
    }
}

fn secrets() -> ProviderSecrets {
    Arc::new(|reference| {
        assert_eq!(reference, "private_fixture_vapi_secret");
        connect_server::secrets::SecretValue::new("public-fixture-token".into())
            .map_err(|_| connect_protocol::Error::forbidden())
    })
}

async fn start(
    f: &Fixture,
    key: &str,
    endpoint: &str,
    operation: &str,
    running: &Running,
) -> Result<AssistantVapiContextSession, connect_protocol::Error> {
    AssistantVapiContextSession::start(
        f.server.service.clone(),
        operation.into(),
        public_context::selection(f, key, endpoint).await,
        running.profile.clone(),
        secrets(),
    )
    .await
}

/// The owner's receipts through the application HTTP API.
async fn receipt(f: &Fixture, conversation: &str, delivery: &str) -> ContextDelivery {
    let mut api = ApplicationClient::open(canonical_http_config(f))
        .await
        .unwrap();
    let request = ApplicationOperation::try_from(Operation::ContextDeliveries {
        conversation_id: conversation.into(),
        before: None,
        limit: 100,
    })
    .unwrap();
    let Outcome::ContextDeliveries(page) = api.execute(request).await.unwrap() else {
        panic!("HTTP context receipts")
    };
    page.deliveries
        .into_iter()
        .find(|d| d.id == delivery)
        .expect("receipt of the delivery")
}

async fn stopped(session: &AssistantVapiContextSession, what: &str) {
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    while !matches!(session.status(), AssistantVapiStatus::Stopped { .. }) {
        assert!(tokio::time::Instant::now() < until, "{what} remained live");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn revoke(f: &Fixture, key: &str) {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let credential_id = f.server.store.revalidate(key).unwrap().credential_id;
    f.server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::RevokeCredential {
                operation_id: format!("revoke-{credential_id}"),
                credential_id,
            },
        )
        .unwrap();
}

/// Fixture setup only: another credential of the same owner, optionally
/// without the context permission.
fn credential(f: &Fixture, key: &str, context: bool) -> String {
    let actor = f.server.store.revalidate(key).unwrap();
    let mut scope = actor.scope;
    if !context {
        scope.operations.retain(|op| op != "context_view");
    }
    f.server
        .store
        .issue(
            &actor.identity_id,
            scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap()
        .id
}

pub(super) async fn verify(f: &Fixture, key: &str, endpoint: &str) {
    let conversation = public_context::selection(f, key, endpoint)
        .await
        .target()
        .connection
        .conversation_id
        .clone();

    // Success: one creation, one exact export, one end; the result is durable
    // and replay of the same operation returns it without new provider IO.
    let ok = provider(Mode::Ack, "behaviour-ack").await;
    let mut session = start(f, key, endpoint, "behaviour-ack", &ok).await.unwrap();
    let delivery = session.delivery_id().to_owned();
    tokio::time::timeout(Duration::from_secs(12), session.context_ready())
        .await
        .unwrap()
        .unwrap();
    session.shutdown().await.unwrap();
    let result = receipt(f, &conversation, &delivery).await;
    assert_eq!(result.state, "delivered");
    assert_eq!(result.provider_ref.as_deref(), Some("behaviour-ack"));
    assert!(result.problem.is_none());
    let lifecycle = result.lifecycle.as_ref().unwrap();
    assert!(lifecycle.creation_confirmed && lifecycle.delivery_confirmed && lifecycle.closed);
    assert_eq!(
        result.destination.as_ref().unwrap().purpose,
        connect_protocol::ContextDeliveryPurpose::PublicSession
    );
    // Lost result: the caller retries the same operation ID.
    let mut retry = start(f, key, endpoint, "behaviour-ack", &ok).await.unwrap();
    assert_eq!(retry.delivery_id(), delivery);
    assert!(
        tokio::time::timeout(Duration::from_secs(6), retry.context_ready())
            .await
            .unwrap()
            .is_err()
    );
    assert!(retry.shutdown().await.is_err());
    assert_eq!(receipt(f, &conversation, &delivery).await, result);
    assert_eq!(ok.provider.creations.load(Ordering::SeqCst), 1);
    assert_eq!(ok.provider.exports.load(Ordering::SeqCst), 1);
    assert_eq!(ok.provider.ends.load(Ordering::SeqCst), 1);
    println!("assistant behaviour: success and same-operation replay without provider IO");

    // Permission refusal: a credential without the context permission gets no
    // context and causes no provider IO.
    let narrow = credential(f, key, false);
    assert!(f
        .server
        .service
        .try_assistant_context_read(&narrow, "public-consultant", 1, endpoint)
        .is_err());
    println!("assistant behaviour: permission refused before any provider IO");

    // Revocation mid-session stops the live session; its result stays readable
    // by the owner and the revoked credential cannot replay it.
    let revoked = provider(Mode::Ack, "behaviour-revoked").await;
    let child = credential(f, key, true);
    let mut session = start(f, &child, endpoint, "behaviour-revoked", &revoked)
        .await
        .unwrap();
    let revoked_delivery = session.delivery_id().to_owned();
    tokio::time::timeout(Duration::from_secs(12), session.context_ready())
        .await
        .unwrap()
        .unwrap();
    revoke(f, &child);
    stopped(&session, "revoked assistant session").await;
    let _ = session.shutdown().await;
    let result = receipt(f, &conversation, &revoked_delivery).await;
    assert_eq!(result.state, "delivered");
    assert!(f
        .server
        .service
        .try_assistant_context_read(&child, "public-consultant", 1, endpoint)
        .is_err());
    assert_eq!(revoked.provider.creations.load(Ordering::SeqCst), 1);
    assert!(revoked.provider.ends.load(Ordering::SeqCst) <= 1);
    println!("assistant behaviour: revocation stopped the live session; result kept");

    // Lost export acknowledgement, then retry with the same operation ID: the
    // possible export is reported, never repeated.
    let lost = provider(Mode::LostAck, "behaviour-lost-ack").await;
    let mut session = start(f, key, endpoint, "behaviour-lost-ack", &lost)
        .await
        .unwrap();
    let lost_delivery = session.delivery_id().to_owned();
    assert!(
        tokio::time::timeout(Duration::from_secs(12), session.context_ready())
            .await
            .unwrap()
            .is_err()
    );
    let _ = session.shutdown().await;
    let result = receipt(f, &conversation, &lost_delivery).await;
    assert_ne!(result.state, "delivered");
    assert!(result.lifecycle.as_ref().unwrap().export_admitted);
    let mut retry = start(f, key, endpoint, "behaviour-lost-ack", &lost)
        .await
        .unwrap();
    assert_eq!(retry.delivery_id(), lost_delivery);
    assert!(
        tokio::time::timeout(Duration::from_secs(6), retry.context_ready())
            .await
            .unwrap()
            .is_err()
    );
    let _ = retry.shutdown().await;
    assert_eq!(lost.provider.creations.load(Ordering::SeqCst), 1);
    assert_eq!(lost.provider.exports.load(Ordering::SeqCst), 1);
    println!("assistant behaviour: lost acknowledgement retried without a second export");

    // Provider failure with an unknown outcome: reported unknown, never
    // resubmitted, also not on replay.
    let unknown = provider(Mode::Unknown, "behaviour-unknown").await;
    let mut session = start(f, key, endpoint, "behaviour-unknown", &unknown)
        .await
        .unwrap();
    let unknown_delivery = session.delivery_id().to_owned();
    assert!(
        tokio::time::timeout(Duration::from_secs(12), session.context_ready())
            .await
            .unwrap()
            .is_err()
    );
    let _ = session.shutdown().await;
    let result = receipt(f, &conversation, &unknown_delivery).await;
    assert_eq!(result.state, "uncertain");
    assert_eq!(
        result.problem,
        Some(connect_protocol::ContextDeliveryProblem::Unknown)
    );
    assert!(result.provider_ref.is_none());
    let mut retry = start(f, key, endpoint, "behaviour-unknown", &unknown)
        .await
        .unwrap();
    assert_eq!(retry.delivery_id(), unknown_delivery);
    assert!(
        tokio::time::timeout(Duration::from_secs(6), retry.context_ready())
            .await
            .unwrap()
            .is_err()
    );
    let _ = retry.shutdown().await;
    assert_eq!(unknown.provider.creations.load(Ordering::SeqCst), 1);
    assert_eq!(unknown.provider.exports.load(Ordering::SeqCst), 0);
    println!("assistant behaviour: unknown provider outcome never resubmitted");

    for running in [ok, revoked, lost, unknown] {
        running.task.abort();
        let _ = running.task.await;
    }
    assert!(
        public_context::selection(f, key, endpoint).await.current(),
        "assistant sessions retired the public native source"
    );
}

/// Server restart while a provider creation is in flight. `begin_restart`
/// sends a creation the provider never answers; the caller restarts the
/// server; `after_restart` checks that the result stays readable, shows a
/// possible creation without confirmation, and that the new server never
/// submits the creation again.
pub(super) struct RestartCase {
    stall: Running,
    conversation: String,
    delivery: String,
    /// A second session whose creation the provider confirmed before the
    /// restart; its export is still unanswered. Owner path only: the old
    /// path admits one provider session at a time.
    confirmed: Option<(Running, String)>,
}

pub(super) async fn begin_restart(f: &Fixture, key: &str, endpoint: &str) -> RestartCase {
    let conversation = public_context::selection(f, key, endpoint)
        .await
        .target()
        .connection
        .conversation_id
        .clone();
    let stall = provider(Mode::Stall, "behaviour-restart").await;
    let session = start(f, key, endpoint, "behaviour-restart", &stall)
        .await
        .unwrap();
    let delivery = session.delivery_id().to_owned();
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    while stall.provider.creations.load(Ordering::SeqCst) == 0 {
        assert!(tokio::time::Instant::now() < until, "creation never sent");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(session);
    if std::env::var_os("CONNECT_ASSISTANT_OWNER_PATH").is_none() {
        return RestartCase {
            stall,
            conversation,
            delivery,
            confirmed: None,
        };
    }
    let confirmed = provider(Mode::StallExport, "behaviour-restart-confirmed").await;
    let session = start(f, key, endpoint, "behaviour-restart-confirmed", &confirmed)
        .await
        .unwrap();
    let confirmed_delivery = session.delivery_id().to_owned();
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    while confirmed.provider.exports.load(Ordering::SeqCst) == 0 {
        assert!(tokio::time::Instant::now() < until, "export never sent");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(session);
    RestartCase {
        stall,
        conversation,
        delivery,
        confirmed: Some((confirmed, confirmed_delivery)),
    }
}

pub(super) async fn after_restart(f: &Fixture, case: RestartCase) {
    let result = receipt(f, &case.conversation, &case.delivery).await;
    assert_ne!(result.state, "delivered");
    assert!(result.provider_ref.is_none());
    let lifecycle = result.lifecycle.as_ref().unwrap();
    assert!(lifecycle.creation_admitted && !lifecycle.creation_confirmed);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(case.stall.provider.creations.load(Ordering::SeqCst), 1);
    // A creation the provider confirmed before the restart stays confirmed,
    // with its reference; the unanswered export is not claimed delivered.
    let Some((running, confirmed_delivery)) = case.confirmed else {
        println!("assistant behaviour: restart kept the result and never resubmitted the creation");
        case.stall.task.abort();
        let _ = case.stall.task.await;
        return;
    };
    let confirmed = receipt(f, &case.conversation, &confirmed_delivery).await;
    assert_eq!(confirmed.state, "uncertain");
    assert_eq!(
        confirmed.provider_ref.as_deref(),
        Some("behaviour-restart-confirmed")
    );
    let lifecycle = confirmed.lifecycle.as_ref().unwrap();
    assert!(lifecycle.creation_admitted && lifecycle.creation_confirmed);
    assert!(!lifecycle.delivery_confirmed);
    assert_eq!(running.provider.creations.load(Ordering::SeqCst), 1);
    assert_eq!(running.provider.exports.load(Ordering::SeqCst), 1);
    println!("assistant behaviour: restart kept the result and never resubmitted the creation");
    println!("assistant behaviour: restart kept a confirmed creation and never resubmitted it");
    case.stall.task.abort();
    let _ = case.stall.task.await;
    running.task.abort();
    let _ = running.task.await;
}
