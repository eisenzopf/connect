//! A person moves to a phone while the hosted assistant is in their call.
//!
//! The phone is a loopback SIP user agent and the assistant's provider is a
//! loopback stand-in that speaks the provider's HTTP and WebSocket protocol.
//! The server hosts the assistant as it does at start-up. No provider key, no
//! paid call, no SQL.
use super::*;

use axum::{
    extract::{
        ws::{Message, WebSocket},
        State, WebSocketUpgrade,
    },
    routing::{get, post},
    Json, Router,
};
use connect_client::{
    application::ApplicationClient,
    canonical::CanonicalHttpClient,
    session_control::{Action, Request},
};
use connect_protocol::provisioning::*;
use connect_protocol::routing::{ReachabilityPolicy, RouteMedium};
use connect_server::{assistant_vapi::*, private_vapi::ProviderSecrets};
use connect_store::{DiscoveryRuntime, EndpointProfile, EndpointRuntime, VoiceRoute};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};

const ASSISTANT_ID: &str = "12345678-1234-1234-1234-123456789012";
const SECRET_REF: &str = "moved_phone_assistant_secret";
const TOKEN: &str = "moved-phone-assistant-token";

/// The stand-in provider: it answers creations, counts the audible sound it
/// hears, and speaks when told to.
#[derive(Clone, Default)]
struct Provider {
    base: String,
    creates: Arc<AtomicUsize>,
    heard: Arc<AtomicUsize>,
    speaking: Arc<AtomicBool>,
}

async fn create_call(
    State(s): State<Provider>,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> Result<Json<Value>, axum::http::StatusCode> {
    let bearer = headers.get("authorization").and_then(|v| v.to_str().ok());
    if bearer != Some(&format!("Bearer {TOKEN}")) || body["assistantId"] != ASSISTANT_ID {
        return Err(axum::http::StatusCode::BAD_REQUEST);
    }
    let n = s.creates.fetch_add(1, Ordering::SeqCst);
    let base = s.base.replace("http:", "ws:");
    Ok(Json(json!({
        "id": format!("assistant-call-{n}"),
        "transport": {"websocketCallUrl": format!("{base}/assistant-call-{n}/transport")}
    })))
}

async fn transport(
    State(s): State<Provider>,
    ws: WebSocketUpgrade,
) -> impl axum::response::IntoResponse {
    ws.on_upgrade(move |ws| socket(s, ws))
}

async fn socket(s: Provider, mut ws: WebSocket) {
    let mut frames = tokio::time::interval(Duration::from_millis(20));
    frames.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = frames.tick() => {
                if s.speaking.load(Ordering::SeqCst)
                    && ws.send(Message::Binary(marked_frame().into())).await.is_err()
                {
                    return;
                }
            }
            frame = ws.recv() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let told: Value = serde_json::from_str(&text).unwrap_or_default();
                    let answer = match told["type"].as_str() {
                        Some("add-message") => json!({
                            "type":"conversation-update",
                            "messagesOpenAIFormatted":[told["message"].clone()],
                        }),
                        Some("end-call") => json!({"type":"status-update","status":"ended"}),
                        _ => continue,
                    };
                    let _ = ws.send(Message::Text(answer.to_string().into())).await;
                }
                Some(Ok(Message::Binary(bytes))) if audible(&bytes) => {
                    s.heard.fetch_add(1, Ordering::SeqCst);
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
                _ => {}
            }
        }
    }
}

async fn start_provider() -> (Provider, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = Provider {
        base: format!("http://{}", listener.local_addr().unwrap()),
        ..Default::default()
    };
    let app = Router::new()
        .route("/call", post(create_call))
        .route("/{call}/transport", get(transport))
        .with_state(provider.clone());
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (provider, task)
}

struct Assistant {
    identity: String,
    participant: String,
    epoch: u64,
    config: CanonicalClientConfig,
    endpoint: String,
    provider: Provider,
    provider_task: tokio::task::JoinHandle<()>,
}
impl Drop for Assistant {
    fn drop(&mut self) {
        self.provider_task.abort();
    }
}

/// Provision the AI identity, add it to the call's conversation, give it a
/// signed native peer and a verified provider endpoint, and route its voice.
async fn add_assistant(host: &Host, cid: &str) -> Assistant {
    let mut admin = ApplicationClient::open(host.http_config(&host.admin))
        .await
        .unwrap();
    let ProvisioningOutcome::Identity { identity_id, .. } = admin
        .provision(ProvisioningCommand::Identity {
            operation_id: "assistant-identity".into(),
            alias: "assistant-beside-a-phone".into(),
            kind: IdentityKind::Ai,
            display_name: None,
        })
        .await
        .unwrap()
    else {
        panic!("identity outcome")
    };
    let mut owner = CanonicalHttpClient::open(host.http_config(&host.owner.credential))
        .await
        .unwrap();
    let revision = owner
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap()
        .revision;
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = owner
        .participant_change(
            cid,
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
    let (config, _) = host.device(
        &identity_id,
        "assistant-peer",
        &["stream.subscribe", "stream.unsubscribe"],
    );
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
    // The operator's assignment of the assistant's voice to this conversation.
    let store = &host.server().store;
    let operator = store.authenticate(&host.admin).unwrap().credential_id;
    store
        .configure_voice_route(
            &operator,
            &VoiceRoute {
                id: "assistant-voice".into(),
                conversation_id: cid.to_owned(),
                identity_id: identity_id.clone(),
                assistant_id: ASSISTANT_ID.into(),
                phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
                destinations: vec!["+15555550100".into()],
                enabled: true,
            },
        )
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

/// The server's assistant host for this assistant, as a server composes it
/// at start-up from its public assistant settings.
fn host_assistant(host: &Host, a: &Assistant) -> Arc<PublicVapiCoordinator> {
    let endpoints = EndpointRuntime::new(vec![EndpointProfile {
        transport: EndpointTransport::VapiVoice,
        media: vec![RouteMedium::Audio],
    }])
    .unwrap()
    .with_secret_refs(vec![(EndpointTransport::VapiVoice, SECRET_REF.into())])
    .unwrap();
    let secrets: ProviderSecrets = Arc::new(|reference| {
        if reference != SECRET_REF {
            return Err(connect_protocol::Error::forbidden());
        }
        connect_server::secrets::SecretValue::new(TOKEN.into())
            .map_err(|_| connect_protocol::Error::forbidden())
    });
    PublicVapiCoordinator::install(
        &host.server().service,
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
            reachability: ReachabilityPolicy::AllowUnknown,
        }],
        secrets,
    )
    .unwrap()
}

fn session_request(cid: &str, operation: &str, revision: u64, action: Action) -> Request {
    Request {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action,
    }
}

/// What the host reports once the assistant has joined or stopped.
async fn settled(
    coordinator: &PublicVapiCoordinator,
    cid: &str,
    a: &Assistant,
) -> AssistantVapiStatus {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut state = coordinator
            .watch_job(cid, SESSION, &a.identity, a.epoch, "assistant-accept")
            .await
            .unwrap();
        let settled = state
            .wait_for(|s| {
                matches!(
                    s,
                    AssistantVapiStatus::ContextReady
                        | AssistantVapiStatus::HearsPartly { .. }
                        | AssistantVapiStatus::Stopped { .. }
                )
            })
            .await
            .unwrap();
        settled.clone()
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the assistant did not settle: {:?}",
            coordinator.status(cid, SESSION, &a.identity, a.epoch)
        )
    })
}

/// The assistant accepts the invitation.
async fn join_assistant(a: &Assistant, cid: &str, revision: u64) -> CanonicalClient {
    let mut ai = CanonicalClient::open(a.config.clone()).await.unwrap();
    ai.session_command(Request {
        by_participant: Some(a.participant.clone()),
        ..session_request(
            cid,
            "assistant-accept",
            revision,
            Action::Accept {
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        )
    })
    .await
    .unwrap();
    ai
}

fn invitation(a: &Assistant) -> Action {
    Action::Invite {
        participants: vec![a.participant.clone()],
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: json!({"audio":["g.711-mu"]}),
    }
}

/// The assistant's own connection, as the owner reads it.
async fn assistant_connection(host: &Host, cid: &str, a: &Assistant) -> String {
    let mut owner = CanonicalHttpClient::open(host.http_config(&host.owner.credential))
        .await
        .unwrap();
    let page = owner
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    page.items
        .into_iter()
        .find_map(|item| match serde_json::from_value(item).unwrap() {
            SnapshotItem::Connection(c) if c.participant_id == a.participant => {
                Some(c.connection_id)
            }
            _ => None,
        })
        .expect("the assistant's connection")
}

/// `speak` runs every 20 ms until the provider has heard half a second more.
async fn provider_hears(provider: &Provider, mut speak: impl AsyncFnMut()) -> bool {
    let wanted = provider.heard.load(Ordering::SeqCst) + 25;
    let until = Instant::now() + Duration::from_secs(8);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    while Instant::now() < until {
        tick.tick().await;
        speak().await;
        if provider.heard.load(Ordering::SeqCst) >= wanted {
            return true;
        }
    }
    false
}

/// The call has two ends, a person and the assistant. The person moves to a
/// phone: the phone is called once and stays, and both hear each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_person_talking_with_the_assistant_moves_to_a_phone_and_both_hear_each_other() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut old = CanonicalClient::open(host.owner.clone()).await.unwrap();
    let mut input = connect_client::conversations::CreateRequest::persistent(vec![]);
    input.tenant_id = Some(TENANT.into());
    let cid = old
        .create_conversation("assistant-room", input)
        .await
        .unwrap()
        .id;
    let a = add_assistant(&host, &cid).await;
    let coordinator = host_assistant(&host, &a);
    old.session_command(Request {
        expected_revision: None,
        ..session_request(&cid, "assistant-invite", 0, invitation(&a))
    })
    .await
    .unwrap();
    let ai = join_assistant(&a, &cid, 0).await;
    let told = receive_control(&mut old).await.unwrap();
    assert_eq!(told.kind(), "session.accept", "{told:?}");
    let handle = join_audio(&mut old, &cid, "owner-offer", OLD, "old-voice").await;
    wait_completed(&host, &host.owner.credential, &cid, "owner-offer").await;
    assert_eq!(
        settled(&coordinator, &cid, &a).await,
        AssistantVapiStatus::ContextReady
    );
    subscribe_to(
        &mut old,
        &cid,
        OLD,
        "owner-hears-the-assistant",
        1,
        &json!([{"from_participant":a.participant,"kinds":["audio"]}]),
        &pcmu_capabilities(),
    )
    .await;
    let mut owner = Party::new(old, OLD, handle, 0x6f6c_6401);
    assert!(
        provider_hears(&a.provider, async || owner.speak().unwrap()).await,
        "the assistant hears the device before the move"
    );

    let (reader, _) = host.device(&host.owner.identity_id, "owner-reader", &[]);
    let revision = topology_revision(&reader, &cid).await;
    let mut command = replace_command("owner-to-phone", &cid, revision, &route.endpoint);
    let kept = assistant_connection(&host, &cid, &a).await;
    let TransitionIntent::Replace {
        retained_connid, ..
    } = &mut command.intent
    else {
        unreachable!()
    };
    *retained_connid = kept;
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    controller.http.transition(command.clone()).await.unwrap();
    let done = answer_and_confirm(&route.phone, &mut controller, &command).await;
    assert_eq!(
        state_of(&done),
        "completed",
        "{}",
        serde_json::to_value(&done).unwrap()
    );
    assert_eq!(route.phone.calls(), 1);

    assert!(
        provider_hears(&a.provider, async || route.phone.speak().await).await,
        "the assistant hears the phone"
    );
    route.phone.drain().await;
    assert_eq!(
        route.phone.listen(Duration::from_millis(600)).await,
        0,
        "silence at the phone while nobody speaks"
    );
    a.provider.speaking.store(true, Ordering::SeqCst);
    let heard = route.phone.listen(Duration::from_secs(2)).await;
    a.provider.speaking.store(false, Ordering::SeqCst);
    assert!(heard > 30, "the phone hears the assistant: {heard} frames");
    assert_eq!(
        route.phone.count(Method::Bye),
        0,
        "the answered phone is not hung up"
    );
    assert_eq!(
        a.provider.creates.load(Ordering::SeqCst),
        1,
        "one provider call"
    );
    assert_eq!(
        coordinator.status(&cid, SESSION, &a.identity, a.epoch),
        Some(AssistantVapiStatus::ContextReady)
    );
    ai.close();
    let _ = owner.client.shutdown().await;
    host.finish().await;
}

/// With somebody else in the call too, the phone could not take everybody
/// along. The move is refused before the phone is called, and the call goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_phone_rings_for_a_move_beside_another_person_and_the_assistant() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let a = add_assistant(&host, &call.cid).await;
    let coordinator = host_assistant(&host, &a);
    let (reader, _) = host.device(&host.owner.identity_id, "owner-reader", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let mut owner = CanonicalHttpClient::open(host.http_config(&host.owner.credential))
        .await
        .unwrap();
    owner
        .session_command(Request {
            by_participant: Some(call.owner_participant.clone()),
            ..session_request(&call.cid, "assistant-invite", revision, invitation(&a))
        })
        .await
        .unwrap();
    let revision = topology_revision(&reader, &call.cid).await;
    let ai = join_assistant(&a, &call.cid, revision).await;
    assert_eq!(
        settled(&coordinator, &call.cid, &a).await,
        AssistantVapiStatus::ContextReady
    );

    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("owner-to-phone", &call.cid, revision, &route.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    assert_unsupported_phone_move(controller.http.transition(command).await.unwrap_err());
    natives_still_talk(&mut call, "after the refused move").await;
    assert_eq!(route.phone.calls(), 0, "the phone is never called");
    ai.close();
    close(call).await;
    host.finish().await;
}

/// A phone that a move put on the call is heard by the person of that move
/// only. An assistant that is invited afterwards talks with the other person
/// and says, in its status, that it cannot hear somebody in the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_assistant_invited_after_the_move_says_that_it_cannot_hear_the_phone() {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let mut call = establish_call(&host).await;
    let (transfer, _) = transfer_to_phone(&host, &call, &route, "owner-to-phone").await;
    let a = add_assistant(&host, &call.cid).await;
    let coordinator = host_assistant(&host, &a);
    let revision = topology_revision(&transfer.reader, &call.cid).await;
    let mut owner = CanonicalHttpClient::open(host.http_config(&host.owner.credential))
        .await
        .unwrap();
    owner
        .session_command(Request {
            by_participant: Some(call.owner_participant.clone()),
            ..session_request(&call.cid, "assistant-invite", revision, invitation(&a))
        })
        .await
        .unwrap();
    let revision = topology_revision(&transfer.reader, &call.cid).await;
    let ai = join_assistant(&a, &call.cid, revision).await;
    assert_eq!(
        settled(&coordinator, &call.cid, &a).await,
        AssistantVapiStatus::HearsPartly {
            problem: "incompatible-capabilities".into()
        }
    );
    assert!(
        provider_hears(&a.provider, async || call.remote.speak().unwrap()).await,
        "the assistant hears the person on a device"
    );
    assert!(phone_hears(&mut call.remote, &route.phone).await > 30);
    assert!(hears_phone(&route.phone, &mut call.remote).await > 30);
    ai.close();
    close(call).await;
    host.finish().await;
}
