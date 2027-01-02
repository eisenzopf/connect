#![allow(clippy::unwrap_used)] // Integration assertions deliberately panic.

mod gate3_support;
#[path = "support/outbound_sip.rs"]
mod outbound_sip;
use outbound_sip::OutboundHarness;

use connect_client::ClientConfig;
use connect_protocol::{Operation, Outcome, SipLeg};
use connect_server::{
    cli::init,
    config::{InboundMediaRoute, ServerConfig, SipMediaConfig},
    runtime::RunningServer,
};
use connect_store::{Scope, Store, VoiceRoute};
use gate3_support::FakeVapi;
use rvoip_sip::{AudioFrame, Config as SipConfig, StreamPeer};
use std::time::Duration;

fn free_udp_address() -> std::net::SocketAddr {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.local_addr().unwrap()
}

/// Calls a phone from the running Session. The wire no longer accepts this
/// older command; the server itself still carries it out.
fn dial(harness: &OutboundHarness, request: &str, destination: String) -> SipLeg {
    match harness.execute(Operation::SipDial {
        request_id: request.into(),
        conversation_id: harness.conversation_id.clone(),
        session_id: harness.session_id.clone(),
        destination,
    }) {
        Outcome::SipLeg(leg) => leg,
        other => panic!("expected a phone call, got {other:?}"),
    }
}

fn end(harness: &OutboundHarness, request: &str, leg: &str) {
    harness.execute(Operation::SipEnd {
        request_id: request.into(),
        conversation_id: harness.conversation_id.clone(),
        sip_leg_id: leg.into(),
    });
}

/// Reads the conversation's context. While a Session change is being published
/// the server asks for the same read again, so this does that.
async fn context_of(
    server: &RunningServer,
    credential: &str,
    conversation: &str,
) -> connect_protocol::ContextView {
    loop {
        match server.store.execute(
            credential,
            &Operation::ContextView {
                conversation_id: conversation.into(),
                limit: 100,
            },
        ) {
            Ok(Outcome::ContextView(value)) => return value,
            Err(error) if error.code == "authority-busy" => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            other => panic!("expected context, got {other:?}"),
        }
    }
}

/// A server that takes phone calls for one assistant.
struct Inbound {
    _temporary: tempfile::TempDir,
    fake: FakeVapi,
    server: RunningServer,
    sip_address: std::net::SocketAddr,
    credential_id: String,
    conversation: connect_protocol::Conversation,
}

/// With `assistant_login` the assistant has a credential of its own besides
/// the voice route.
async fn inbound(assistant_login: bool) -> Inbound {
    let fake = FakeVapi::start().await;
    let temporary = tempfile::tempdir().unwrap();
    let directory = temporary.path().join("state");
    init::initialize(&directory, true, "127.0.0.1:0".parse().unwrap()).unwrap();
    let mut config = ServerConfig::load(&directory.join("server.toml")).unwrap();
    let app = ClientConfig::load(&directory.join("reviews.toml")).unwrap();
    let agent = ClientConfig::load(&directory.join("agent.toml")).unwrap();
    let store = Store::open(&config.database, config.limits.clone()).unwrap();
    // A writing process binds the installation's journal before it changes anything.
    connect_service::Service::mount_connector_store(&store).unwrap();
    let expiry = chrono::Utc::now().timestamp() + 3600;
    let operator = store
        .issue(&app.identity_id, Scope::operator(), expiry)
        .unwrap();
    let app_key = store
        .issue(
            &app.identity_id,
            Scope::communications(vec![agent.identity_id.clone()]),
            expiry,
        )
        .unwrap();
    let conversation = match store
        .execute(
            &app_key.id,
            &Operation::Create {
                request_id: "sip-create".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![agent
                    .identity_id
                    .clone()]),
            },
        )
        .unwrap()
    {
        Outcome::Conversation(value) => value,
        other => panic!("expected conversation, got {other:?}"),
    };
    store
        .execute(
            &app_key.id,
            &Operation::Send {
                request_id: "sip-context".into(),
                conversation_id: conversation.id.clone(),
                message: connect_protocol::messages::MessageDraft::text_all(
                    "The SIP route fact is amber-four.",
                ),
            },
        )
        .unwrap();
    store
        .configure_voice_route(
            &operator.id,
            &VoiceRoute {
                id: "sip-vapi-route".into(),
                conversation_id: conversation.id.clone(),
                identity_id: agent.identity_id.clone(),
                assistant_id: "12345678-1234-1234-1234-123456789012".into(),
                phone_number_id: "12345678-1234-1234-1234-123456789013".into(),
                destinations: vec!["+14155550101".into()],
                enabled: true,
            },
        )
        .unwrap();
    if assistant_login {
        // The assistant answers the call, so it needs a credential of its own. A
        // voice route names none; the connector route of the same assistant does.
        let assistant = store
            .issue(
                &agent.identity_id,
                Scope::communications(vec![app.identity_id.clone()]),
                expiry,
            )
            .unwrap();
        store
            .configure_route(
                &operator.id,
                &connect_store::Route {
                    id: "sip-vapi-assistant".into(),
                    identity_id: agent.identity_id.clone(),
                    credential_id: assistant.id,
                    conversation_id: conversation.id.clone(),
                    connector: "vapi".into(),
                    target: "12345678-1234-1234-1234-123456789012".into(),
                    source: None,
                    enabled: true,
                    incoming_to: connect_protocol::messages::MessageAudience::all(),
                },
            )
            .unwrap();
    }
    let sip_address = free_udp_address();
    config.sip = Some(SipMediaConfig {
        // The test phone calls from this machine, an internal address.
        carrier_networks: vec!["127.0.0.1".parse().unwrap()],
        bind: sip_address,
        media_bind_ip: None,
        advertised: None,
        media_public: None,
        outbound: None,
        route: InboundMediaRoute {
            credential_id: app_key.id.clone(),
            conversation_id: conversation.id.clone(),
            assistant_identity_id: agent.identity_id.clone(),
            session_id: None,
        },
    });
    drop(store);

    let server = RunningServer::start_with_vapi_media(config, None, fake.adapter.clone())
        .await
        .unwrap();
    Inbound {
        _temporary: temporary,
        fake,
        server,
        sip_address,
        credential_id: app_key.id,
        conversation,
    }
}

/// A voice route says which assistant speaks, not that it accepts. Without a
/// credential of its own the assistant cannot accept, so the caller is turned
/// away before anything is made.
#[tokio::test(flavor = "multi_thread")]
async fn a_voice_route_alone_refuses_the_call_and_starts_nothing() {
    let Inbound {
        _temporary,
        mut fake,
        server,
        sip_address,
        credential_id,
        conversation,
    } = inbound(false).await;
    let mut caller = StreamPeer::with_config(SipConfig::local("caller", free_udp_address().port()))
        .await
        .unwrap();
    let call_id = caller
        .invite(format!("sip:connect@{sip_address}"))
        .send()
        .await
        .unwrap();
    let Err(refusal) =
        tokio::time::timeout(Duration::from_secs(10), caller.wait_for_answered(&call_id))
            .await
            .unwrap()
    else {
        panic!("a call was answered for an assistant that cannot accept it");
    };
    let rvoip_sip::SessionError::Other(reason) = refusal else {
        panic!("expected the server's refusal, got {refusal}");
    };
    assert!(reason.starts_with("Call failed with 403"), "{reason}");
    fake.assert_no_message("create-call").await;
    assert_eq!(server.store.runtime_session_count_for_test().unwrap(), 0);
    let context = context_of(&server, &credential_id, &conversation.id).await;
    assert!(
        !context
            .items
            .iter()
            .any(|item| item.kind.starts_with("session")),
        "the refused call left a trace in the conversation"
    );
    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

/// The context tells each step of a Session as `session_control` with the
/// Session as it was then.
fn says_ended(item: &connect_protocol::ContextItem) -> bool {
    item.kind == "session_control"
        && serde_json::from_str::<serde_json::Value>(&item.body)
            .is_ok_and(|session| session["state"] == "ended")
}

#[tokio::test(flavor = "multi_thread")]
async fn inbound_sip_uses_configured_authority_and_bridges_vapi_audio() {
    let _ = tracing_subscriber::fmt::try_init();
    let Inbound {
        _temporary,
        mut fake,
        server,
        sip_address,
        credential_id,
        conversation,
    } = inbound(true).await;
    assert_eq!(server.sip_address, Some(sip_address));
    let caller_address = free_udp_address();
    let mut caller = StreamPeer::with_config(SipConfig::local("caller", caller_address.port()))
        .await
        .unwrap();
    let call_id = caller
        .invite(format!("sip:connect@{sip_address}"))
        .send()
        .await
        .unwrap();
    let call = tokio::time::timeout(Duration::from_secs(10), caller.wait_for_answered(&call_id))
        .await
        .unwrap()
        .unwrap();
    let context = fake.next("add-message").await.to_string();
    assert!(context.contains("amber-four"));
    assert_eq!(server.store.runtime_session_count_for_test().unwrap(), 1);

    let (sender, mut receiver) = call.audio().await.unwrap().split();
    for sequence in 0..4 {
        sender
            .send(AudioFrame::new(vec![1200; 160], 8_000, 1, sequence * 160))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(fake.next("audio").await["size"], 160);
    let returned = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .expect("Vapi audio should reach the SIP caller");
    assert_eq!(returned.sample_rate, 8_000);
    assert!(!returned.samples.is_empty());

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let context = context_of(&server, &credential_id, &conversation.id).await;
            if context
                .items
                .iter()
                .any(|item| item.kind == "voice_transcript")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    // The paired Vapi supervisor may already have converged the SIP dialog
    // after its final report. A second local hangup is idempotent at Connect's
    // durable Session boundary even when the peer handle is already gone.
    let _ = call.hangup().await;
    let context = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let value = context_of(&server, &credential_id, &conversation.id).await;
            if value.items.iter().any(says_ended) {
                break value;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(context
        .items
        .iter()
        .any(|item| item.kind == "voice_transcript"));
    assert!(
        !conversation.closed,
        "a bounded SIP leg keeps its conversation"
    );

    caller.shutdown().await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn sdk_originates_sip_inside_the_durable_session_and_bridges_vapi_audio() {
    let _ = tracing_subscriber::fmt::try_init();
    let mut harness = OutboundHarness::start().await;
    let peer_address = free_udp_address();
    let mut peer = StreamPeer::with_config(SipConfig::local("peer", peer_address.port()))
        .await
        .unwrap();
    let leg = dial(
        &harness,
        "outbound-sip-dial",
        format!("sip:peer@{peer_address}"),
    );
    assert_eq!(leg.state, "pending");
    let incoming = tokio::time::timeout(Duration::from_secs(10), peer.wait_for_incoming())
        .await
        .unwrap()
        .unwrap();
    let call = incoming.accept().await.unwrap();
    let context = harness.fake.next("add-message").await.to_string();
    assert!(context.contains("violet-nine"));

    let (sender, mut receiver) = call.audio().await.unwrap().split();
    for sequence in 0..4 {
        sender
            .send(AudioFrame::new(vec![1400; 160], 8_000, 1, sequence * 160))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(harness.fake.next("audio").await["size"], 160);
    let returned = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .expect("Vapi audio should reach the outbound SIP peer");
    assert_eq!(returned.sample_rate, 8_000);

    let active = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = harness
                .client
                .sip_status(&harness.conversation_id, &leg.id)
                .await
                .unwrap();
            if current.state == "active" {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(active.connection_id.is_some());
    end(&harness, "outbound-sip-end", &leg.id);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = harness
                .client
                .sip_status(&harness.conversation_id, &leg.id)
                .await
                .unwrap();
            if current.state == "ended" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    drop(sender);
    drop(receiver);
    drop(call);
    peer.shutdown().await.unwrap();
    harness.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sdk_sip_busy_cancel_and_no_answer_have_stable_terminal_states() {
    let mut harness = OutboundHarness::start().await;
    let busy_address = free_udp_address();
    let mut busy_peer = StreamPeer::with_config(SipConfig::local("busy-peer", busy_address.port()))
        .await
        .unwrap();
    let busy = dial(
        &harness,
        "outbound-sip-busy",
        format!("sip:peer@{busy_address}"),
    );
    tokio::time::timeout(Duration::from_secs(5), busy_peer.wait_for_incoming())
        .await
        .unwrap()
        .unwrap()
        .reject_busy();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = harness
                .client
                .sip_status(&harness.conversation_id, &busy.id)
                .await
                .unwrap();
            if current.state == "failed" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    busy_peer.shutdown().await.unwrap();
    harness.shutdown().await;

    let mut harness = OutboundHarness::start().await;
    let cancel_address = free_udp_address();
    let mut cancel_peer =
        StreamPeer::with_config(SipConfig::local("cancel-peer", cancel_address.port()))
            .await
            .unwrap();
    let cancelled = dial(
        &harness,
        "outbound-sip-cancel-before-answer",
        format!("sip:peer@{cancel_address}"),
    );
    let unanswered = tokio::time::timeout(Duration::from_secs(5), cancel_peer.wait_for_incoming())
        .await
        .unwrap()
        .unwrap();
    end(
        &harness,
        "outbound-sip-cancel-before-answer-end",
        &cancelled.id,
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = harness
                .client
                .sip_status(&harness.conversation_id, &cancelled.id)
                .await
                .unwrap();
            if current.state == "cancelled" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    drop(unanswered);
    cancel_peer.shutdown().await.unwrap();
    harness.shutdown().await;

    let mut harness = OutboundHarness::start().await;
    let no_answer_address = free_udp_address();
    let mut no_answer_peer =
        StreamPeer::with_config(SipConfig::local("no-answer-peer", no_answer_address.port()))
            .await
            .unwrap();
    let no_answer = dial(
        &harness,
        "outbound-sip-no-answer",
        format!("sip:peer@{no_answer_address}"),
    );
    let _unanswered =
        tokio::time::timeout(Duration::from_secs(5), no_answer_peer.wait_for_incoming())
            .await
            .unwrap()
            .unwrap();
    tokio::time::timeout(Duration::from_secs(35), async {
        loop {
            let current = harness
                .client
                .sip_status(&harness.conversation_id, &no_answer.id)
                .await
                .unwrap();
            if current.state == "failed" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();

    no_answer_peer.shutdown().await.unwrap();
    harness.shutdown().await;
}
