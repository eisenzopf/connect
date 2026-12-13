#![allow(clippy::unwrap_used)] // Integration assertions deliberately panic.

mod gate3_support;

use connect_client::ClientConfig;
use connect_protocol::{Operation, Outcome};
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

#[tokio::test]
async fn inbound_sip_uses_configured_authority_and_bridges_vapi_audio() {
    let _ = tracing_subscriber::fmt::try_init();
    let mut fake = FakeVapi::start().await;
    let temporary = tempfile::tempdir().unwrap();
    let directory = temporary.path().join("state");
    init::initialize(&directory, true, "127.0.0.1:0".parse().unwrap()).unwrap();
    let mut config = ServerConfig::load(&directory.join("server.toml")).unwrap();
    let app = ClientConfig::load(&directory.join("reviews.toml")).unwrap();
    let agent = ClientConfig::load(&directory.join("agent.toml")).unwrap();
    let store = Store::open(&config.database, config.limits.clone()).unwrap();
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
    let sip_address = free_udp_address();
    config.sip = Some(SipMediaConfig {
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
            let context = match server
                .store
                .execute(
                    &app_key.id,
                    &Operation::ContextView {
                        conversation_id: conversation.id.clone(),
                        limit: 100,
                    },
                )
                .unwrap()
            {
                Outcome::ContextView(value) => value,
                other => panic!("expected context, got {other:?}"),
            };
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
            let value = match server
                .store
                .execute(
                    &app_key.id,
                    &Operation::ContextView {
                        conversation_id: conversation.id.clone(),
                        limit: 100,
                    },
                )
                .unwrap()
            {
                Outcome::ContextView(value) => value,
                other => panic!("expected context, got {other:?}"),
            };
            if value.items.iter().any(|item| item.kind == "session_ended") {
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

// The SDK-originated SIP tests that lived here dialled through the legacy
// application API (`ConnectClient::sip_dial`), which the service refuses
// with `unsupported-command` (connect_protocol::application_api::response_kind
// returns None for SipDial; that refusal predates the squashed history at
// c365c5c4, 2026-12-03). Their behaviour is covered on the canonical API:
// - origination, answer and media: telephone/initial.rs
//   production_initial_telephone_public_invite_records_real_answer_and_guarded_admission_once
//   and initial_sip_media.rs actual_initial_sip_admits_guarded_media..., plus
//   the inbound VAPI bridge test above and gate3_vapi_media;
// - busy: initial_sip_media.rs
//   initial_sip_remote_decline_cannot_mint_an_answer_or_admit_media;
// - cancel while ringing: telephone/initial.rs
//   production_initial_telephone_public_end_while_ringing_cancels_exact_dialog;
// - no answer: telephone/initial.rs
//   production_initial_telephone_no_answer_deadline_replay_never_redials.
