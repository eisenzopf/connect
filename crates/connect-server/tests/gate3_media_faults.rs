#![allow(clippy::unwrap_used)] // Bounded integration assertions deliberately panic.

use connect_client::{ClientConfig, ConnectClient};
use connect_protocol::events::SnapshotItem;
use connect_protocol::media_profile::{AUDIO_FRAME_DURATION, AUDIO_QUEUE_CAPACITY};
use connect_server::{cli::init, config::ServerConfig, runtime::RunningServer};
use connect_store::Scope;
use std::time::{Duration, Instant};

mod gate3_support;
use gate3_support::wire_audio::{accepted_audio, wait_binding_ended, WireAudioPeer};

#[tokio::test]
async fn reordered_rtp_unknown_stream_burst_and_peer_drop_preserve_control() {
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("state");
    init::initialize(&directory, true, "127.0.0.1:0".parse().unwrap()).unwrap();
    let config = ServerConfig::load(&directory.join("server.toml")).unwrap();
    let server = RunningServer::start_local(config, Some("127.0.0.1:0".parse().unwrap()), false)
        .await
        .unwrap();
    let mut bindings = server.store.session_socket_trace_for_test().unwrap();
    let mut app_config = ClientConfig::load(&directory.join("reviews.toml")).unwrap();
    let mut agent_config = ClientConfig::load(&directory.join("agent.toml")).unwrap();
    let app_identity = app_config.identity_id.clone();
    let agent_identity = agent_config.identity_id.clone();
    for (config, remote) in [
        (&mut app_config, agent_identity),
        (&mut agent_config, app_identity.clone()),
    ] {
        let mut scope = Scope::communications(vec![remote]);
        if config.identity_id == app_identity {
            scope.operations.push("conversation.get".into());
        }
        let key = server
            .store
            .issue(
                &config.identity_id,
                scope,
                chrono::Utc::now().timestamp() + 60,
            )
            .unwrap();
        config.endpoint = server.address;
        config.credential = key.token;
        config.credential_id = key.id;
    }
    let (mut app, conversation, session) =
        accepted_audio(&server, &app_config, &agent_config).await;
    let mut agent = ConnectClient::open(agent_config.clone()).await.unwrap();
    let wire = WireAudioPeer::open(
        &app_config,
        &conversation.id,
        &session.id,
        &agent_config.identity_id,
        "wire-publisher",
    )
    .await;
    let mut audio = agent
        .open_native_audio(&conversation.id, &session.id, &app_config.identity_id)
        .await
        .unwrap();
    agent
        .subscribe_native_audio(&audio, "wire-publisher")
        .await
        .unwrap();
    wire.send(0, wire.local_id, 0);
    tokio::time::sleep(Duration::from_millis(30)).await;
    wire.send(1, wire.local_id, 1);
    audio.receive(Duration::from_secs(2)).await.unwrap();
    // Deliberately send RTP sequence/timestamps 10,12,11,14: one
    // reordered packet plus one missing packet, on actual QUIC datagrams.
    for sequence in [10, 12, 11, 14] {
        wire.send(sequence, wire.local_id, sequence as u8);
        let frame = audio.receive(Duration::from_secs(2)).await.unwrap();
        assert_eq!(frame.payload, vec![sequence as u8; 160]);
        assert_eq!(frame.timestamp_rtp, sequence * 160);
    }
    wire.send(15, u16::MAX, 0xfa);
    assert!(
        matches!(
            audio.receive(Duration::from_millis(150)).await,
            Err(connect_client::ClientError::Timeout)
        ),
        "unknown local stream must not be admitted"
    );
    // Stop consuming, deliberately overrun the bounded audio path, and
    // ensure reliable application traffic and terminal events still progress.
    for sequence in 16..1016 {
        wire.send(sequence, wire.local_id, 0x55);
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = Instant::now();
    app.send_message(
        "fault-after-burst",
        &conversation.id,
        "fault-after-burst-message",
        connect_client::MessageDraft::text_all("Control survived the media burst."),
    )
    .await
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    wire.peer
        .connection
        .close(0u32.into(), b"fixture-peer-drop");
    wait_binding_ended(&mut bindings, &session.id, &app_config.credential_id).await;
    // The other physical connection is still live. Retiring it must leave
    // the Session reconnectable, without ending the Conversation.
    agent.close_native_audio(&audio).await.unwrap();
    wait_binding_ended(&mut bindings, &session.id, &agent_config.credential_id).await;
    let page = app
        .conversation_snapshot(
            &conversation.id,
            serde_json::from_value(serde_json::json!({"limit":100})).unwrap(),
        )
        .await
        .unwrap();
    assert!(!page.has_more && page.next_page.is_none());
    let current = page
        .items
        .into_iter()
        .find_map(
            |item| match serde_json::from_value::<SnapshotItem>(item).unwrap() {
                SnapshotItem::Session(s) if s.id == session.id => Some(s),
                _ => None,
            },
        )
        .expect("the Session must remain visible after peer loss");
    assert_eq!(current.state, "accepted");
    assert_eq!(
        app.history(
            &conversation.id,
            serde_json::from_value(serde_json::json!({"limit":100})).unwrap(),
        )
        .await
        .unwrap()
        .messages
        .len(),
        1
    );
    agent.close().await;
    drop(app);
    tokio::time::timeout(Duration::from_secs(5), server.shutdown())
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn production_audio_configuration_obeys_the_frozen_queue_budget() {
    let capacity = AUDIO_QUEUE_CAPACITY.get();
    assert_eq!(
        AUDIO_FRAME_DURATION * capacity as u32,
        Duration::from_millis(200)
    );
    let core = connect_server::media_profile::orchestrator_config();
    assert_eq!(core.audio_queue_capacity, Some(AUDIO_QUEUE_CAPACITY));
    assert_eq!(
        connect_server::media_profile::webrtc_config().audio_queue_capacity,
        Some(AUDIO_QUEUE_CAPACITY)
    );
    let provider = connect_server::media_profile::vapi_config(
        rvoip_vapi::VapiApiKey::new("fixture-only-key").unwrap(),
    );
    provider.validate().unwrap();
    for value in [
        provider.media_queue_capacity,
        provider.startup_audio_frames,
        provider.inbound_queue_capacity,
        provider.outbound_queue_capacity,
    ] {
        assert!(value <= capacity);
    }
    assert!(provider.jitter_target_ceiling_ms <= 200);
}
