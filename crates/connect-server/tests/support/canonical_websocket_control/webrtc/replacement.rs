//! A staged RTC target owns a distinct reservation while decoded old audio continues.
use super::*;
use connect_client::canonical::{CanonicalHttpClient, CommandScope};
use connect_protocol::transitions::{TransitionCommand, TransitionIntent};

async fn target(f: &Fixture) -> (CanonicalClientConfig, String) {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    // Recovery requires the original movement scope, and receiving retained
    // media requires the target's own current subscription permission.
    scope
        .operations
        .extend(["connection.replace".into(), "stream.subscribe".into()]);
    let issued = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut c = f.client.clone();
    c.credential = issued.token;
    c.device_id = "rtc-replacement-device".into();
    c.signing_key_id = "rtc-replacement-key".into();
    c.signing_private_key = f.temp.path().join("rtc-replacement-key.der");
    let public = signing(&c.signing_private_key, &c.signing_algorithm);
    let endpoint = provision_config(f, &c, 2).await;
    f.server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::SigningKey {
                operation_id: "rtc-replacement-enrollment".into(),
                identity_id: c.identity_id.clone(),
                credential_id: issued.id,
                device_id: c.device_id.clone(),
                key_id: c.signing_key_id.clone(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(public),
                not_before: chrono::Utc::now().timestamp() - 1,
                expires_at: chrono::Utc::now().timestamp() + 600,
                expected_revision: None,
            },
        )
        .unwrap();
    (c, endpoint)
}

/// The browser SDK observes the original source scope through the signed target
/// connection. Independent Store assertions cannot substitute for this path.
pub(super) async fn signed_original_status(target: &mut Peer, cid: &str, operation: &str) -> Value {
    let mut request = envelope("operation.get", json!({"operation_id":operation}));
    request["cid"] = json!(cid);
    request["sid"] = json!("http3-media-session");
    request["connid"] = json!("rtc-connection-0");
    let id = target.send(request, true).await;
    let mut status = None;
    for _ in 0..128 {
        let frame = target.read().await;
        // The server also tells this browser about the change on its own.
        if frame.original()["in_reply_to"].is_null() {
            assert_eq!(frame.kind(), "operation.updated", "{:?}", frame.original());
            assert_eq!(frame.original()["payload"]["operation_id"], operation);
            continue;
        }
        assert_eq!(frame.original()["in_reply_to"], id);
        assert_eq!(frame.original()["cid"], cid);
        assert_eq!(frame.original()["sid"], "http3-media-session");
        assert_eq!(frame.original()["connid"], "rtc-connection-0");
        match frame.kind() {
            "operation.updated" => {
                assert!(status.is_none());
                let payload = frame.original()["payload"].clone();
                assert_eq!(payload["operation_id"], operation);
                assert_eq!(payload["command_type"], "connection.replace");
                status = Some(payload);
            }
            "ack" => return status.expect("target must observe its original replacement"),
            _ => panic!("unexpected target status reply: {:?}", frame.original()),
        }
    }
    panic!("target original status reply exceeded bound");
}

#[path = "replacement_owner.rs"]
mod owner;
#[path = "replacement_reserved_name.rs"]
mod reserved_name;

struct Connected {
    f: Fixture,
    host: Arc<SignalingHost>,
    cid: String,
    initiator: String,
    first: Peer,
    second: Peer,
    peers: Vec<Arc<RvoipPeerConnection>>,
    senders: Vec<(CancellationToken, tokio::task::JoinHandle<u64>)>,
}

async fn connected() -> Connected {
    let algorithm = "EdDSA";
    let f = configured_end_scope(algorithm, 8, None, true).await;
    let host = SignalingHost::new(opus::config(), 3).unwrap();
    f.server
        .service
        .install_canonical_webrtc(host.clone())
        .unwrap();
    let other = canonical_webtransport_media::other(&f);
    provision_config(&f, &f.client, 0).await;
    provision_config(&f, &other, 1).await;
    let (cid, initiator, recipient) =
        canonical_webtransport_media::accepted_caps(&f, &other, "voice", json!({"audio":["opus"]}))
            .await;
    let mut first = Peer::open(&f).await;
    let mut second = Peer::open_config(&f, &other).await;
    let mut peers = Vec::new();
    let mut senders = Vec::new();
    for (i, ws, credential) in [(0, &mut first, &f.client), (1, &mut second, &other)] {
        let peer = RvoipPeerConnection::new(&opus::config(), PeerRole::Offerer)
            .await
            .unwrap();
        let sdp = peer.create_offer_and_gather().await.unwrap();
        assert!(sdp.contains("opus/48000/2"));
        let mut request = scoped(
            &cid,
            i,
            "connection.offer",
            &format!("rtc-offer-{i}"),
            0,
            json!({
                "substrate":"websocket+webrtc", "capabilities":{"audio_codecs":[{"name":"opus","params":{"sample_rate":48000,"channels":1}}],"max_streams_per_connection":1,"identity_assurance_offered":"identified"},
                "streams_offered":[{"id":format!("rtc-audio-{i}"),"kind":"audio","direction":"sendrecv","codec_preferences":["opus"]}],
                "substrate_setup":{"kind":"websocket+webrtc","sdp":sdp}
            }),
        );
        request["id"] = json!(uuid::Uuid::new_v4().to_string());
        let id = ws.send(request, true).await;
        let answer = ws.read().await;
        assert_eq!(
            answer.kind(),
            "connection.answer",
            "{:?}",
            answer.original()
        );
        assert_eq!(answer.original()["in_reply_to"], id);
        let payload = &answer.original()["payload"];
        assert_eq!(
            payload["streams_answered"][0]["codec"]["params"]["channels"],
            1
        );
        assert_eq!(
            payload["streams_answered"][0]["codec"]["params"]["sample_rate"],
            48000
        );
        assert_eq!(
            payload["streams_answered"][0]["codec"]["params"]["payload_type"],
            111
        );
        let answer_sdp = payload["substrate_setup"]["sdp"].as_str().unwrap();
        assert!(answer_sdp.contains("opus/48000/2"));
        peer.set_remote_answer(answer_sdp).await.unwrap();
        peer.wait_connected(Duration::from_secs(5)).await.unwrap();
        senders.push(opus::producer(&peer, if i == 0 { 440.0 } else { 880.0 }));
        completed(&f, credential, &format!("rtc-offer-{i}")).await;
        peers.push(peer);
    }
    for peer in &peers {
        assert!(
            tokio::time::timeout(Duration::from_millis(300), peer.recv_remote_track())
                .await
                .is_err()
        );
    }
    for (i, ws, credential, participant) in [
        (0, &mut first, &f.client, &recipient),
        (1, &mut second, &other, &initiator),
    ] {
        command(
            ws,
            scoped(
                &cid,
                i,
                "stream.subscribe",
                &format!("opus-select-{i}"),
                1,
                json!({"subscriptions":[{"from_participant":participant,"kinds":["audio"]}]}),
            ),
        )
        .await;
        completed(&f, credential, &format!("opus-select-{i}")).await;
    }
    Connected {
        f,
        host,
        cid,
        initiator,
        first,
        second,
        peers,
        senders,
    }
}
