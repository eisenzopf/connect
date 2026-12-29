//! Native device fixture for the D15 (rejoin grace) and D16 (device presence)
//! behaviour tests.
//!
//! Devices are real signed `CanonicalClient`s on the production QUIC listener
//! (reused read-only from `support/canonical_listener_fixture.rs`). A device
//! joins a Session with `connection.offer` and real PCMU datagrams, and leaves
//! with `connection.end`. Observation is through public SDK reads (canonical
//! HTTP snapshot and operation status), authorized journal events and the
//! installed runtime’s confirmed flow and reconnect projections. Setup uses
//! operator provisioning only (endpoints, signing keys, credentials, grace
//! policy); no test reads or writes a table.
#![allow(dead_code, clippy::unwrap_used)]
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::{
    canonical::{CanonicalClient, CanonicalClientConfig, CanonicalHttpClient, CommandScope},
    events::SnapshotItem,
    session_control::{Action, Request, SessionView},
    ClientConfig, ClientError,
};
use connect_protocol::provisioning::*;
use connect_server::{
    canonical::{CanonicalServerConfig, RunningCanonicalServer},
    cli::init,
    config::ServerConfig,
};
use connect_store::Scope;
use rvoip_uctp::v2::Envelope;
use serde_json::{json, Value};
use std::{path::Path, time::Duration};

#[path = "../support/canonical_listener_fixture.rs"]
mod listener;
use listener::*;

#[path = "invitation_answer.rs"]
mod invitation_answer;
#[path = "session_grace.rs"]
mod session_grace;
#[path = "session_presence.rs"]
mod session_presence;

pub const SID: &str = "presence-session";

/// One Conversation with an accepted voice Session between the fixture's
/// signed client identity (`source`) and its peer identity.
pub struct Call {
    pub cid: String,
    pub source_pid: String,
    pub peer_pid: String,
}

fn http_as(f: &Fixture, token: &str) -> connect_client::application::ApplicationClientConfig {
    let mut config = canonical_http_config(f);
    config.credential = token.into();
    config
}

pub async fn http_source(f: &Fixture) -> CanonicalHttpClient {
    CanonicalHttpClient::open(canonical_http_config(f))
        .await
        .unwrap()
}

fn collaboration() -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.end".into());
    scope
}

/// Start the production listener with native end scope and the given grace.
/// The grace is installation policy (the same value the server config key
/// `session_reconnect_grace_seconds` installs), applied before any invitation.
pub async fn start(grace_seconds: u32) -> Fixture {
    let f = Fixture::with_native_end_scope("EdDSA", 12)
        .await
        .with_reconnect_grace(grace_seconds)
        .await;
    verify_endpoint(&f, &f.client.identity_id, &f.client.device_id, "source");
    f
}

fn verify_endpoint(f: &Fixture, identity: &str, device: &str, name: &str) {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::Endpoint {
                operation_id: format!("presence-endpoint-{name}"),
                identity_id: identity.into(),
                device: DeviceSpec {
                    id: device.into(),
                    kind: f.client.device_kind.clone(),
                    platform: f.client.device_platform.clone(),
                },
                transport: EndpointTransport::Quic,
                address: format!(
                    "quic://localhost:{}/presence-{name}",
                    f.server.address.port()
                ),
                capabilities: vec!["audio".into()],
                secret_ref: None,
            },
        )
        .unwrap()
    else {
        panic!("endpoint outcome expected")
    };
    f.server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("presence-verify-{name}"),
                endpoint_id,
                expected_revision: 0,
                evidence_ref: "behaviour-test-endpoint".into(),
            },
        )
        .unwrap();
}

/// A separately signed device of the peer identity (operator enrollment).
pub fn peer_device(f: &Fixture, index: usize) -> CanonicalClientConfig {
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let expires_at = chrono::Utc::now().timestamp() + 600;
    let credential = f
        .server
        .store
        .issue(&f.peer.identity_id, collaboration(), expires_at)
        .unwrap();
    let mut config = f.client.clone();
    config.identity_id = f.peer.identity_id.clone();
    config.credential = credential.token;
    config.device_id = format!("presence-peer-device-{index}");
    config.signing_key_id = format!("presence-peer-key-{index}");
    config.signing_private_key = f.temp.path().join(format!("presence-peer-{index}.der"));
    let public = signing(&config.signing_private_key, &config.signing_algorithm);
    verify_endpoint(
        f,
        &config.identity_id,
        &config.device_id,
        &format!("peer-{index}"),
    );
    f.server
        .store
        .execute_provisioning(
            &admin,
            ProvisioningCommand::SigningKey {
                operation_id: format!("presence-peer-enroll-{index}"),
                identity_id: config.identity_id.clone(),
                credential_id: credential.id,
                device_id: config.device_id.clone(),
                key_id: config.signing_key_id.clone(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(public),
                not_before: chrono::Utc::now().timestamp() - 1,
                expires_at,
                expected_revision: None,
            },
        )
        .unwrap();
    config
}

/// Create the Conversation and an accepted voice Session. The peer accepts
/// over HTTP, so no device of either party is connected afterwards.
pub async fn accepted_call(f: &Fixture, peer_token: &str) -> Call {
    let call = invited_call(f).await;
    accept(f, &call, peer_token).await;
    call
}

async fn invited_call(f: &Fixture) -> Call {
    let mut source = http_source(f).await;
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = source
        .create_conversation("presence-room", input)
        .await
        .unwrap();
    let pid = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    let call = Call {
        cid: room.id.clone(),
        source_pid: pid(&f.client.identity_id),
        peer_pid: pid(&f.peer.identity_id),
    };
    source
        .session_command(Request {
            operation_id: "presence-invite".into(),
            conversation_id: call.cid.clone(),
            session_id: SID.into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![call.peer_pid.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    call
}

async fn accept(f: &Fixture, call: &Call, peer_token: &str) {
    let mut peer = CanonicalHttpClient::open(http_as(f, peer_token))
        .await
        .unwrap();
    peer.session_command(Request {
        operation_id: "presence-accept".into(),
        conversation_id: call.cid.clone(),
        session_id: SID.into(),
        by_participant: None,
        expected_revision: Some(0),
        action: Action::Accept {
            capabilities: json!({"audio":["g.711-mu"]}),
        },
    })
    .await
    .unwrap();
}

/// The real receipt wake also covers a second device, which produces no join hint.
async fn confirmed_flows(f: &Fixture, call: &Call, expected: &[&str]) {
    let (view, flows, started) = tokio::time::timeout(
        Duration::from_secs(8),
        f.server
            .service
            .session_activation_for_test(&call.cid, SID, expected.len()),
    )
    .await
    .expect("confirmed public flows")
    .expect("installed Session");
    assert_eq!(view.id, SID);
    assert_eq!(view.conversation_id, call.cid);
    assert_eq!(
        flows.iter().map(|v| v.connid.as_str()).collect::<Vec<_>>(),
        expected
    );
    assert_eq!(started.is_some(), view.state == "active");
}

/// An ordinary HTTP credential for the peer identity (no device).
pub fn peer_token(f: &Fixture) -> String {
    f.server
        .store
        .issue(
            &f.peer.identity_id,
            collaboration(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap()
        .token
}

/// Receive the next frame that is not a background hint.
async fn control(client: &mut CanonicalClient) -> Envelope {
    let until = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let frame = tokio::time::timeout_at(until, client.receive())
            .await
            .expect("control frame deadline")
            .unwrap();
        let hint =
            frame.kind() == "operation.updated" && frame.original().get("in_reply_to").is_none();
        if hint
            || matches!(
                frame.kind(),
                "session.started"
                    | "recording.vcon-ready"
                    | "session.ended"
                    | "session.participant.joined"
                    | "session.participant.left"
                    | "connection.ready"
                    | "stream.opened"
                    | "stream.closed"
                    | "connection.quality"
            )
        {
            continue;
        }
        return frame;
    }
}

/// Connect a device's media to the Session: offer, answer the server's
/// callback offer, then send real PCMU so the flow is observed.
pub async fn connect_device(client: &mut CanonicalClient, cid: &str, connection: &str) {
    offer_device(client, cid, connection).await.unwrap();
}

/// The same for a device that may be refused. `Err` has the server's answer.
pub async fn offer_device(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
) -> Result<(), String> {
    let handle = silent_device(client, cid, connection).await?;
    flow(client, handle).await;
    Ok(())
}

/// A device that completes its offer and sends nothing yet. `Ok` has the
/// stream for its audio.
pub async fn silent_device(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
) -> Result<u16, String> {
    let capabilities = json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"});
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SID.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(format!("{connection}-offer")),
        expected_revision: Some(0),
    };
    let offer = json!({"substrate":"quic","capabilities":capabilities,"streams_offered":[
        {"id":format!("{connection}-voice"),"kind":"audio","direction":"sendonly","codec_preferences":["g.711-mu"]}
    ]});
    let request = client
        .send_value("connection.offer", offer, scope.clone())
        .await
        .unwrap();
    // Replies to earlier commands of this device may still be queued; skip them.
    let answer = loop {
        let frame = control(client).await;
        if frame
            .original()
            .get("in_reply_to")
            .is_some_and(|r| r != &json!(request))
        {
            continue;
        }
        break frame;
    };
    if answer.kind() != "connection.answer" {
        return Err(format!("{:?}", answer.original()));
    }
    assert_eq!(answer.original()["in_reply_to"], request);
    let callback = loop {
        let frame = control(client).await;
        if frame
            .original()
            .get("in_reply_to")
            .is_some_and(|r| r != &json!(request))
        {
            continue;
        }
        break frame;
    };
    if callback.kind() != "connection.offer" {
        return Err(format!("{:?}", callback.original()));
    }
    let p = &callback.original()["payload"];
    let streams = p["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})
        })
        .collect::<Vec<_>>();
    client
        .answer_connection_offer(
            &callback,
            serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":"quic",
                "capabilities":capabilities,"streams_answered":streams,"substrate_setup":p["substrate_setup"]}))
            .unwrap(),
            &scope,
        )
        .await
        .unwrap();
    let handle = answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
        .as_u64()
        .unwrap();
    Ok(handle as u16)
}

/// About 0.6 s of real PCMU datagrams on one stream.
pub async fn flow(client: &CanonicalClient, handle: u16) {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    for seq in 1..31u32 {
        client
            .send_native_media_datagram(
                &pack_rtp_datagram(&RtpDatagram {
                    flags: 0,
                    stream_local_id: handle,
                    seq,
                    rtp: RtpMediaPayload {
                        payload: vec![0x80; 160].into(),
                        payload_type: 0,
                        sequence_number: seq as u16,
                        timestamp: seq * 160,
                        ssrc: 0x0d15_0d16,
                    },
                })
                .unwrap(),
            )
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// End one device connection with `connection.end` and wait until the
/// operation completes (public operation status).
pub async fn disconnect_device(
    f: &Fixture,
    client: &mut CanonicalClient,
    token: &str,
    cid: &str,
    connection: &str,
) {
    let operation = format!("{connection}-end");
    client
        .send_value(
            "connection.end",
            json!({"reason_code":1000,"reason":"device left"}),
            CommandScope {
                conversation_id: Some(cid.into()),
                session_id: Some(SID.into()),
                connection_id: Some(connection.into()),
                operation_id: Some(operation.clone()),
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    wait_completed(f, token, cid, &operation).await;
}

pub async fn wait_completed(f: &Fixture, token: &str, cid: &str, operation: &str) {
    let mut http = CanonicalHttpClient::open(http_as(f, token)).await.unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let state = http
            .operation_get(
                operation,
                CommandScope {
                    conversation_id: Some(cid.into()),
                    ..Default::default()
                },
            )
            .await
            .map(|u| serde_json::to_value(u.state).unwrap());
        if matches!(&state, Ok(s) if s == "completed") {
            return;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "{operation} did not complete: {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub async fn session_view(f: &Fixture, cid: &str) -> Option<SessionView> {
    items(f, cid).await.into_iter().find_map(|item| match item {
        SnapshotItem::Session(s) if s.id == SID => Some(s),
        _ => None,
    })
}

/// The Session appearance state of `pid`, as the public snapshot reports it.
pub async fn appearance(f: &Fixture, cid: &str, pid: &str) -> Option<String> {
    items(f, cid).await.into_iter().find_map(|item| match item {
        SnapshotItem::SessionParticipant(p) if p.session_id == SID && p.participant_id == pid => {
            Some(p.state)
        }
        _ => None,
    })
}

/// (connection ID, state) of every Connection of the Session in the snapshot.
pub async fn connections(f: &Fixture, cid: &str) -> Vec<(String, String)> {
    let mut out: Vec<_> = items(f, cid)
        .await
        .into_iter()
        .filter_map(|item| match item {
            SnapshotItem::Connection(c) if c.session_id == SID => Some((c.connection_id, c.state)),
            _ => None,
        })
        .collect();
    out.sort();
    out
}

async fn items(f: &Fixture, cid: &str) -> Vec<SnapshotItem> {
    let mut http = http_source(f).await;
    let until = tokio::time::Instant::now() + Duration::from_secs(2);
    let page = loop {
        let query = serde_json::from_value(json!({})).unwrap();
        match http.conversation_snapshot(cid, query).await {
            Ok(page) => break page,
            // The answer to a reader who meets a writer: ask again.
            Err(e) if code(&e) == "authority-busy" && tokio::time::Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(e) => panic!("{e:?}"),
        }
    };
    page.items
        .into_iter()
        .filter_map(|item| serde_json::from_value(item).ok())
        .collect()
}

/// Poll the public snapshot until `check` holds or `within` elapses.
pub async fn eventually(
    f: &Fixture,
    cid: &str,
    within: Duration,
    check: impl Fn(&Option<SessionView>) -> bool,
) -> Option<SessionView> {
    let until = tokio::time::Instant::now() + within;
    loop {
        let view = session_view(f, cid).await;
        if check(&view) || tokio::time::Instant::now() >= until {
            return view;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub fn code(error: &ClientError) -> String {
    match error {
        ClientError::Application(e) => e.code.clone(),
        other => format!("client:{other:?}"),
    }
}
