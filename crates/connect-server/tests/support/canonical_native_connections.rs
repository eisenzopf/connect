//! Real production native adapter, signed SDK confirmation and durable readiness.
// Inspect real journal evidence without exposing a runtime projection.
macro_rules! signal_evidence {
    ($query:literal) => {
        concat!(
            include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/support/canonical_native_connections/signal-evidence.sql"
            )),
            $query
        )
    };
}
macro_rules! signal_binding_tag {
    ($value:expr) => {{
        use sha2::{Digest, Sha256};
        hex::encode(
            Sha256::new()
                .chain_update(b"signal-binding-v1")
                .chain_update(($value).as_bytes())
                .finalize(),
        )
    }};
}

#[path = "canonical_native_connections/capabilities.rs"]
mod capabilities;
#[path = "canonical_native_connections/capability_quic.rs"]
mod capability_quic;
#[path = "canonical_native_connections/cleanup.rs"]
mod cleanup;
#[path = "canonical_native_connections/codecs.rs"]
mod codecs;
#[path = "canonical_native_connections/consultation.rs"]
pub(crate) mod consultation;
#[cfg(unix)]
#[path = "canonical_native_connections/crash_recovery.rs"]
mod crash_recovery;
#[cfg(feature = "test-support")]
#[path = "canonical_native_connections/credential_refresh_av.rs"]
mod credential_refresh_av;
#[path = "canonical_native_connections/data.rs"]
mod data;
#[path = "canonical_native_connections/dtmf.rs"]
mod dtmf;
#[path = "canonical_native_connections/dtmf_diagnostics.rs"]
mod dtmf_diagnostics;
#[path = "canonical_native_connections/future.rs"]
mod future;
#[path = "canonical_native_connections/gates.rs"]
mod gates;
#[path = "canonical_native_connections/handles.rs"]
mod handles;
#[path = "canonical_native_connections/identities.rs"]
mod identities;
#[cfg(feature = "test-support")]
#[path = "canonical_native_connections/joint_packet_isolation.rs"]
mod joint_packet_isolation;
#[path = "canonical_native_connections/journey.rs"]
mod journey;
#[path = "canonical_native_connections/lifecycle.rs"]
mod lifecycle;
#[path = "canonical_native_connections/lost_change.rs"]
mod lost_change;
#[path = "canonical_native_connections/multiparty.rs"]
mod multiparty;
#[path = "canonical_native_connections/negotiation.rs"]
mod negotiation;
#[path = "canonical_native_connections/participants.rs"]
mod participants;
#[path = "canonical_native_connections/public_assistant.rs"]
mod public_assistant;
#[path = "canonical_native_connections/quality.rs"]
mod quality;
#[path = "canonical_native_connections/remote.rs"]
mod remote;
#[path = "canonical_native_connections/selector_policy.rs"]
mod selector_policy;
#[path = "canonical_native_connections/session_activation.rs"]
mod session_activation;
#[path = "canonical_native_connections/session_codecs.rs"]
mod session_codecs;
#[path = "canonical_native_connections/solo.rs"]
mod solo;
#[path = "canonical_native_connections/step_up.rs"]
mod step_up;
#[path = "canonical_native_connections/subscription_quarantine.rs"]
mod subscription_quarantine;
use super::*;

// Control-focused cases consume validated asynchronous journal/lifecycle hints.
// SDK reconciliation and lifecycle cases verify those hints and their authority.
pub(super) trait ControlReception {
    async fn receive_control(&mut self) -> connect_client::Result<Envelope>;
}
impl ControlReception for CanonicalClient {
    async fn receive_control(&mut self) -> connect_client::Result<Envelope> {
        let until = tokio::time::Instant::now() + Duration::from_secs(8);
        for _ in 0..128 {
            let frame = self.receive().await?;
            let journal_hint = frame.kind() == "operation.updated"
                && frame.scope(rvoip_uctp::v2::Scope::Reply).is_none()
                && frame.expected_revision().is_none()
                && [
                    rvoip_uctp::v2::Scope::Conversation,
                    rvoip_uctp::v2::Scope::Session,
                    rvoip_uctp::v2::Scope::Connection,
                ]
                .into_iter()
                .all(|scope| frame.scope(scope).is_some())
                && serde_json::from_value::<connect_protocol::native_streams::ReconciliationHint>(
                    frame.original()["payload"].clone(),
                )
                .is_ok_and(|hint| {
                    hint.validate().is_ok()
                        && frame.scope(rvoip_uctp::v2::Scope::Operation)
                            == Some(hint.operation_id.as_str())
                });
            if !journal_hint
                && !matches!(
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
                return Ok(frame);
            }
            if tokio::time::Instant::now() >= until {
                return Err(ClientError::Timeout);
            }
        }
        Err(ClientError::Protocol)
    }
}
use connect_client::{
    canonical::CanonicalHttpClient,
    session_control::{Action, Request},
};
async fn ready_endpoint(f: &Fixture) {
    ready_endpoint_with_capabilities(f, vec!["audio".into(), "video".into()]).await;
}
pub(super) async fn ready_endpoint_with_capabilities(f: &Fixture, capabilities: Vec<String>) {
    static LOGS: std::sync::Once = std::sync::Once::new();
    LOGS.call_once(|| {
        if dtmf_diagnostics::install() {
            return;
        }
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "connect_service::canonical_native=debug".into()),
            )
            .with_test_writer()
            .try_init();
    });
    identities::ready_endpoint_with_capabilities(f, capabilities).await;
}
async fn current_session(client: &mut CanonicalClient, cid: &str) -> (Value, Vec<Value>) {
    let mut next = None;
    let mut appearances = Vec::new();
    let mut session = None;
    loop {
        let page = client
            .conversation_snapshot(
                cid,
                serde_json::from_value(json!({"limit":100,"page":next})).unwrap(),
            )
            .await
            .unwrap();
        for item in page.items {
            let data = &item["data"];
            if item["kind"] == "session" && data["id"] == "native-session" {
                assert!(session.replace(data.clone()).is_none());
            }
            if item["kind"] == "session_participant" && data["session_id"] == "native-session" {
                appearances.push(data.clone());
            }
        }
        if !page.has_more {
            break;
        }
        next = Some(page.next_page.expect("snapshot continuation"));
    }
    (session.expect("current Session"), appearances)
}

async fn session(f: &Fixture, client: &mut CanonicalClient) -> String {
    session_with_media(f, client, "voice", json!({"audio":["g.711-mu"]})).await
}
async fn session_with_media(
    f: &Fixture,
    client: &mut CanonicalClient,
    medium: &str,
    capabilities: serde_json::Value,
) -> String {
    session_with_acceptance(f, client, medium, capabilities.clone(), capabilities).await
}
async fn session_with_acceptance(
    f: &Fixture,
    client: &mut CanonicalClient,
    medium: &str,
    capabilities: Value,
    accepted: Value,
) -> String {
    session_with_acceptance_in(f, client, "native", medium, capabilities, accepted).await
}
async fn session_with_acceptance_in(
    f: &Fixture,
    client: &mut CanonicalClient,
    prefix: &str,
    medium: &str,
    capabilities: Value,
    accepted: Value,
) -> String {
    session_with_peer(f, client, None, prefix, medium, capabilities, accepted).await
}

// Keep the original signed caller ID. A session.accept relay is a reply
// to this exact invite and cannot complete a later connection.offer.
struct SignedInvite {
    request: String,
    record: String,
    receipt: Outcome,
}

async fn signed_invite(client: &mut CanonicalClient, original: &Request) -> SignedInvite {
    let mut invite = original.clone();
    invite.normalize().unwrap();
    let Action::Invite {
        participants,
        medium,
        intent,
        capabilities,
    } = &invite.action
    else {
        panic!("expected an invitation");
    };
    let batch = client
        .request(
            payload(
                "session.invite",
                json!({
                    "from":invite.by_participant,"to":participants,"medium":medium,
                    "intent":intent,"capabilities_offer":capabilities
                }),
            ),
            CommandScope {
                operation_id: Some(invite.operation_id.clone()),
                conversation_id: Some(invite.conversation_id.clone()),
                session_id: Some(invite.session_id.clone()),
                expected_revision: invite.expected_revision,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    batch.ack().unwrap();
    assert_eq!(batch.frames.len(), 2);
    let frame = &batch.frames[0];
    assert_eq!(frame.original()["in_reply_to"], batch.request_id);
    let Payload::OperationUpdated(update) = frame.payload() else {
        panic!("missing signed invitation receipt");
    };
    assert_eq!(update.operation_id.as_str(), invite.operation_id);
    assert_eq!(update.command_type.as_deref(), Some("session.invite"));
    assert_eq!(
        update.state,
        rvoip_uctp::v2::payloads::OperationState::Completed
    );
    assert!(update.problem.is_none());
    let receipt: Outcome = serde_json::from_value(update.result.clone().unwrap()).unwrap();
    let Outcome::SessionControl(control) = &receipt else {
        panic!("wrong invitation outcome");
    };
    assert_eq!(control.action, invite.action.name());
    assert_eq!(control.operation_id, invite.operation_id);
    assert_eq!(control.session.id, invite.session_id);
    assert_eq!(control.session.conversation_id, invite.conversation_id);
    assert!(control.session.topology_revision <= 9_007_199_254_740_991);
    if let Some(revision) = invite.expected_revision {
        assert_eq!(
            revision.checked_add(1),
            Some(control.session.topology_revision)
        );
    }
    SignedInvite {
        request: batch.request_id,
        record: update.record_id.as_ref().unwrap().as_str().to_owned(),
        receipt,
    }
}

async fn acceptance_relay(
    client: &mut CanonicalClient,
    invite: &Request,
    target: &str,
    capabilities: &Value,
    mut requests: Vec<String>,
) {
    // Replays can replace a caller registration before a previous delivery.
    // Consume only known request IDs once and require the current reply.
    let current = requests.last().unwrap().clone();
    while !requests.is_empty() {
        let decision = client.receive_control().await.unwrap();
        let wire = decision.original();
        assert_eq!(decision.kind(), "session.accept", "{wire:?}");
        assert_eq!(wire["cid"], invite.conversation_id);
        assert_eq!(wire["sid"], invite.session_id);
        assert_eq!(wire["operation_id"], invite.operation_id);
        assert!(wire.get("connid").is_none() && decision.expected_revision().is_none());
        assert_eq!(wire["payload"]["by"], target);
        assert_eq!(wire["payload"]["capabilities_answer"], *capabilities);
        let reply = wire["in_reply_to"].as_str().unwrap();
        let index = requests
            .iter()
            .position(|id| id == reply)
            .expect("unknown invitation reply");
        requests.swap_remove(index);
        if reply == current {
            return;
        }
    }
    panic!("missing current acceptance relay");
}

async fn session_with_peer(
    f: &Fixture,
    client: &mut CanonicalClient,
    source: Option<&mut CanonicalClient>,
    prefix: &str,
    medium: &str,
    capabilities: Value,
    accepted: Value,
) -> String {
    // Issue before starting signed invitation delivery. Store::issue needs
    // an identity writer, which must never block its own async delivery task.
    let store = f.server.store.clone();
    let identity = f.peer.identity_id.clone();
    let key = tokio::task::spawn_blocking(move || {
        store.issue(
            &identity,
            Scope::collaboration(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 600,
        )
    })
    .await
    .unwrap()
    .unwrap();
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![f.peer.identity_id.clone()]);
    input.tenant_id = Some("tnt_default".into());
    let room = client
        .create_conversation(&format!("{prefix}-room"), input)
        .await
        .unwrap();
    let peer = room
        .participants
        .iter()
        .find(|p| p.identity_id == f.peer.identity_id)
        .unwrap()
        .participant_id
        .clone();
    let invite = Request {
        operation_id: format!("{prefix}-invite"),
        conversation_id: room.id.clone(),
        session_id: format!("{prefix}-session"),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![peer.clone()],
            medium: medium.into(),
            intent: "conference".into(),
            capabilities: capabilities.clone(),
        },
    };
    let sent = signed_invite(client, &invite).await;
    if let Some(source) = source {
        use sha2::{Digest, Sha256};
        let incoming = source.receive_session_invitation().await.unwrap();
        let wire = incoming.original();
        let issuer = room
            .participants
            .iter()
            .find(|p| p.identity_id == f.client.identity_id)
            .unwrap();
        assert_eq!(wire["cid"], room.id);
        assert_eq!(wire["sid"], invite.session_id);
        assert!(wire.get("in_reply_to").is_none() && wire.get("connid").is_none());
        let digest = Sha256::digest(sent.record.as_bytes());
        assert_eq!(
            wire["operation_id"],
            format!("sinv_{}", hex::encode(&digest[..16]))
        );
        assert_eq!(wire["payload"]["from"], issuer.participant_id);
        assert_eq!(wire["payload"]["to"], json!([peer]));
        assert_eq!(wire["payload"]["capabilities_offer"], capabilities);
    }
    let mut config = canonical_http_config(f);
    config.credential = key.token;
    let mut http = CanonicalHttpClient::open(config).await.unwrap();
    http.session_command(Request {
        operation_id: format!("{prefix}-accept"),
        conversation_id: room.id.clone(),
        session_id: invite.session_id.clone(),
        by_participant: None,
        expected_revision: Some(0),
        action: Action::Accept {
            capabilities: accepted.clone(),
        },
    })
    .await
    .unwrap();
    // The peer accepts over HTTP. The caller hears of it either way, also
    // when nobody's app was there to receive the invitation.
    acceptance_relay(client, &invite, &peer, &accepted, vec![sent.request]).await;
    room.id
}

async fn offer_exchange(
    client: &mut CanonicalClient,
    request: &str,
    scope: &CommandScope,
) -> (Envelope, Envelope) {
    let answer = client.receive_control().await.unwrap();
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    assert_eq!(answer.original()["in_reply_to"], request);
    let callback = client.receive_control().await.unwrap();
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{:?}",
        callback.original()
    );
    assert!(callback.original().get("in_reply_to").is_none());
    for frame in [&answer, &callback] {
        let wire = frame.original();
        assert_eq!(wire["cid"].as_str(), scope.conversation_id.as_deref());
        assert_eq!(wire["sid"].as_str(), scope.session_id.as_deref());
        assert_eq!(wire["connid"].as_str(), scope.connection_id.as_deref());
        assert_eq!(wire["operation_id"].as_str(), scope.operation_id.as_deref());
    }
    (answer, callback)
}

async fn begin_negotiation(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connid: &str,
) -> (Envelope, Envelope, CommandScope) {
    begin_named_negotiation(client, cid, operation, connid, "voice").await
}
async fn begin_named_negotiation(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connid: &str,
    logical: &str,
) -> (Envelope, Envelope, CommandScope) {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(connid.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(0),
    };
    let request = client.send(payload("connection.offer",json!({"substrate":"quic","capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_offered":[{"id":logical,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]})),scope.clone()).await.unwrap();
    let (answer, callback) = offer_exchange(client, &request, &scope).await;
    (answer, callback, scope)
}
async fn negotiate(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connid: &str,
) -> Envelope {
    negotiate_named(client, cid, operation, connid, "voice").await
}
async fn negotiate_named(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connid: &str,
    logical: &str,
) -> Envelope {
    let (answer, callback, scope) =
        begin_named_negotiation(client, cid, operation, connid, logical).await;
    let p = &callback.original()["payload"];
    let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
    let response=serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":p["substrate"],"capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap();
    client
        .answer_connection_offer(&callback, response, &scope)
        .await
        .unwrap();
    answer
}
#[tokio::test]
async fn production_native_offer_confirms_real_resources_admits_and_retires_only_its_slot_on_eof() {
    let f = Fixture::with_membership_scope("EdDSA", 12, true).await;
    ready_endpoint(&f).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = session(&f, &mut client).await;
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let baseline = http
        .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let answer = negotiate(
        &mut client,
        &cid,
        "actual-native-offer",
        "native-connection",
    )
    .await;
    assert!(
        answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
            .as_u64()
            .unwrap()
            > 0
    );
    let scope = CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some("native-session".into()),
        ..Default::default()
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let record = loop {
        let record = http
            .operation_get("actual-native-offer", scope.clone())
            .await
            .unwrap();
        if serde_json::to_value(record.state).unwrap() == json!("completed") {
            break record;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "native status {:?}",
            serde_json::to_value(&record).unwrap()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let durable = f
        .server
        .store
        .execute_operation_action(
            &f.server
                .store
                .authenticate(&f.client.credential)
                .unwrap()
                .credential_id,
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "actual-native-offer".into(),
            },
        )
        .unwrap();
    let events = f
        .server
        .store
        .conversation_events(
            &f.server
                .store
                .authenticate(&f.client.credential)
                .unwrap()
                .credential_id,
            &cid,
            connect_protocol::events::EventQuery {
                after: Some(baseline.cursor.clone()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(events.events.iter().any(|e|matches!(&e.data,connect_protocol::events::JournalData::ConnectionReady(c) if c.connection_id=="native-connection" && c.state=="ready")));
    let batch = http
        .subscribe_conversation(
            &cid,
            serde_json::from_value(json!({"after":baseline.cursor,"live":false})).unwrap(),
        )
        .await
        .unwrap();
    assert!(batch.frames.iter().any(|e| e.kind() == "conversation.event"
        && e.original()["payload"]["data"]["data"]["kind"] == "connection_ready"));
    if let Some(directory) = std::env::var_os("CONNECT_GATE6_NATIVE_EVENT_SAMPLES") {
        let directory = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("native-ready.json"),
            serde_json::to_vec_pretty(&Outcome::ConversationEvents(events)).unwrap(),
        )
        .unwrap();
    }
    assert_eq!(durable.effects.len(), 1);
    assert_eq!(
        serde_json::to_value(&durable.effects[0].state).unwrap(),
        json!("confirmed")
    );
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .connections,
        1
    );
    let page = http
        .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let rows = serde_json::to_value(page).unwrap();
    assert!(rows["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["kind"] == "connection"
            && item["data"]["connection_id"] == "native-connection"
            && item["data"]["state"] == "ready"));
    client.close();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let page = http
            .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap();
        let rows = serde_json::to_value(page).unwrap();
        if rows["items"].as_array().unwrap().iter().any(|item| {
            item["kind"] == "connection"
                && item["data"]["connection_id"] == "native-connection"
                && item["data"]["state"] == "retired"
        }) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .connections,
        0
    );
    assert_eq!(
        http.operation_get("actual-native-offer", scope)
            .await
            .unwrap()
            .operation_id,
        record.operation_id
    );
    f.server.shutdown().await.unwrap();
}

fn party(f: &Fixture, identity: &str, index: usize) -> CanonicalClientConfig {
    party_with_streams(f, identity, index, false)
}
fn party_with_streams(
    f: &Fixture,
    identity: &str,
    index: usize,
    streams: bool,
) -> CanonicalClientConfig {
    party_with_capabilities(f, identity, index, streams, vec!["audio".into()])
}
fn party_with_capabilities(
    f: &Fixture,
    identity: &str,
    index: usize,
    streams: bool,
    capabilities: Vec<String>,
) -> CanonicalClientConfig {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    if streams {
        scope
            .operations
            .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    }
    party_with_scope(f, identity, index, capabilities, scope)
}
pub(crate) use identities::another_saved_change;
pub(super) use identities::{
    connection_stream_revision, endpoint_of, party_with_scope, session_beside, session_now,
    session_role,
};
async fn wait_slots(f: &Fixture, expected: usize) {
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let actual = f
            .server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .connections;
        if actual == expected {
            break;
        }
        assert!(
            tokio::time::Instant::now() < end,
            "actual slot count {actual}, expected {expected}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// Send one tone packet every 20 ms and count the audio frames the other
/// person receives before, during and after `change`, on the same connections.
/// Any refused stretch of audio shows as a gap.
async fn audio_through_change<T>(
    source: &CanonicalClient,
    target: &CanonicalClient,
    source_handle: u16,
    target_handle: u16,
    first: u32,
    change: impl std::future::Future<Output = T>,
) -> T {
    use rvoip_uctp::substrate::{
        pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload,
    };
    const FRAMES: u32 = 200;
    let sending = source.claim_native_datagrams().unwrap();
    let mut receiving = target.claim_native_datagrams().unwrap();
    let send = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        for seq in first..first + FRAMES {
            tick.tick().await;
            let packet = RtpDatagram {
                flags: 0,
                stream_local_id: source_handle,
                seq,
                rtp: RtpMediaPayload {
                    payload: (0..160)
                        .map(|n| if n % 16 < 8 { 0x80 } else { 0x00 })
                        .collect::<Vec<u8>>()
                        .into(),
                    payload_type: 0,
                    sequence_number: seq as u16,
                    timestamp: seq.wrapping_mul(160),
                    ssrc: 0x4736_0001,
                },
            };
            sending.send(&pack_rtp_datagram(&packet).unwrap()).unwrap();
        }
    };
    let mut heard = Vec::new();
    let receive = async {
        while let Ok(Ok(bytes)) =
            tokio::time::timeout(Duration::from_millis(1500), receiving.receive()).await
        {
            let packet = unpack_rtp_datagram(&bytes).unwrap();
            if packet.rtp.payload_type == 0
                && packet.stream_local_id == target_handle
                && packet.rtp.payload.iter().any(|v| *v != 0xff && *v != 0x7f)
            {
                heard.push(tokio::time::Instant::now());
            }
            if heard.len() as u32 >= FRAMES {
                break;
            }
        }
    };
    let changing = async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let began = tokio::time::Instant::now();
        let result = change.await;
        (result, began, tokio::time::Instant::now())
    };
    let listening = tokio::time::timeout(Duration::from_secs(8), receive);
    let (_, _, (result, began, ended)) = tokio::join!(send, listening, changing);
    let longest = heard
        .windows(2)
        .map(|pair| (pair[1] - pair[0], pair[0]))
        .max()
        .expect("audio reached the other person");
    let after = heard.iter().filter(|at| **at > ended).count();
    println!(
        "audio through the change: sent {FRAMES}, heard {}, after it {after}, longest gap {:?} \
         starting {:?} after the change began, change took {:?}",
        heard.len(),
        longest.0,
        longest.1.saturating_duration_since(began),
        ended - began
    );
    assert!(after >= 50, "audio stopped with the change: {after} frames");
    assert!(
        heard.len() as u32 >= FRAMES * 95 / 100,
        "lost {} of {FRAMES} frames",
        FRAMES - heard.len() as u32
    );
    assert!(
        longest.0 < Duration::from_millis(200),
        "audio stopped for {:?}",
        longest.0
    );
    result
}
async fn assert_audio_reaches_other_participant(
    clients: &mut [CanonicalClient],
    source_handle: u16,
    target_handles: &[u16],
    sequence: u32,
) {
    use rvoip_uctp::substrate::{
        pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload,
    };
    let (source, others) = clients.split_at_mut(1);
    let sender = async {
        for seq in sequence..sequence + 60 {
            let packet = RtpDatagram {
                flags: 0,
                stream_local_id: source_handle,
                seq,
                rtp: RtpMediaPayload {
                    payload: (0..160)
                        .map(|n| if n % 16 < 8 { 0x80 } else { 0x00 })
                        .collect::<Vec<u8>>()
                        .into(),
                    payload_type: 0,
                    sequence_number: seq as u16,
                    timestamp: seq.wrapping_mul(160),
                    ssrc: 0x4736_0001,
                },
            };
            source[0]
                .send_native_media_datagram(&pack_rtp_datagram(&packet).unwrap())
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let receiver = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let bytes = others[0].receive_native_media_datagram().await.unwrap();
            let packet = unpack_rtp_datagram(&bytes).unwrap();
            if packet.rtp.payload_type != 0 {
                continue;
            }
            assert!(target_handles.contains(&packet.stream_local_id));
            if packet.rtp.payload.iter().any(|v| *v != 0xff && *v != 0x7f) {
                break;
            }
        }
    });
    let (_, result) = tokio::join!(sender, receiver);
    result.expect(
        "authorized audio must reach the other participant through the actual managed mixer",
    );
}
#[tokio::test]
async fn production_four_kinds_six_native_slots_preserve_other_peers_after_one_leaves() {
    six_native_slots(false, false).await;
}
#[tokio::test]
async fn production_native_audio_survives_another_participant_leaving() {
    six_native_slots(true, false).await;
}
#[tokio::test]
async fn production_native_membership_removal_retires_only_that_party_and_preserves_other_audio() {
    six_native_slots(true, true).await;
}
async fn six_native_slots(check_audio: bool, remove_membership: bool) {
    let f = Fixture::with_membership_scope("EdDSA", 16, true).await;
    ready_endpoint(&f).await;
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let mut identities = vec![f.client.identity_id.clone(), f.peer.identity_id.clone()];
    for (index, kind) in [IdentityKind::External, IdentityKind::System]
        .into_iter()
        .enumerate()
    {
        let ProvisioningOutcome::Identity { identity_id, .. } = f
            .server
            .store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Identity {
                    operation_id: format!("native-kind-{index}"),
                    alias: format!("native-kind-{index}"),
                    kind,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        identities.push(identity_id);
    }
    let mut configs = vec![f.client.clone()];
    for (index, identity) in identities.iter().enumerate().skip(1) {
        configs.push(party_with_streams(&f, identity, index, check_audio))
    }
    let mut clients = Vec::new();
    for config in &configs {
        clients.push(CanonicalClient::open(config.clone()).await.unwrap())
    }
    let mut input =
        connect_client::conversations::CreateRequest::persistent(identities[1..].to_vec());
    input.tenant_id = Some("tnt_default".into());
    let room = clients[0]
        .create_conversation("native-six-room", input)
        .await
        .unwrap();
    let pids = identities
        .iter()
        .map(|identity| {
            room.participants
                .iter()
                .find(|p| &p.identity_id == identity)
                .unwrap()
                .participant_id
                .clone()
        })
        .collect::<Vec<_>>();
    let accepted = json!({"audio":["g.711-mu"]});
    let invitation = Request {
        operation_id: "native-six-invite".into(),
        conversation_id: room.id.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: pids[1..].to_vec(),
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: accepted.clone(),
        },
    };
    let invited = signed_invite(&mut clients[0], &invitation).await;
    for index in 1..clients.len() {
        clients[index]
            .session_command(Request {
                operation_id: format!("native-six-accept-{index}"),
                conversation_id: room.id.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(index as u64 - 1),
                action: Action::Accept {
                    capabilities: accepted.clone(),
                },
            })
            .await
            .unwrap();
        // The inviter hears of each acceptance before anything else.
        acceptance_relay(
            &mut clients[0],
            &invitation,
            &pids[index],
            &accepted,
            vec![invited.request.clone()],
        )
        .await;
    }
    let mut setups = Vec::new();
    for (index, actor) in [0, 0, 1, 1, 2, 3].into_iter().enumerate() {
        let answer = negotiate_named(
            &mut clients[actor],
            &room.id,
            &format!("native-six-offer-{index}"),
            &format!("native-six-slot-{index}"),
            &format!("voice-{index}"),
        )
        .await;
        setups.push(answer);
        // Poll the authoritative operation rather than assuming a signed answer
        // is ready or that admission already committed.
        let mut http_config = canonical_http_config(&f);
        http_config.credential = configs[actor].credential.clone();
        let mut http = CanonicalHttpClient::open(http_config).await.unwrap();
        let end = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let status = http
                .operation_get(
                    &format!("native-six-offer-{index}"),
                    CommandScope {
                        conversation_id: Some(room.id.clone()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            if status.state == rvoip_uctp::v2::payloads::OperationState::Completed {
                break;
            };
            assert!(
                tokio::time::Instant::now() < end,
                "native slot {index} status {:?}",
                status.state
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    wait_slots(&f, 6).await;
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .media_readers,
        4
    );
    let handles = setups
        .iter()
        .take(2)
        .map(|s| {
            s.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                .as_u64()
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_ne!(handles[0], handles[1]);
    let target_handles = setups[2..4]
        .iter()
        .map(|s| {
            s.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                .as_u64()
                .unwrap() as u16
        })
        .collect::<Vec<_>>();
    if check_audio {
        assert!(stream_control(
            &mut clients[1],
            &room.id,
            "native-six-slot-2",
            "six-select-host",
            1,
            "stream.subscribe",
            json!({"subscriptions":[{"from_participant":pids[0],"kinds":["audio"]}]})
        )
        .await
        .is_none());
        assert_audio_reaches_other_participant(&mut clients, handles[0] as u16, &target_handles, 1)
            .await;
    }
    assert!(clients[1]
        .session_command(Request {
            operation_id: "native-denied-camera".into(),
            conversation_id: room.id.clone(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(3),
            action: Action::Upgrade {
                media: vec!["video".into()]
            },
        })
        .await
        .is_err());
    wait_slots(&f, 6).await;
    if remove_membership {
        let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
            .await
            .unwrap();
        let revision = http
            .conversation_snapshot(&room.id, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap()
            .revision;
        let removed = clients[0]
            .participant_change(
                &room.id,
                "native-remove-external",
                Some(revision),
                payload(
                    "conversation.participant.remove",
                    json!({"participant_id":pids[2],"reason":"remove live party"}),
                ),
            )
            .await
            .unwrap();
        assert!(
            matches!(removed, connect_client::membership::MembershipOutcome::Participant{participant,..} if !participant.active)
        );
    } else {
        clients[2]
            .session_command(Request {
                operation_id: "native-external-leave".into(),
                conversation_id: room.id.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(3),
                action: Action::Leave {
                    participant_id: pids[2].clone(),
                },
            })
            .await
            .unwrap();
    }
    wait_slots(&f, 5).await;
    if check_audio {
        assert_audio_reaches_other_participant(
            &mut clients,
            handles[0] as u16,
            &target_handles,
            100,
        )
        .await;
    }
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let page = http
        .conversation_snapshot(&room.id, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let page = serde_json::to_value(page).unwrap();
    assert_eq!(
        page["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| v["kind"] == "connection" && v["data"]["state"] == "ready")
            .count(),
        5
    );
    if remove_membership {
        assert!(clients[2]
            .send_message(
                "native-removed-chat",
                &room.id,
                "native-removed-chat-message",
                connect_client::messages::MessageDraft::text_all("removed member cannot publish")
            )
            .await
            .is_err());
        assert!(clients[2]
            .session_command(Request {
                operation_id: "native-removed-rejoin".into(),
                conversation_id: room.id.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(3),
                action: Action::Accept {
                    capabilities: json!({"audio":["g.711-mu"]})
                }
            })
            .await
            .is_err());
    } else {
        clients[2]
            .send_message(
                "native-leaver-chat",
                &room.id,
                "native-leaver-chat-message",
                connect_client::messages::MessageDraft::text_all(
                    "Conversation remains usable after media leave",
                ),
            )
            .await
            .unwrap();
    }
    // Closing the Conversation ends a live Session itself. Without a call it
    // only closes. Either way nobody keeps a connection.
    if !remove_membership {
        clients[0]
            .session_command(Request {
                operation_id: "native-end-before-close".into(),
                conversation_id: room.id.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(4),
                action: Action::End {
                    reason_code: 0,
                    reason: "explicit Session end before Conversation close".into(),
                },
            })
            .await
            .unwrap();
        wait_slots(&f, 0).await;
    }
    let revision = http
        .conversation_snapshot(&room.id, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap()
        .revision;
    clients[0]
        .close_conversation(
            "native-close-conversation",
            &room.id,
            connect_client::conversations::CloseOptions {
                expected_revision: Some(revision),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    wait_slots(&f, 0).await;
    let page = serde_json::to_value(
        http.conversation_snapshot(&room.id, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(page["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["kind"] == "connection")
        .all(|v| v["data"]["state"] == "retired"));
    let sessions = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["kind"] == "session")
        .map(|v| v["data"]["state"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(sessions, ["ended"]);
    // A closed Conversation takes no new message.
    assert!(clients[0]
        .send_message(
            "native-after-close",
            &room.id,
            "native-after-close-message",
            connect_client::messages::MessageDraft::text_all("closed")
        )
        .await
        .is_err());
    for client in &clients {
        client.close()
    }

    f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_restart_retires_confirmed_and_unconfirmed_native_slots_without_resubmission() {
    let mut f = Fixture::with_membership_scope("EdDSA", 12, true).await;
    ready_endpoint(&f).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = session(&f, &mut client).await;
    negotiate(&mut client, &cid, "restart-ready", "restart-ready-slot").await;
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let scope = CommandScope {
        conversation_id: Some(cid.clone()),
        ..Default::default()
    };
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if http
            .operation_get("restart-ready", scope.clone())
            .await
            .unwrap()
            .state
            == rvoip_uctp::v2::payloads::OperationState::Completed
        {
            break;
        }
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Obtain actual allocated native parameters but withhold the signed peer
    // confirmation. This attempt must never become ready or be submitted twice.
    begin_negotiation(&mut client, &cid, "restart-pending", "restart-pending-slot").await;
    let credential = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let record = |op: &str| {
        f.server
            .store
            .execute_operation_action(
                &credential,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: op.into(),
                },
            )
            .unwrap()
    };
    let before_ready = record("restart-ready");
    let before_pending = record("restart-pending");
    assert_eq!(before_pending.effects.len(), 1);
    assert_eq!(
        before_pending.state,
        connect_protocol::transitions::OperationState::Preparing
    );
    let epoch = f.server.store.runtime_epoch().to_owned();
    // Abrupt owner drop leaves durable native attempts for the successor;
    // no graceful drain is allowed to stand in for restart reconciliation.
    drop(f.server);
    client.close();
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    f.server = loop {
        match RunningCanonicalServer::start(f.config.clone()).await {
            Ok(server) => break server,
            Err(error)
                if error
                    .downcast_ref::<connect_protocol::Error>()
                    .is_some_and(|e| e.code == "installation-busy")
                    && tokio::time::Instant::now() < end =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(error) => panic!("successor native runtime could not start: {error}"),
        }
    };
    assert_ne!(epoch, f.server.store.runtime_epoch());
    f.client.endpoint = f.server.address;
    let credential = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    for (before, expected) in [
        (
            &before_ready,
            connect_protocol::transitions::OperationState::Completed,
        ),
        (
            &before_pending,
            connect_protocol::transitions::OperationState::Failed,
        ),
    ] {
        let after = f
            .server
            .store
            .execute_operation_action(
                &credential,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: before.operation_id.clone(),
                },
            )
            .unwrap();
        assert_eq!(after.record_id, before.record_id);
        assert_eq!(after.state, expected);
        assert_eq!(after.effects.len(), 1);
        assert_eq!(after.effects[0].id, before.effects[0].id);
    }
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let page = serde_json::to_value(
        http.conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    let slots = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["kind"] == "connection")
        .collect::<Vec<_>>();
    assert_eq!(slots.len(), 2);
    assert!(slots.iter().all(|v| v["data"]["state"] == "retired"));
    wait_slots(&f, 0).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    // A fresh signature preserving the original logical intent returns its old
    // status, without opening a new native exchange or changing the effect ID.
    for (op, slot) in [
        ("restart-ready", "restart-ready-slot"),
        ("restart-pending", "restart-pending-slot"),
    ] {
        let scope = CommandScope {
            conversation_id: Some(cid.clone()),
            session_id: Some("native-session".into()),
            connection_id: Some(slot.into()),
            operation_id: Some(op.into()),
            expected_revision: Some(0),
        };
        client.send(payload("connection.offer",json!({"substrate":"quic","capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_offered":[{"id":"voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]})),scope).await.unwrap();
        let response = client.receive_control().await.unwrap();
        assert_eq!(
            response.kind(),
            "operation.updated",
            "{:?}",
            response.original()
        );
        assert_eq!(client.receive_control().await.unwrap().kind(), "ack");
    }
    wait_slots(&f, 0).await;
    client.close();
    f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_signed_parameter_mismatch_keeps_preparing_until_exact_confirmation_recovers() {
    let f = Fixture::with_membership_scope("EdDSA", 12, true).await;
    ready_endpoint(&f).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = session(&f, &mut client).await;
    negotiate(&mut client, &cid, "good-native", "good-slot").await;
    wait_slots(&f, 1).await;
    let (_, callback, scope) = begin_negotiation(&mut client, &cid, "bad-native", "bad-slot").await;
    let p = &callback.original()["payload"];
    let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":"sendrecv","codec":{"name":"pcma","payload_type":8,"params":{"sample_rate":8000,"channels":1}}})).collect::<Vec<_>>();
    let response=serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":p["substrate"],"capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap();
    client
        .answer_connection_offer(&callback, response, &scope)
        .await
        .unwrap();
    let error = client.receive_control().await.unwrap();
    assert_eq!(error.kind(), "error");
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let status_scope = CommandScope {
        conversation_id: Some(cid.clone()),
        ..Default::default()
    };
    assert_eq!(
        http.operation_get("bad-native", status_scope.clone())
            .await
            .unwrap()
            .state,
        rvoip_uctp::v2::payloads::OperationState::Preparing
    );
    wait_slots(&f, 2).await;
    let page = serde_json::to_value(
        http.conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        page["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| v["kind"] == "connection" && v["data"]["state"] == "ready")
            .count(),
        1
    );
    let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":"sendrecv","codec":s["codec"]})).collect::<Vec<_>>();
    let response=serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":p["substrate"],"capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap();
    client
        .answer_connection_offer(&callback, response, &scope)
        .await
        .unwrap();
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if http
            .operation_get("bad-native", status_scope.clone())
            .await
            .unwrap()
            .state
            == rvoip_uctp::v2::payloads::OperationState::Completed
        {
            break;
        }
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    wait_slots(&f, 2).await;
    let credential = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let record = f
        .server
        .store
        .execute_operation_action(
            &credential,
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "bad-native".into(),
            },
        )
        .unwrap();
    assert_eq!(record.effects.len(), 1);
    let page = serde_json::to_value(
        http.conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        page["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| v["kind"] == "connection" && v["data"]["state"] == "ready")
            .count(),
        2
    );
    client.close();
    wait_slots(&f, 0).await;
    f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_cancelled_native_confirmation_cannot_admit_or_mark_ready_and_preserves_other_slot(
) {
    let f = Fixture::with_membership_scope("EdDSA", 12, true).await;
    ready_endpoint(&f).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = session(&f, &mut client).await;
    negotiate(&mut client, &cid, "cancel-good", "cancel-good-slot").await;
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let status_scope = CommandScope {
        conversation_id: Some(cid.clone()),
        ..Default::default()
    };
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if http
            .operation_get("cancel-good", status_scope.clone())
            .await
            .unwrap()
            .state
            == rvoip_uctp::v2::payloads::OperationState::Completed
        {
            break;
        }
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut permission = Scope::collaboration(vec!["*".into()]);
    permission.operations.push("operation.cancel".into());
    let credential = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            permission,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut config = canonical_http_config(&f);
    config.credential = credential.token;
    let mut canceller = CanonicalHttpClient::open(config).await.unwrap();
    let (_, callback, scope) =
        begin_negotiation(&mut client, &cid, "cancel-pending", "cancel-pending-slot").await;
    canceller
        .request(
            payload("operation.cancel", json!({"operation_id":"cancel-pending"})),
            CommandScope {
                conversation_id: Some(cid.clone()),
                operation_id: Some("cancel-decision".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        http.operation_get("cancel-pending", status_scope.clone())
            .await
            .unwrap()
            .state,
        rvoip_uctp::v2::payloads::OperationState::Unknown
    );
    let p = &callback.original()["payload"];
    let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":"sendrecv","codec":s["codec"]})).collect::<Vec<_>>();
    let response=serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":p["substrate"],"capabilities":{"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap();
    client
        .answer_connection_offer(&callback, response, &scope)
        .await
        .unwrap();
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if http
            .operation_get("cancel-pending", status_scope.clone())
            .await
            .unwrap()
            .state
            == rvoip_uctp::v2::payloads::OperationState::Cancelled
        {
            break;
        }
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    wait_slots(&f, 1).await;
    let page = serde_json::to_value(
        http.conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap(),
    )
    .unwrap();
    for (slot, state) in [
        ("cancel-good-slot", "ready"),
        ("cancel-pending-slot", "retired"),
    ] {
        assert!(page["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["kind"] == "connection"
                && v["data"]["connection_id"] == slot
                && v["data"]["state"] == state));
    }
    client.close();
    wait_slots(&f, 0).await;
    f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_native_stream_source_uses_real_current_parent_without_creating_a_control_effect(
) {
    let f = Fixture::with_native_stream_scope("EdDSA", 12).await;
    ready_endpoint(&f).await;
    let mut client = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = session(&f, &mut client).await;
    negotiate(
        &mut client,
        &cid,
        "native-stream-parent",
        "native-stream-parent-slot",
    )
    .await;
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let scope = CommandScope {
        conversation_id: Some(cid.clone()),
        ..Default::default()
    };
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if http
            .operation_get("native-stream-parent", scope.clone())
            .await
            .unwrap()
            .state
            == rvoip_uctp::v2::payloads::OperationState::Completed
        {
            break;
        }
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let credential = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let request = connect_store::PeerAuthorityRequest {
        credentials: vec![credential.clone()],
        device: connect_store::PeerDeviceClaim {
            id: f.client.device_id.clone(),
            kind: f.client.device_kind.clone(),
            platform: f.client.device_platform.clone(),
        },
        key_id: f.client.signing_key_id.clone(),
        algorithm: f.client.signing_algorithm.clone(),
        command: connect_store::PeerCommand::NativeStream(
            connect_protocol::native_streams::Intent {
                operation_id: "source-projection-only".into(),
                conversation_id: cid.clone(),
                session_id: "native-session".into(),
                connection_id: "native-stream-parent-slot".into(),
                expected_revision: Some(1),
                by_participant: None,
                command: connect_protocol::native_streams::Command::Subscribe,
                payload: json!({"subscriptions":[{"strm_id":"voice"}]}),
            },
        ),
    };
    // This backend source check uses the real signed parent's durable result.
    // It does not submit a subscription or stand in for its public handler.
    let proof = f
        .server
        .store
        .admit_peer_authority(
            &request,
            &connect_store::AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let source = f
        .server
        .store
        .project_native_stream_with_peer(&credential, &proof)
        .unwrap();
    assert_eq!(source.parent_operation_id, "native-stream-parent");
    assert_eq!(source.connection.connection.state, "ready");
    assert_eq!(source.stream_revision, 1);
    assert!(http
        .operation_get("source-projection-only", scope)
        .await
        .is_err());
    drop(proof);
    client.close();
    wait_slots(&f, 0).await;
    // Physical disposal precedes the durable retirement transaction. Source
    // planning is metadata; runtime ownership is checked separately on effects.
    let end = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if f.server
            .store
            .admit_peer_authority(
                &request,
                &connect_store::AuthorityWait::new(Duration::from_secs(1)),
            )
            .is_err()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < end,
            "native source did not retire"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    f.server.shutdown().await.unwrap();
}

async fn stream_control(
    client: &mut CanonicalClient,
    cid: &str,
    conn: &str,
    operation: &str,
    revision: u64,
    kind: &str,
    input: serde_json::Value,
) -> Option<Envelope> {
    stream_control_state(
        client,
        cid,
        conn,
        operation,
        revision,
        kind,
        input,
        "completed",
    )
    .await
}
async fn stream_control_state(
    client: &mut CanonicalClient,
    cid: &str,
    conn: &str,
    operation: &str,
    revision: u64,
    kind: &str,
    input: serde_json::Value,
    expected_state: &str,
) -> Option<Envelope> {
    let until = tokio::time::Instant::now() + Duration::from_secs(8);
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(conn.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(revision),
    };
    let request_id =
        tokio::time::timeout_at(until, client.send_value(kind, input.clone(), scope.clone()))
            .await
            .unwrap()
            .unwrap();
    finish_original_control(
        client, scope, request_id, kind, input, expected_state,
        Some(json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})),
        until,
    ).await.0
}

// A Preparing reply/ACK is original durable acceptance. Keep answering any
// expected reoffers while observing only the same journal operation; a Get is
// never a command resubmission or a new media effect. Return the actual final
// signed record alongside the optional original parameter request.
async fn finish_original_control(
    client: &mut CanonicalClient,
    scope: CommandScope,
    request_id: String,
    kind: &str,
    requested: Value,
    expected_state: &str,
    capabilities: Option<Value>,
    until: tokio::time::Instant,
) -> (Option<Envelope>, Envelope) {
    let operation = scope.operation_id.as_deref().unwrap();
    let mut callback = None;
    let mut final_update = None;
    let mut record = None::<String>;
    let mut original_revision = None::<Value>;
    let mut last_revision = None::<u64>;
    let mut matched_state = false;
    let mut failed = false;
    // A pending admission needs one signed read to register this physical
    // reader. Preserve a matching hint even if it precedes the read's ACK.
    let mut read_due = true;
    let mut reply_to = Some(request_id.clone());
    loop {
        assert!(
            tokio::time::Instant::now() < until,
            "original operation deadline: {operation}"
        );
        if reply_to.is_none() && read_due {
            read_due = false;
            let read_scope = CommandScope {
                operation_id: None,
                expected_revision: None,
                ..scope.clone()
            };
            reply_to = Some(
                tokio::time::timeout_at(
                    until,
                    client.send_value(
                        "operation.get",
                        json!({"operation_id":operation}),
                        read_scope,
                    ),
                )
                .await
                .unwrap()
                .unwrap(),
            );
        }
        let frame = tokio::time::timeout_at(until, client.receive_control())
            .await
            .unwrap()
            .unwrap();
        assert!(
            tokio::time::Instant::now() < until,
            "original operation deadline: {operation}"
        );
        if let Some(path) = std::env::var_os("CONNECT_G6_SUBSCRIPTION_SAMPLES") {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap();
            writeln!(file, "{}", json!({"command":kind,"payload":requested,"operation_id":operation,"expected_revision":scope.expected_revision,"read_only_observation":reply_to.as_ref()!=Some(&request_id),"frame":frame.original()})).unwrap();
        }
        use rvoip_uctp::v2::Scope as WireScope;
        if let Some(reply) = frame.scope(WireScope::Reply) {
            assert_eq!(Some(reply), reply_to.as_deref(), "crossed control response");
            assert_eq!(
                frame.scope(WireScope::Conversation),
                scope.conversation_id.as_deref()
            );
            assert_eq!(frame.scope(WireScope::Session), scope.session_id.as_deref());
            assert_eq!(
                frame.scope(WireScope::Connection),
                scope.connection_id.as_deref()
            );
            assert_eq!(
                frame.scope(WireScope::Operation),
                (reply == request_id).then_some(operation)
            );
        }
        match frame.kind() {
            "connection.offer" => {
                assert!(frame.scope(WireScope::Reply).is_none());
                let capabilities = capabilities
                    .as_ref()
                    .expect("command must not prepare another media effect");
                let p = &frame.original()["payload"];
                let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
                let answer=serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":capabilities,"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap();
                tokio::time::timeout_at(
                    until,
                    client.answer_connection_offer(&frame, answer, &scope),
                )
                .await
                .unwrap()
                .unwrap();
                callback = Some(frame);
            }
            "operation.updated" if frame.scope(rvoip_uctp::v2::Scope::Reply).is_none() => {
                let hint = &frame.original()["payload"];
                if frame.scope(WireScope::Operation) == Some(operation)
                    && hint["operation_id"] == operation
                    && frame.expected_revision().is_none()
                    && frame
                        .scope(WireScope::Conversation)
                        .is_none_or(|cid| scope.conversation_id.as_deref() == Some(cid))
                    && frame
                        .scope(WireScope::Session)
                        .is_none_or(|sid| scope.session_id.as_deref() == Some(sid))
                    && frame
                        .scope(WireScope::Connection)
                        .is_none_or(|conn| scope.connection_id.as_deref() == Some(conn))
                {
                    assert_eq!(
                        hint.as_object().unwrap().len(),
                        3,
                        "notice carried a result"
                    );
                    // This follower waits for completion only. Coalesce progress
                    // without clearing a wake that arrived before this ACK.
                    read_due |= !matches!(hint["state"].as_str(), Some("ready" | "committing"));
                }
            }
            "operation.updated" => {
                assert_eq!(
                    frame.original()["in_reply_to"],
                    reply_to.as_deref().expect("unsolicited reply")
                );
                assert!(final_update.is_none(), "duplicate operation receipt");
                let payload = &frame.original()["payload"];
                assert_eq!(
                    payload["operation_id"], operation,
                    "changed original operation"
                );
                assert_eq!(payload["command_type"], kind, "changed original command");
                let observed = payload["record_id"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .unwrap();
                if let Some(original) = record.as_deref() {
                    assert_eq!(observed, original, "changed original operation record");
                } else {
                    record = Some(observed.to_owned());
                }
                if let Some(revision) = original_revision.as_ref() {
                    assert_eq!(
                        payload.get("expected_revision"),
                        Some(revision),
                        "changed original expected revision"
                    );
                } else {
                    assert_eq!(
                        payload.get("expected_revision"),
                        Some(&json!(scope.expected_revision)),
                        "original receipt changed submitted expected revision"
                    );
                    original_revision = Some(payload.get("expected_revision").unwrap().clone());
                }
                let revision = payload["revision"].as_u64().unwrap();
                assert!(
                    last_revision.is_none_or(|last| revision >= last),
                    "original operation revision went backwards"
                );
                last_revision = Some(revision);
                let state = payload["state"].as_str().unwrap();
                if expected_state == "completed" {
                    assert!(
                        matches!(
                            state,
                            "accepted"
                                | "preparing"
                                | "ready"
                                | "committing"
                                | "interrupted"
                                | "unknown"
                                | "completed"
                        ),
                        "original operation failed before completion: {:?}",
                        frame.original()
                    );
                    matched_state = state == "completed";
                } else {
                    assert_eq!(state, expected_state, "{:?}", frame.original());
                    matched_state = true;
                }
                failed = state == "failed";
                final_update = Some(frame);
            }
            "ack" => {
                assert_eq!(
                    frame.original()["in_reply_to"],
                    reply_to.take().expect("unsolicited ACK")
                );
                assert!(
                    !(kind == "stream.subscribe" && expected_state == "failed"),
                    "definitive subscription refusals must terminate with correlated 404/488"
                );
                assert!(record.is_some(), "ACK without original operation receipt");
                if matched_state {
                    return (callback, final_update.take().unwrap());
                }
                assert_eq!(expected_state, "completed");
                assert!(
                    final_update.take().is_some(),
                    "ACK without a current receipt"
                );
            }
            "error" if kind == "stream.subscribe" && expected_state == "failed" => {
                assert!(
                    failed,
                    "a definitive subscription refusal retains its failed operation"
                );
                assert!(
                    callback.is_none(),
                    "refused selection must not allocate native resources"
                );
                assert_eq!(frame.original()["in_reply_to"], request_id);
                assert!(matches!(
                    frame.original()["payload"]["code"].as_u64(),
                    Some(404 | 488)
                ));
                return (callback, final_update.take().unwrap());
            }
            _ => panic!("unexpected native control reply: {:?}", frame.original()),
        }
    }
}

#[tokio::test]
async fn production_signed_native_stream_subscription_routes_audio_and_replays_without_another_effect(
) {
    native_stream_audio_case(false).await;
}
#[tokio::test]
async fn production_native_stream_captured_commit_recovers_storage_without_retaining_original_readers_or_reapplying(
) {
    native_stream_audio_case(true).await;
}
async fn native_stream_audio_case(recording_failure: bool) {
    let f = Fixture::with_native_stream_scope("EdDSA", 12).await;
    ready_endpoint(&f).await;
    let remote_config = party(&f, &f.peer.identity_id, 73);
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(remote_config.clone()).await.unwrap();
    let cid = session(&f, &mut target).await;
    let target_answer = negotiate_named(
        &mut target,
        &cid,
        "stream-target-offer",
        "stream-target",
        "target-voice",
    )
    .await;
    let source_answer = negotiate_named(
        &mut source,
        &cid,
        "stream-source-offer",
        "stream-source",
        "remote-voice",
    )
    .await;
    for (config, operation) in [
        (&f.client, "stream-target-offer"),
        (&remote_config, "stream-source-offer"),
    ] {
        let mut input = canonical_http_config(&f);
        input.credential = config.credential.clone();
        let mut http = CanonicalHttpClient::open(input).await.unwrap();
        let end = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if http
                .operation_get(
                    operation,
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .state
                == rvoip_uctp::v2::payloads::OperationState::Completed
            {
                break;
            }
            assert!(tokio::time::Instant::now() < end);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    if recording_failure {
        let c = rusqlite::Connection::open(&f.config.database).unwrap();
        refuse_fact(
            &c,
            "isolated_stream_recording_failure",
            "select-remote",
            "$.change.Device.Result",
        );
    }
    let callback = stream_control_state(
        &mut target,
        &cid,
        "stream-target",
        "select-remote",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"remote-voice"}],"future_extension":{"retain":"exact"}}),
        if recording_failure {
            "preparing"
        } else {
            "completed"
        },
    )
    .await;
    if recording_failure {
        let end = tokio::time::Instant::now() + Duration::from_secs(1);
        loop {
            match f.server.store.try_acquire_authority(&[
                connect_store::AuthorityScope::conversation(
                    &cid,
                    connect_store::AuthorityMode::Write,
                )
                .unwrap(),
            ]) {
                Ok(held) => {
                    drop(held);
                    break;
                }
                Err(_) => {
                    assert!(
                        tokio::time::Instant::now() < end,
                        "captured receipt retained original command readers"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        let credential = f
            .server
            .store
            .authenticate(&f.client.credential)
            .unwrap()
            .credential_id;
        let before = f
            .server
            .store
            .execute_operation_action(
                &credential,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: "select-remote".into(),
                },
            )
            .unwrap();
        assert_eq!(
            before.state,
            connect_protocol::transitions::OperationState::Preparing
        );
        assert_eq!(before.effects.len(), 1);
        let mut permission = Scope::collaboration(vec!["*".into()]);
        permission
            .operations
            .extend(["operation.cancel".into(), "stream.subscribe".into()]);
        let cancellation = f
            .server
            .store
            .issue(
                &f.client.identity_id,
                permission,
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut config = canonical_http_config(&f);
        config.credential = cancellation.token;
        let mut canceller = CanonicalHttpClient::open(config).await.unwrap();
        canceller
            .request(
                payload("operation.cancel", json!({"operation_id":"select-remote"})),
                CommandScope {
                    conversation_id: Some(cid.clone()),
                    operation_id: Some("late-stream-cancel".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let cancelled = f
            .server
            .store
            .execute_operation_action(
                &credential,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: "select-remote".into(),
                },
            )
            .unwrap();
        assert_eq!(
            cancelled.state,
            connect_protocol::transitions::OperationState::Unknown
        );
        assert!(cancelled.cancel_requested);
        rusqlite::Connection::open(&f.config.database)
            .unwrap()
            .execute_batch("DROP TRIGGER isolated_stream_recording_failure")
            .unwrap();
        let end = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let after = f
                .server
                .store
                .execute_operation_action(
                    &credential,
                    connect_protocol::transitions::OperationAction::Get {
                        operation_id: "select-remote".into(),
                    },
                )
                .unwrap();
            assert_eq!(after.record_id, before.record_id);
            assert_eq!(after.effects[0].id, before.effects[0].id);
            if after.state == connect_protocol::transitions::OperationState::Completed {
                break;
            }
            assert!(tokio::time::Instant::now() < end);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    // Audio uses the existing negotiated mix output when its format matches.
    let target_handle = match callback.as_ref() {
        Some(callback) => callback.original()["payload"]["substrate_setup"]["streams"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["kind"] == "audio")
            .unwrap()["stream_local_id"]
            .as_u64()
            .unwrap() as u16,
        None => target_answer.original()["payload"]["substrate_setup"]["streams"][0]
            ["stream_local_id"]
            .as_u64()
            .unwrap() as u16,
    };
    let source_handle = source_answer.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let scope = CommandScope {
        conversation_id: Some(cid.clone()),
        ..Default::default()
    };
    let status = http
        .operation_get("select-remote", scope.clone())
        .await
        .unwrap();
    let credential = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let durable = f
        .server
        .store
        .execute_operation_action(
            &credential,
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "select-remote".into(),
            },
        )
        .unwrap();
    assert_eq!(durable.effects.len(), 1);
    assert_eq!(status.result.as_ref().unwrap()["stream_revision"], 2);
    assert!(stream_control(
        &mut target,
        &cid,
        "stream-target",
        "select-remote",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"remote-voice"}],"future_extension":{"retain":"exact"}})
    )
    .await
    .is_none());
    assert_eq!(
        serde_json::to_value(http.operation_get("select-remote", scope).await.unwrap()).unwrap(),
        serde_json::to_value(status).unwrap()
    );
    // A changed extension is a different intent under the same logical ID.
    target.send_value("stream.subscribe",json!({"subscriptions":[{"strm_id":"remote-voice"}],"future_extension":{"retain":"changed"}}),CommandScope{conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:Some("stream-target".into()),operation_id:Some("select-remote".into()),expected_revision:Some(1)}).await.unwrap();
    assert_eq!(target.receive_control().await.unwrap().kind(), "error");
    // The same Device/key on another physical peer can recover metadata but
    // cannot borrow the existing route's original physical custody.
    let mut foreign = CanonicalClient::open(f.client.clone()).await.unwrap();
    foreign
        .send(
            payload(
                "stream.subscribe",
                json!({"subscriptions":[{"strm_id":"remote-voice"}]}),
            ),
            CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some("native-session".into()),
                connection_id: Some("stream-target".into()),
                operation_id: Some("foreign-physical-control".into()),
                expected_revision: Some(2),
            },
        )
        .await
        .unwrap();
    let refused = foreign.receive_control().await.unwrap();
    assert_eq!(refused.kind(), "error");
    // Physical denial precedes durable admission, so it cannot reserve an ID
    // or fail an accepted original root owned by another physical peer.
    let refused = f
        .server
        .store
        .execute_operation_action(
            &credential,
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "foreign-physical-control".into(),
            },
        )
        .unwrap_err();
    assert_eq!(refused.code, "forbidden");
    assert_eq!(
        rusqlite::Connection::open(&f.config.database)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM operations WHERE operation_id='foreign-physical-control'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        0
    );
    assert_eq!(
        f.server
            .store
            .execute_operation_action(
                &credential,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: "select-remote".into()
                }
            )
            .unwrap(),
        durable
    );
    drop(foreign);
    let mut clients = vec![source, target];
    assert_audio_reaches_other_participant(&mut clients, source_handle, &[target_handle], 9000)
        .await;
    wait_slots(&f, 2).await;
    assert!(stream_control(
        &mut clients[1],
        &cid,
        "stream-target",
        "remove-remote",
        2,
        "stream.unsubscribe",
        json!({"strm_ids":["remote-voice"]})
    )
    .await
    .is_none());
    assert_audio_is_silent_after_unsubscribe(&mut clients, source_handle, target_handle).await;
    wait_slots(&f, 2).await;
    assert!(stream_control(
        &mut clients[1],
        &cid,
        "stream-target",
        "select-remote-again",
        3,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"remote-voice"}]})
    )
    .await
    .is_none());
    assert_audio_reaches_other_participant(&mut clients, source_handle, &[target_handle], 9400)
        .await;
    drop(clients);
    f.server.shutdown().await.unwrap();
}

async fn assert_audio_is_silent_after_unsubscribe(
    clients: &mut [CanonicalClient],
    source_handle: u16,
    target_handle: u16,
) {
    use rvoip_uctp::substrate::{
        pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload,
    };
    let (source, receivers) = clients.split_at_mut(1);
    let sending = async {
        for seq in 9200..9300u32 {
            source[0]
                .send_native_media_datagram(
                    &pack_rtp_datagram(&RtpDatagram {
                        flags: 0,
                        stream_local_id: source_handle,
                        seq,
                        rtp: RtpMediaPayload {
                            payload: vec![0x80; 160].into(),
                            payload_type: 0,
                            sequence_number: seq as u16,
                            timestamp: seq * 160,
                            ssrc: 0x4736_0001,
                        },
                    })
                    .unwrap(),
                )
                .unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let receiving = async {
        let start = tokio::time::Instant::now();
        while start.elapsed() < Duration::from_millis(1300) {
            // Drain datagrams emitted before the committed unsubscribe. Atomic
            // datagram timeouts preserve the physical connection.
            match tokio::time::timeout(
                Duration::from_millis(50),
                receivers[0].receive_native_media_datagram(),
            )
            .await
            {
                Ok(Ok(bytes)) => {
                    let packet = unpack_rtp_datagram(&bytes).unwrap();
                    assert_eq!(packet.stream_local_id, target_handle);
                    if start.elapsed() >= Duration::from_millis(300) {
                        assert!(
                            packet.rtp.payload.iter().all(|v| *v == 0xff || *v == 0x7f),
                            "removed source still reached receiver"
                        );
                    }
                }
                Ok(Err(error)) => panic!("unsubscribe ended physical receiver: {error:?}"),
                Err(_) => (),
            }
        }
    };
    tokio::join!(sending, receiving);
}

fn av_capabilities() -> serde_json::Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"video_codecs":[{"name":"vp8","params":{"sample_rate":90000,"channels":0}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}
async fn negotiate_av(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
    streams: serde_json::Value,
) -> Envelope {
    negotiate_media(
        client,
        cid,
        operation,
        connection,
        streams,
        av_capabilities(),
    )
    .await
}
async fn negotiate_media(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
    streams: serde_json::Value,
    capabilities: serde_json::Value,
) -> Envelope {
    negotiate_media_payload(
        client,
        cid,
        operation,
        connection,
        json!({"substrate":"quic","capabilities":capabilities,"streams_offered":streams}),
    )
    .await
}
pub(super) async fn negotiate_media_payload(
    client: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    connection: &str,
    offer: Value,
) -> Envelope {
    negotiate_media_payload_in(client, cid, "native-session", operation, connection, offer).await
}
async fn negotiate_media_payload_in(
    client: &mut CanonicalClient,
    cid: &str,
    session: &str,
    operation: &str,
    connection: &str,
    offer: Value,
) -> Envelope {
    let capabilities = offer["capabilities"].clone();
    let observation = std::env::var_os("CONNECT_NATIVE_OFFER_OBSERVATIONS")
        .map(|path| (std::path::PathBuf::from(path), offer.clone()));
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(session.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(0),
    };
    let request_id = client
        .send_value("connection.offer", offer, scope.clone())
        .await
        .unwrap();
    let (answer, callback) = offer_exchange(client, &request_id, &scope).await;
    let p = &callback.original()["payload"];
    let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
    client.answer_connection_offer(&callback,serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":capabilities.clone(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap(),&scope).await.unwrap();
    if let Some((path, offered)) = observation {
        use std::io::Write;
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join(".local/gate-6");
        assert!(path.is_absolute() && path.starts_with(root));
        let mut bytes = serde_json::to_vec(&json!({
            "request_id":request_id, "operation_id":operation,
            "request_payload":offered, "answer":answer.original(),
            "callback_offer":callback.original()
        }))
        .unwrap();
        bytes.push(b'\n');
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
    }
    answer
}

// The first authenticated read pins the record, even if another caller
// reused the same operation ID. Runtime hints can omit the conversation.
struct NativeOperationSignal {
    conversation: String,
    operation: String,
    sender: tokio::sync::broadcast::Sender<String>,
}

impl connect_store::StoreChangeSignal for NativeOperationSignal {
    fn changed(&self, change: &connect_store::StoreChange) {
        use connect_store::StoreChange;
        let row = match change {
            StoreChange::Operation(row)
                if matches!(
                    row.state.as_str(),
                    "completed" | "failed" | "cancelled" | "unknown" | "interrupted"
                ) =>
            {
                row
            }
            // An uncertain write warrants a fresh read. Only an authenticated
            // operation.get can establish a completed operation.
            StoreChange::OperationLost(row) => row,
            _ => return,
        };
        if row.operation_id == self.operation
            && row
                .conversation_id
                .as_ref()
                .is_none_or(|cid| cid == &self.conversation)
        {
            let _ = self.sender.send(row.record_id.clone());
        }
    }
}

async fn native_operation_changed(
    wake: &mut tokio::sync::broadcast::Receiver<String>,
    record: &str,
) {
    loop {
        if wake.recv().await.expect("operation wake lost or closed") == record {
            return;
        }
    }
}

/// Facts of one command in today's journal: the accepted command, issues
/// to the device and results.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct CommandFacts {
    pub(crate) accepted: u64,
    pub(crate) issued: u64,
    pub(crate) results: u64,
}
pub(crate) fn command_facts(c: &rusqlite::Connection, operation: &str) -> CommandFacts {
    let count = |path: &str| {
        c.query_row(
            "SELECT COUNT(*) FROM durable_journal_facts AS fact
             WHERE (fact.mutation_id=?1
                OR EXISTS(SELECT 1 FROM durable_journal_facts AS original
                          WHERE original.seq=fact.original_seq AND original.mutation_id=?1))
               AND json_extract(CAST(fact.body AS TEXT),?2) IS NOT NULL",
            [operation, path],
            |r| r.get::<_, u64>(0),
        )
        .unwrap()
    };
    CommandFacts {
        accepted: count("$.change.Device.Accept"),
        issued: count("$.change.Issue"),
        results: count("$.change.Device.Result"),
    }
}
/// One command as its own sender reads it.
pub(crate) async fn operation_read(
    f: &Fixture,
    credential: &str,
    cid: &str,
    operation: &str,
) -> connect_client::Result<rvoip_uctp::v2::payloads::OperationUpdated> {
    let mut config = canonical_http_config(f);
    config.credential = credential.into();
    let mut http = CanonicalHttpClient::open(config).await?;
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        ..Default::default()
    };
    http.operation_get(operation, scope).await
}
/// Every connection of the Conversation, as a member reads it.
pub(crate) async fn listed_connections(f: &Fixture, cid: &str) -> Vec<Value> {
    let mut http = CanonicalHttpClient::open(canonical_http_config(f))
        .await
        .unwrap();
    let page = http
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    assert!(!page.has_more);
    let mut found: Vec<_> = page
        .items
        .iter()
        .filter(|item| item["kind"] == "connection")
        .map(|item| item["data"].clone())
        .collect();
    found.sort_by_key(|item| item["connection_id"].to_string());
    found
}
pub(crate) async fn listed_connection(f: &Fixture, cid: &str, connection: &str) -> Value {
    let listed = listed_connections(f, cid).await;
    listed
        .iter()
        .find(|item| item["connection_id"] == connection)
        .unwrap_or_else(|| panic!("{connection} is not listed: {listed:?}"))
        .clone()
}
/// What the device answered to the last control of this connection that
/// succeeded and was saved.
pub(crate) fn last_control(f: &Fixture, connection: &str) -> Option<Value> {
    let c = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut query = c
        .prepare(
            "SELECT json_extract(CAST(fact.body AS TEXT),'$.change.Device.Result.payload')
             FROM durable_journal_facts AS fact
             JOIN durable_journal_facts AS original ON original.seq=fact.original_seq
             WHERE json_extract(CAST(fact.body AS TEXT),'$.change.Device.Result.state')='Succeeded'
               AND json_extract(CAST(original.body AS TEXT),'$.change.Device.Accept.seed.connection')=?1
             ORDER BY fact.seq DESC LIMIT 1",
        )
        .unwrap();
    let mut rows = query.query([connection]).unwrap();
    let text: Option<String> = rows.next().unwrap()?.get(0).unwrap();
    // The journal keeps the answer as the bytes of its JSON text.
    let bytes: Vec<u8> = serde_json::from_str(&text?).unwrap();
    Some(serde_json::from_slice(&bytes).unwrap())
}
/// Refuse the save of one kind of fact of one command.
pub(crate) fn refuse_fact(c: &rusqlite::Connection, trigger: &str, operation: &str, path: &str) {
    c.execute_batch(&format!(
        "CREATE TRIGGER {trigger} BEFORE INSERT ON durable_journal_facts
         WHEN json_extract(CAST(NEW.body AS TEXT),'{path}') IS NOT NULL
           AND EXISTS(SELECT 1 FROM durable_journal_facts AS original
                      WHERE original.seq=NEW.original_seq AND original.mutation_id='{operation}')
         BEGIN SELECT RAISE(ABORT,'controlled storage failure'); END;"
    ))
    .unwrap();
}
pub(super) async fn wait_native_operation(f: &Fixture, credential: &str, cid: &str, id: &str) {
    use rvoip_uctp::v2::payloads::OperationState;
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    tokio::time::timeout_at(until, async {
        let mut config = canonical_http_config(f);
        config.credential = credential.into();
        let mut http = CanonicalHttpClient::open(config).await.unwrap();
        let scope = CommandScope {
            conversation_id: Some(cid.into()),
            ..Default::default()
        };
        let (sender, mut wake) = tokio::sync::broadcast::channel(8);
        let signal: std::sync::Arc<dyn connect_store::StoreChangeSignal> =
            std::sync::Arc::new(NativeOperationSignal {
                conversation: cid.into(),
                operation: id.into(),
                sender,
            });
        f.server.store.register_store_changes(&signal).unwrap();
        let mut current = http.operation_get(id, scope.clone()).await.unwrap();
        assert_eq!(current.operation_id.as_str(), id);
        let original = current.record_id.clone().expect("missing operation record");
        loop {
            match current.state {
                OperationState::Completed => return,
                OperationState::Accepted
                | OperationState::Preparing
                | OperationState::Ready
                | OperationState::Committing
                | OperationState::Interrupted
                | OperationState::Unknown => {}
                other => panic!("operation {id} did not complete: {other:?}"),
            }
            native_operation_changed(&mut wake, original.as_str()).await;
            let next = http.operation_get(id, scope.clone()).await.unwrap();
            assert_eq!(next.operation_id, current.operation_id);
            assert_eq!(next.record_id.as_ref(), Some(&original));
            assert_eq!(next.command_type, current.command_type);
            assert_eq!(next.expected_revision, current.expected_revision);
            assert!(next.revision >= current.revision);
            current = next;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("operation {id} missed its completion deadline"));
}
async fn assert_vp8_routes(
    source: &CanonicalClient,
    target: &mut CanonicalClient,
    source_handle: u16,
    target_handle: u16,
) {
    assert_vp8_routes_from(source, target, source_handle, target_handle, 1).await;
}
async fn assert_vp8_routes_from(
    source: &CanonicalClient,
    target: &mut CanonicalClient,
    source_handle: u16,
    target_handle: u16,
    first_sequence: u16,
) -> connect_client::NativeVideoFrame {
    use rvoip_uctp::substrate::{observe_rtp_datagram, pack, MediaDatagram};
    let frame = include_bytes!("../fixtures/gate6-vp8-black-640x360.vp8");
    let sending = async {
        for sequence in first_sequence..first_sequence + 29 {
            let mut rtp = vec![0x80, 0x80 | 96];
            rtp.extend_from_slice(&sequence.to_be_bytes());
            rtp.extend_from_slice(&(u32::from(sequence) * 9000).to_be_bytes());
            rtp.extend_from_slice(&0x6476_7001u32.to_be_bytes());
            rtp.push(0x10);
            rtp.extend_from_slice(frame);
            source
                .send_native_media_datagram(&pack(&MediaDatagram {
                    flags: 0,
                    stream_local_id: source_handle,
                    seq: u32::from(sequence),
                    payload: rtp.into(),
                }))
                .unwrap();
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    };
    let receiving = tokio::time::timeout(Duration::from_secs(3), async {
        let mut assembler = connect_client::VideoFrameAssembler::default();
        loop {
            let bytes = target.receive_native_media_datagram().await.unwrap();
            let packet = observe_rtp_datagram(&bytes).unwrap();
            if packet.stream_local_id != target_handle {
                continue;
            }
            let raw = packet.rtp.packet().serialize().unwrap().to_vec();
            let packet = connect_client::NativeVideoPacket::parse(raw).unwrap();
            assert_eq!(packet.payload_type, 96);
            assert!(packet.marker);
            if let Some(received) = assembler.push(&packet).unwrap() {
                assert_eq!(received.encoded.as_slice(), frame);
                assert!(received.keyframe);
                if let Some(directory) = std::env::var_os("CONNECT_GATE6_VIDEO_SAMPLES") {
                    let directory = std::path::PathBuf::from(directory);
                    std::fs::create_dir_all(&directory).unwrap();
                    std::fs::write(directory.join("received.vp8"), &received.encoded).unwrap();
                }
                break received;
            }
        }
    });
    let (_, result) = tokio::join!(sending, receiving);
    result.expect("VP8 must cross the actual selected native route")
}
/// A call has video from the start and one person's connection offered only
/// audio. No video reaches or leaves that person, until they answer the new
/// offer that a video subscription brings. Any datagram that carries the VP8
/// fixture counts as video.
#[tokio::test]
async fn production_native_audio_only_connection_carries_no_video_until_a_new_offer_is_answered() {
    use rvoip_uctp::substrate::{pack, MediaDatagram};
    const FRAME: &[u8] = include_bytes!("../fixtures/gate6-vp8-black-640x360.vp8");
    fn packet(handle: u16, sequence: u16) -> Vec<u8> {
        let mut rtp = vec![0x80, 0x80 | 96];
        rtp.extend_from_slice(&sequence.to_be_bytes());
        rtp.extend_from_slice(&(u32::from(sequence) * 9000).to_be_bytes());
        rtp.extend_from_slice(&0x6476_7001u32.to_be_bytes());
        rtp.push(0x10);
        rtp.extend_from_slice(FRAME);
        pack(&MediaDatagram {
            flags: 0,
            stream_local_id: handle,
            seq: u32::from(sequence),
            payload: rtp.into(),
        })
        .to_vec()
    }
    /// Send 30 frames to each handle and count those the other person gets.
    async fn arrived(
        from: &CanonicalClient,
        to: &mut CanonicalClient,
        handles: impl Iterator<Item = u16> + Clone,
        first: u16,
    ) -> usize {
        let sending = async {
            let mut sequence = first;
            for _ in 0..30 {
                for handle in handles.clone() {
                    from.send_native_media_datagram(&packet(handle, sequence))
                        .unwrap();
                    sequence += 1;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        };
        let mut video = 0;
        let receiving = async {
            let _ = tokio::time::timeout(Duration::from_millis(2500), async {
                loop {
                    let bytes = to.receive_native_media_datagram().await.unwrap();
                    video += usize::from(bytes.windows(48).any(|w| w == &FRAME[..48]));
                }
            })
            .await;
        };
        tokio::join!(sending, receiving);
        video
    }
    // Cancelling a control read closes this client, so read only frames that
    // must come: up to the final reply, or the server's new offer.
    async fn controls(client: &mut CanonicalClient) -> Option<Envelope> {
        loop {
            let frame = client.receive_control().await.unwrap();
            match frame.kind() {
                "ack" => return None,
                "connection.offer" => return Some(frame),
                "operation.updated" => {
                    assert_eq!(frame.original()["payload"]["state"], "completed")
                }
                other => panic!("{other}: {:?}", frame.original()),
            }
        }
    }
    let f = Fixture::with_native_stream_scope("EdDSA", 12).await;
    ready_endpoint(&f).await;
    let camera_config = party_with_capabilities(
        &f,
        &f.peer.identity_id,
        85,
        true,
        vec!["audio".into(), "video".into()],
    );
    let mut quiet = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut camera = CanonicalClient::open(camera_config.clone()).await.unwrap();
    let capabilities = json!({"audio":["g.711-mu"],"video":["vp8"]});
    let cid = session_with_peer(
        &f,
        &mut quiet,
        Some(&mut camera),
        "native",
        "voice+video",
        capabilities.clone(),
        capabilities,
    )
    .await;
    let quiet_answer = negotiate_av(&mut quiet,&cid,"quiet-offer","quiet",json!([{"id":"quiet-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
    let camera_answer = negotiate_av(&mut camera,&cid,"camera-offer","camera",json!([{"id":"camera-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},{"id":"camera-video","kind":"video","direction":"sendrecv","codec_preferences":["vp8"]}])).await;
    wait_native_operation(&f, &f.client.credential, &cid, "quiet-offer").await;
    wait_native_operation(&f, &camera_config.credential, &cid, "camera-offer").await;
    let handle = |answer: &Envelope, id: &str| {
        answer.original()["payload"]["substrate_setup"]["streams"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["strm_id"] == id)
            .unwrap()["stream_local_id"]
            .as_u64()
            .unwrap() as u16
    };
    let quiet_audio = handle(&quiet_answer, "quiet-audio");
    let camera_audio = handle(&camera_answer, "camera-audio");
    let camera_video = handle(&camera_answer, "camera-video");
    stream_control(
        &mut quiet,
        &cid,
        "quiet",
        "quiet-hears",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"camera-audio"}]}),
    )
    .await;
    stream_control(
        &mut camera,
        &cid,
        "camera",
        "camera-hears",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"quiet-audio"}]}),
    )
    .await;
    let mut clients = vec![camera, quiet];
    assert_audio_reaches_other_participant(&mut clients, camera_audio, &[quiet_audio], 18000).await;
    clients.swap(0, 1);
    assert_audio_reaches_other_participant(&mut clients, quiet_audio, &[camera_audio], 18100).await;
    clients.swap(0, 1);
    let mut quiet = clients.pop().unwrap();
    let mut camera = clients.pop().unwrap();

    let camera_only = std::iter::once(camera_video);
    let unasked = arrived(&camera, &mut quiet, camera_only.clone(), 1).await;
    assert_eq!(unasked, 0, "video arrived without a subscription");
    // The camera's owner asks for video from a person who offered none.
    let person = quiet_answer.original()["payload"]["by_participant"].clone();
    camera
        .send_value(
            "stream.subscribe",
            json!({"subscriptions":[{"from_participant":person,"kinds":["video"]}]}),
            CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some("native-session".into()),
                connection_id: Some("camera".into()),
                operation_id: Some("ask-quiet-video".into()),
                expected_revision: Some(2),
            },
        )
        .await
        .unwrap();
    assert!(controls(&mut camera).await.is_none());
    // Their own audio handle, and every other handle they could guess.
    assert!((1..=8).contains(&quiet_audio));
    let sent = arrived(&quiet, &mut camera, 1..=8, 1).await;
    assert_eq!(sent, 0, "video left a connection that offered only audio");
    // The silence above was a refusal: this connection still carries audio.
    let mut clients = vec![quiet, camera];
    assert_audio_reaches_other_participant(&mut clients, quiet_audio, &[camera_audio], 20000).await;
    let mut camera = clients.pop().unwrap();
    let mut quiet = clients.pop().unwrap();

    // Ask to receive video, but never answer the server's new offer.
    quiet
        .send_value(
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":"camera-video"}]}),
            CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some("native-session".into()),
                connection_id: Some("quiet".into()),
                operation_id: Some("quiet-asks-video".into()),
                expected_revision: Some(2),
            },
        )
        .await
        .unwrap();
    let callback = controls(&mut quiet).await.expect("a new offer with video");
    let unanswered = arrived(&camera, &mut quiet, camera_only.clone(), 2000).await;
    assert_eq!(
        unanswered, 0,
        "video arrived before the new offer was answered"
    );
    // Control: the same detector sees video once the new offer is answered.
    let p = &callback.original()["payload"];
    let streams = p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s| json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
    let answer = json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":av_capabilities(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]});
    let scope = CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some("native-session".into()),
        connection_id: Some("quiet".into()),
        operation_id: Some("quiet-asks-video".into()),
        expected_revision: Some(2),
    };
    quiet
        .answer_connection_offer(&callback, serde_json::from_value(answer).unwrap(), &scope)
        .await
        .unwrap();
    assert!(controls(&mut quiet).await.is_none());
    let answered = arrived(&camera, &mut quiet, camera_only, 3000).await;
    assert!(answered >= 25, "only {answered} of 30 frames arrived");
    drop((quiet, camera));
    f.server.shutdown().await.unwrap();
}
#[tokio::test]
async fn production_native_video_subscription_negotiates_real_resources_and_routes_vp8() {
    native_video_selection_case(true, false, false).await;
}
#[tokio::test]
async fn production_native_video_claim_cannot_bypass_verified_audio_only_endpoint() {
    native_video_selection_case(false, false, false).await;
}
#[tokio::test]
async fn production_native_participant_video_selection_routes_real_vp8() {
    native_video_selection_case(true, true, false).await;
}
async fn native_video_selection_case(
    endpoint_video: bool,
    participant_selector: bool,
    _joint: bool,
) {
    let f = Fixture::with_native_stream_scope("EdDSA", 12).await;
    ready_endpoint(&f).await;
    let source_config = party_with_capabilities(
        &f,
        &f.peer.identity_id,
        85,
        false,
        if endpoint_video {
            vec!["audio".into(), "video".into()]
        } else {
            vec!["audio".into()]
        },
    );
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(source_config.clone()).await.unwrap();
    let capabilities = json!({"audio":["g.711-mu"],"video":["vp8"]});
    let cid = session_with_peer(
        &f,
        &mut target,
        Some(&mut source),
        "native",
        "voice+video",
        capabilities.clone(),
        capabilities,
    )
    .await;
    let target_answer=negotiate_av(&mut target,&cid,"video-target-offer","video-target",json!([{"id":"monitor-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
    let source_answer=negotiate_av(&mut source,&cid,"video-source-offer","video-source",if endpoint_video {json!([{"id":"source-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]},{"id":"source-camera","kind":"video","direction":"sendonly","codec_preferences":["vp8"]}])}else{json!([{"id":"source-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])}).await;
    wait_native_operation(&f, &f.client.credential, &cid, "video-target-offer").await;
    wait_native_operation(&f, &source_config.credential, &cid, "video-source-offer").await;
    stream_control(
        &mut target,
        &cid,
        "video-target",
        "video-select-audio",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"source-audio"}]}),
    )
    .await;
    let source_audio_handle = source_answer.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["strm_id"] == "source-audio")
        .unwrap()["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let target_audio_handle = target_answer.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let mut clients = vec![source, target];
    if !_joint {
        assert_audio_reaches_other_participant(
            &mut clients,
            source_audio_handle,
            &[target_audio_handle],
            18000,
        )
        .await;
    }
    if !endpoint_video {
        clients[0].send_value("connection.offer",json!({"substrate":"quic","capabilities":av_capabilities(),"streams_offered":[{"id":"denied-camera","kind":"video","direction":"sendonly","codec_preferences":["vp8"]}]}),CommandScope{conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:Some("denied-video-slot".into()),operation_id:Some("denied-video-claim".into()),expected_revision:Some(0)}).await.unwrap();
        let failed = clients[0].receive_control().await.unwrap();
        assert_eq!(failed.kind(), "operation.updated");
        assert_eq!(failed.original()["payload"]["state"], "failed");
        assert_eq!(clients[0].receive_control().await.unwrap().kind(), "ack");
        let credential = f
            .server
            .store
            .authenticate(&source_config.credential)
            .unwrap()
            .credential_id;
        let record = f
            .server
            .store
            .execute_operation_action(
                &credential,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: "denied-video-claim".into(),
                },
            )
            .unwrap();
        assert!(record.effects.is_empty());
        wait_slots(&f, 2).await;
        assert_audio_reaches_other_participant(
            &mut clients,
            source_audio_handle,
            &[target_audio_handle],
            18200,
        )
        .await;
        drop(clients);
        f.server.shutdown().await.unwrap();
        return;
    }
    let scope = CommandScope {
        conversation_id: Some(cid.clone()),
        session_id: Some("native-session".into()),
        connection_id: Some("video-target".into()),
        operation_id: Some("select-camera".into()),
        expected_revision: Some(2),
    };
    clients[1]
        .send_value(
            "stream.subscribe",
            if participant_selector {
                json!({"subscriptions":[{"from_participant":source_answer.original()["payload"]["by_participant"],"kinds":["video"]}]})
            } else {
                json!({"subscriptions":[{"strm_id":"source-camera"}]})
            },
            scope.clone(),
        )
        .await
        .unwrap();
    let callback = clients[1].receive_control().await.unwrap();
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{:?}",
        callback.original()
    );
    let p = &callback.original()["payload"];
    let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
    let correct = json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":av_capabilities(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]});
    let mut stale = correct.clone();
    stale["substrate_setup"]["revision"] = json!(4);
    clients[1]
        .answer_connection_offer(&callback, serde_json::from_value(stale).unwrap(), &scope)
        .await
        .unwrap();
    assert_eq!(clients[1].receive_control().await.unwrap().kind(), "error");
    // Session-owned stream controls have one journal record and no legacy
    // effects row. A refused confirmation cannot advance that record.
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let read_scope = CommandScope {
        operation_id: None,
        expected_revision: None,
        ..scope.clone()
    };
    let preparing = http
        .operation_get("select-camera", read_scope.clone())
        .await
        .unwrap();
    assert_eq!(
        preparing.state,
        rvoip_uctp::v2::payloads::OperationState::Preparing
    );
    assert_eq!(preparing.expected_revision, Some(2));
    assert!(preparing.result.is_none());
    let original = preparing.record_id.as_ref().unwrap().as_str();
    // The invalid signed confirmation cannot commit new resources or disturb
    // already authorized audio while the same negotiation remains pending.
    if !_joint {
        assert_audio_reaches_other_participant(
            &mut clients,
            source_audio_handle,
            &[target_audio_handle],
            18200,
        )
        .await;
    }
    clients[1]
        .answer_connection_offer(&callback, serde_json::from_value(correct).unwrap(), &scope)
        .await
        .unwrap();
    let completed = clients[1].receive_control().await.unwrap();
    assert_eq!(completed.kind(), "operation.updated");
    assert_eq!(completed.original()["payload"]["state"], "completed");
    assert_eq!(clients[1].receive_control().await.unwrap().kind(), "ack");
    assert_eq!(completed.original()["payload"]["record_id"], original);
    let after = http
        .operation_get("select-camera", read_scope)
        .await
        .unwrap();
    assert_eq!(after.record_id, preparing.record_id);
    assert_eq!(after.operation_id, preparing.operation_id);
    assert_eq!(after.command_type, preparing.command_type);
    assert_eq!(after.expected_revision, preparing.expected_revision);
    assert_eq!(
        after.state,
        rvoip_uctp::v2::payloads::OperationState::Completed
    );
    assert!(after.revision > preparing.revision);
    assert_eq!(after.result.as_ref().unwrap()["resources_changed"], true);
    assert_eq!(after.result.as_ref().unwrap()["stream_revision"], 3);
    let target_handle = callback.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["strm_id"] == "source-camera")
        .unwrap()["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let source_handle = source_answer.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["strm_id"] == "source-camera")
        .unwrap()["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    #[cfg(feature = "test-support")]
    if _joint {
        joint_packet_isolation::run(
            &f,
            &mut clients,
            &source_config.credential,
            [source_audio_handle, source_handle],
            [target_audio_handle, target_handle],
        )
        .await;
        drop(clients);
        f.server.shutdown().await.unwrap();
        return;
    }
    let (sources, targets) = clients.split_at_mut(1);
    assert_vp8_routes(&sources[0], &mut targets[0], source_handle, target_handle).await;
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        18400,
    )
    .await;
    wait_slots(&f, 2).await;
    drop(clients);
    f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_accepted_live_video_upgrade_adds_connections_and_preserves_existing_audio() {
    live_video_upgrade_and_connection_end(false).await;
}
#[tokio::test]
async fn production_native_connection_end_captured_outcome_recovers_after_recording_failure_and_cancel(
) {
    live_video_upgrade_and_connection_end(true).await;
}
async fn live_video_upgrade_and_connection_end(recording_failure: bool) {
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    ready_endpoint(&f).await;
    let source_config = party_with_capabilities(
        &f,
        &f.peer.identity_id,
        86,
        true,
        vec!["audio".into(), "video".into()],
    );
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(source_config.clone()).await.unwrap();
    let formats = json!({"audio":["g.711-mu"],"video":["vp8"]});
    let cid = session_with_peer(
        &f,
        &mut target,
        Some(&mut source),
        "native",
        "voice",
        formats.clone(),
        formats,
    )
    .await;
    let target_audio=negotiate_av(&mut target,&cid,"upgrade-target-audio-offer","upgrade-target-audio",json!([{"id":"upgrade-monitor-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
    let source_audio=negotiate_av(&mut source,&cid,"upgrade-source-audio-offer","upgrade-source-audio",json!([{"id":"upgrade-source-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
    wait_native_operation(&f, &f.client.credential, &cid, "upgrade-target-audio-offer").await;
    wait_native_operation(
        &f,
        &source_config.credential,
        &cid,
        "upgrade-source-audio-offer",
    )
    .await;
    stream_control(
        &mut target,
        &cid,
        "upgrade-target-audio",
        "upgrade-select-audio",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"upgrade-source-audio"}]}),
    )
    .await;
    stream_control(
        &mut source,
        &cid,
        "upgrade-source-audio",
        "upgrade-select-return",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"upgrade-monitor-audio"}]}),
    )
    .await;
    let source_audio_handle = source_audio.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let target_audio_handle = target_audio.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let mut clients = vec![source, target];
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        13000,
    )
    .await;
    // This offer is duplex: exercise the return direction before asserting
    // readiness-gated Active, then retain that phase across the additive upgrade.
    clients.swap(0, 1);
    assert_audio_reaches_other_participant(
        &mut clients,
        target_audio_handle,
        &[source_audio_handle],
        13500,
    )
    .await;
    clients.swap(0, 1);
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snapshot = clients[1]
            .conversation_snapshot(&cid, serde_json::from_value(json!({})).unwrap())
            .await
            .unwrap();
        if snapshot
            .items
            .iter()
            .any(|item| item["kind"] == "session" && item["data"]["state"] == "active")
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "actual duplex did not activate the Session"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let upgrade = Request {
        operation_id: "accepted-live-video-upgrade".into(),
        conversation_id: cid.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: Some(1),
        action: Action::Upgrade {
            media: vec!["video".into()],
        },
    };
    let outcome = {
        // The person who listens asks for video while the other one speaks.
        let mut asking = CanonicalClient::open(f.client.clone()).await.unwrap();
        let (source, target) = clients.split_at(1);
        audio_through_change(
            &source[0],
            &target[0],
            source_audio_handle,
            target_audio_handle,
            20000,
            async { asking.session_command(upgrade.clone()).await },
        )
        .await
        .unwrap()
    };
    let Outcome::SessionControl(outcome) = outcome else {
        panic!()
    };
    assert_eq!(outcome.session.media, vec!["audio", "video"]);
    assert_eq!(outcome.session.state, "active");
    // Desired Session media is distinct from actual new Connection readiness.
    // Existing audio ports, operation identities and stream revision stay live.
    wait_slots(&f, 2).await;
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        13200,
    )
    .await;
    let source_video=negotiate_av(&mut clients[0],&cid,"upgrade-source-video-offer","upgrade-source-video",json!([{"id":"upgrade-camera","kind":"video","direction":"sendonly","codec_preferences":["vp8"]}])).await;
    negotiate_av(&mut clients[1],&cid,"upgrade-target-video-offer","upgrade-target-video",json!([{"id":"upgrade-monitor-video","kind":"video","direction":"recvonly","codec_preferences":["vp8"]}])).await;
    wait_native_operation(
        &f,
        &source_config.credential,
        &cid,
        "upgrade-source-video-offer",
    )
    .await;
    wait_native_operation(&f, &f.client.credential, &cid, "upgrade-target-video-offer").await;
    let callback = stream_control(
        &mut clients[1],
        &cid,
        "upgrade-target-video",
        "upgrade-select-camera",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"upgrade-camera"}]}),
    )
    .await
    .unwrap();
    let target_handle = callback.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["strm_id"] == "upgrade-camera")
        .unwrap()["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let source_handle = source_video.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let (sources, targets) = clients.split_at_mut(1);
    assert_vp8_routes(&sources[0], &mut targets[0], source_handle, target_handle).await;
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        13400,
    )
    .await;
    wait_slots(&f, 4).await;
    assert_eq!(
        clients[1].session_command(upgrade).await.unwrap(),
        Outcome::SessionControl(outcome)
    );
    wait_slots(&f, 4).await;
    let mut http = CanonicalHttpClient::open(canonical_http_config(&f))
        .await
        .unwrap();
    let unsupported = http
        .request(
            payload(
                "connection.end",
                json!({"reason_code":1000,"reason":"finished"}),
            ),
            CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some("native-session".into()),
                connection_id: Some("upgrade-target-video".into()),
                operation_id: Some("http-cannot-end-video".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(unsupported.frames[0].original()["payload"]["code"], 501);
    assert_eq!(
        unsupported.frames[0].original()["payload"]["reason"],
        "unsupported_feature"
    );
    wait_slots(&f, 4).await;
    // A second physical peer with identical Device/key/credential can read
    // metadata but cannot end the original peer's owned native route.
    let mut foreign = CanonicalClient::open(f.client.clone()).await.unwrap();
    foreign
        .send_value(
            "connection.end",
            json!({"reason_code":1000,"reason":"finished"}),
            CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some("native-session".into()),
                connection_id: Some("upgrade-target-video".into()),
                operation_id: Some("foreign-end-video".into()),
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(foreign.receive_control().await.unwrap().kind(), "error");
    let credential = f
        .server
        .store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let refused = f
        .server
        .store
        .execute_operation_action(
            &credential,
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "foreign-end-video".into(),
            },
        )
        .unwrap_err();
    assert_eq!(refused.code, "forbidden");
    assert_eq!(
        rusqlite::Connection::open(&f.config.database)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM operations WHERE operation_id='foreign-end-video'",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        0
    );
    wait_slots(&f, 4).await;
    drop(foreign);
    if recording_failure {
        refuse_fact(
            &rusqlite::Connection::open(&f.config.database).unwrap(),
            "isolated_end_recording_failure",
            "end-target-video",
            "$.change.Device.Result",
        );
        end_native_connection(
            &mut clients[1],
            &cid,
            "upgrade-target-video",
            "end-target-video",
            None,
            "committing",
        )
        .await;
        wait_slots(&f, 3).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(held) = f.server.store.try_acquire_authority(&[
                connect_store::AuthorityScope::conversation(
                    &cid,
                    connect_store::AuthorityMode::Write,
                )
                .unwrap(),
            ]) {
                drop(held);
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "captured end retained command readers"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let credential = f
            .server
            .store
            .authenticate(&f.client.credential)
            .unwrap()
            .credential_id;
        let get = || {
            f.server
                .store
                .execute_operation_action(
                    &credential,
                    connect_protocol::transitions::OperationAction::Get {
                        operation_id: "end-target-video".into(),
                    },
                )
                .unwrap()
        };
        let before = get();
        assert_eq!(
            before.state,
            connect_protocol::transitions::OperationState::Preparing
        );
        assert_eq!(before.effects.len(), 1);
        let mut permission = Scope::collaboration(vec!["*".into()]);
        permission
            .operations
            .extend(["connection.end".into(), "operation.cancel".into()]);
        let cancellation = f
            .server
            .store
            .issue(
                &f.client.identity_id,
                permission,
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut config = canonical_http_config(&f);
        config.credential = cancellation.token;
        let mut http = CanonicalHttpClient::open(config).await.unwrap();
        http.request(
            payload(
                "operation.cancel",
                json!({"operation_id":"end-target-video"}),
            ),
            CommandScope {
                conversation_id: Some(cid.clone()),
                operation_id: Some("late-end-cancel".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            get().state,
            connect_protocol::transitions::OperationState::Unknown
        );
        rusqlite::Connection::open(&f.config.database)
            .unwrap()
            .execute_batch("DROP TRIGGER isolated_end_recording_failure")
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let after = get();
            assert_eq!(after.record_id, before.record_id);
            assert_eq!(after.effects[0].id, before.effects[0].id);
            if after.state == connect_protocol::transitions::OperationState::Completed {
                assert!(after.cancel_requested);
                break;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let ended = end_native_connection(
        &mut clients[1],
        &cid,
        "upgrade-target-video",
        "end-target-video",
        None,
        "completed",
    )
    .await;
    assert_eq!(
        ended["result"],
        json!({"connection_id":"upgrade-target-video","ended":true})
    );
    wait_slots(&f, 3).await;
    let replay = end_native_connection(
        &mut clients[1],
        &cid,
        "upgrade-target-video",
        "end-target-video",
        None,
        "completed",
    )
    .await;
    assert_eq!(ended, replay);
    wait_slots(&f, 3).await;
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        13600,
    )
    .await;
    // The same physical peer can still use the Session and negotiate a fresh
    // Connection after ending its previous video Connection.
    negotiate_av(&mut clients[1], &cid, "replacement-video-offer", "replacement-video", json!([{"id":"replacement-monitor","kind":"video","direction":"recvonly","codec_preferences":["vp8"]}])).await;
    wait_native_operation(&f, &f.client.credential, &cid, "replacement-video-offer").await;
    wait_slots(&f, 4).await;
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        13800,
    )
    .await;
    drop(clients);
    f.server.shutdown().await.unwrap();
}

async fn end_native_connection(
    client: &mut CanonicalClient,
    cid: &str,
    conn: &str,
    operation: &str,
    revision: Option<u64>,
    state: &str,
) -> Value {
    // Termination acknowledgement is acceptance, not completed retirement.
    // Keep the original helper's eight-second budget as one absolute cutoff.
    let until = tokio::time::Instant::now() + Duration::from_secs(8);
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some(conn.into()),
        operation_id: Some(operation.into()),
        expected_revision: revision,
    };
    let input = json!({"reason_code":1000,"reason":"finished","future":{"keep":true}});
    let request = tokio::time::timeout_at(
        until,
        client.send_value("connection.end", input.clone(), scope.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    let (offer, updated) = finish_original_control(
        client,
        scope,
        request,
        "connection.end",
        input,
        state,
        None,
        until,
    )
    .await;
    assert!(
        offer.is_none(),
        "connection termination must not allocate media"
    );
    updated.original()["payload"].clone()
}

#[tokio::test]
async fn production_native_screen_upgrade_routes_distinct_vp8_and_closes_without_losing_audio() {
    native_screen_case(0, false).await;
}
#[tokio::test]
async fn production_native_screen_cannot_borrow_verified_video_endpoint_permission() {
    native_screen_case(1, false).await;
}
#[tokio::test]
async fn production_native_screen_cannot_borrow_a_participants_accepted_camera_capability() {
    native_screen_case(2, false).await;
}
#[tokio::test]
async fn production_native_participant_screen_selection_routes_real_vp8() {
    native_screen_case(0, true).await;
}
async fn native_screen_case(refusal: u8, participant_selector: bool) {
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    ready_endpoint_with_capabilities(&f, vec!["audio".into(), "screen".into()]).await;
    let source_config = party_with_capabilities(
        &f,
        &f.peer.identity_id,
        87,
        false,
        if refusal == 1 {
            vec!["audio".into(), "video".into()]
        } else {
            vec!["audio".into(), "screen".into()]
        },
    );
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(source_config.clone()).await.unwrap();
    let caps = json!({"audio":["g.711-mu"],"video":["vp8"],"screen":["vp8"]});
    let accepted = if refusal == 2 {
        json!({"audio":["g.711-mu"],"video":["vp8"]})
    } else {
        caps.clone()
    };
    let cid = session_with_peer(
        &f,
        &mut target,
        Some(&mut source),
        "native",
        "voice",
        caps,
        accepted,
    )
    .await;
    let target_audio=negotiate_av(&mut target,&cid,"screen-target-audio-offer","screen-target-audio",json!([{"id":"screen-monitor-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
    let source_audio=negotiate_av(&mut source,&cid,"screen-source-audio-offer","screen-source-audio",json!([{"id":"screen-source-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
    wait_native_operation(&f, &f.client.credential, &cid, "screen-target-audio-offer").await;
    wait_native_operation(
        &f,
        &source_config.credential,
        &cid,
        "screen-source-audio-offer",
    )
    .await;
    stream_control(
        &mut target,
        &cid,
        "screen-target-audio",
        "screen-select-audio",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"screen-source-audio"}]}),
    )
    .await;
    let source_audio_handle = source_audio.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let target_audio_handle = target_audio.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let mut clients = vec![source, target];
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        21000,
    )
    .await;
    let upgrade = Request {
        operation_id: "accepted-live-screen-upgrade".into(),
        conversation_id: cid.clone(),
        session_id: "native-session".into(),
        by_participant: None,
        expected_revision: Some(1),
        action: Action::Upgrade {
            media: vec!["screen".into()],
        },
    };
    let upgraded = clients[1].session_command(upgrade.clone()).await.unwrap();
    let Outcome::SessionControl(result) = &upgraded else {
        panic!()
    };
    assert_eq!(result.session.media, vec!["audio", "screen"]);
    wait_slots(&f, 2).await;
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        21200,
    )
    .await;
    if refusal != 0 {
        clients[0].send_value("connection.offer",json!({"substrate":"quic","capabilities":av_capabilities(),"streams_offered":[{"id":"denied-screen","kind":"screen","direction":"sendonly","codec_preferences":["vp8"]}]}),CommandScope {conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:Some("denied-screen-slot".into()),operation_id:Some("denied-screen-offer".into()),expected_revision:Some(0)}).await.unwrap();
        let failed = clients[0].receive_control().await.unwrap();
        assert_eq!(failed.kind(), "operation.updated");
        assert_eq!(failed.original()["payload"]["state"], "failed");
        assert_eq!(clients[0].receive_control().await.unwrap().kind(), "ack");
        let credential = f
            .server
            .store
            .authenticate(&source_config.credential)
            .unwrap()
            .credential_id;
        let failed = f
            .server
            .store
            .execute_operation_action(
                &credential,
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: "denied-screen-offer".into(),
                },
            )
            .unwrap();
        assert!(failed.effects.is_empty());
        wait_slots(&f, 2).await;
        assert_audio_reaches_other_participant(
            &mut clients,
            source_audio_handle,
            &[target_audio_handle],
            21400,
        )
        .await;
        drop(clients);
        f.server.shutdown().await.unwrap();
        return;
    }
    let source_screen=negotiate_av(&mut clients[0],&cid,"screen-source-offer","screen-source",json!([{"id":"shared-desktop","kind":"screen","direction":"sendonly","codec_preferences":["vp8"]}])).await;
    let target_screen=negotiate_av(&mut clients[1],&cid,"screen-target-offer","screen-target",json!([{"id":"desktop-monitor","kind":"screen","direction":"recvonly","codec_preferences":["vp8"]}])).await;
    wait_native_operation(&f, &source_config.credential, &cid, "screen-source-offer").await;
    wait_native_operation(&f, &f.client.credential, &cid, "screen-target-offer").await;
    assert_eq!(
        source_screen.original()["payload"]["substrate_setup"]["streams"][0]["kind"],
        "screen"
    );
    assert_eq!(
        target_screen.original()["payload"]["substrate_setup"]["streams"][0]["kind"],
        "screen"
    );
    let callback = stream_control(
        &mut clients[1],
        &cid,
        "screen-target",
        "select-shared-desktop",
        1,
        "stream.subscribe",
        if participant_selector {
            json!({"subscriptions":[{"from_participant":source_screen.original()["payload"]["by_participant"],"kinds":["screen"]}]})
        } else {
            json!({"subscriptions":[{"strm_id":"shared-desktop"}]})
        },
    )
    .await
    .unwrap();
    let binding = callback.original()["payload"]["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["strm_id"] == "shared-desktop")
        .unwrap();
    assert_eq!(binding["kind"], "screen");
    let target_handle = binding["stream_local_id"].as_u64().unwrap() as u16;
    let source_handle = source_screen.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let (sources, targets) = clients.split_at_mut(1);
    assert_vp8_routes(&sources[0], &mut targets[0], source_handle, target_handle).await;
    wait_slots(&f, 4).await;
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        21600,
    )
    .await;
    assert_eq!(clients[1].session_command(upgrade).await.unwrap(), upgraded);
    end_native_connection(
        &mut clients[1],
        &cid,
        "screen-target",
        "end-screen-target",
        None,
        "completed",
    )
    .await;
    wait_slots(&f, 3).await;
    assert_audio_reaches_other_participant(
        &mut clients,
        source_audio_handle,
        &[target_audio_handle],
        21800,
    )
    .await;
    drop(clients);
    f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_native_reliable_data_capability_cannot_grant_an_unknown_protocol_or_disturb_audio(
) {
    assert_eq!(
        connect_protocol::native_data::MAX_BODY_BYTES,
        rvoip_core::MAX_DATA_MESSAGE_BYTES
    );
    let f = Fixture::with_native_stream_scope("EdDSA", 12).await;
    ready_endpoint_with_capabilities(&f, vec!["audio".into(), "data".into()]).await;
    let source_config = party_with_capabilities(
        &f,
        &f.peer.identity_id,
        88,
        false,
        vec!["audio".into(), "data".into()],
    );
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(source_config.clone()).await.unwrap();
    let formats = json!({"audio":["g.711-mu"],"data":["reliable-ordered"]});
    let cid = session_with_peer(
        &f,
        &mut target,
        Some(&mut source),
        "native",
        "voice",
        formats.clone(),
        formats,
    )
    .await;
    let target_audio=negotiate_av(&mut target,&cid,"data-target-audio-offer","data-target-audio",json!([{"id":"data-monitor-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
    let source_audio=negotiate_av(&mut source,&cid,"data-source-audio-offer","data-source-audio",json!([{"id":"data-source-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
    wait_native_operation(&f, &f.client.credential, &cid, "data-target-audio-offer").await;
    wait_native_operation(
        &f,
        &source_config.credential,
        &cid,
        "data-source-audio-offer",
    )
    .await;
    stream_control(
        &mut target,
        &cid,
        "data-target-audio",
        "data-select-audio",
        1,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"data-source-audio"}]}),
    )
    .await;
    let source_handle = source_audio.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let target_handle = target_audio.original()["payload"]["substrate_setup"]["streams"][0]
        ["stream_local_id"]
        .as_u64()
        .unwrap() as u16;
    let mut clients = vec![source, target];
    assert_audio_reaches_other_participant(&mut clients, source_handle, &[target_handle], 23000)
        .await;
    clients[1]
        .session_command(Request {
            operation_id: "accepted-live-data-upgrade".into(),
            conversation_id: cid.clone(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(1),
            action: Action::Upgrade {
                media: vec!["data".into()],
            },
        })
        .await
        .unwrap();
    clients[0].send_value("connection.offer",json!({"substrate":"quic","capabilities":{"data_protocols":["not-an-installed-protocol"],"max_streams_per_connection":8,"identity_assurance_offered":"identified"},"streams_offered":[{"id":"application","kind":"data","direction":"sendonly","codec_preferences":["not-an-installed-protocol"]}]}),CommandScope {conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:Some("unknown-data-protocol".into()),operation_id:Some("unknown-data-protocol-offer".into()),expected_revision:Some(0)}).await.unwrap();
    let failed = clients[0].receive_control().await.unwrap();
    assert_eq!(failed.kind(), "operation.updated");
    assert_eq!(failed.original()["payload"]["state"], "failed");
    assert_eq!(clients[0].receive_control().await.unwrap().kind(), "ack");
    let credential = f
        .server
        .store
        .authenticate(&source_config.credential)
        .unwrap()
        .credential_id;
    let record = f
        .server
        .store
        .execute_operation_action(
            &credential,
            connect_protocol::transitions::OperationAction::Get {
                operation_id: "unknown-data-protocol-offer".into(),
            },
        )
        .unwrap();
    assert!(record.effects.is_empty());
    wait_slots(&f, 2).await;
    assert_audio_reaches_other_participant(&mut clients, source_handle, &[target_handle], 23200)
        .await;
    drop(clients);
    f.server.shutdown().await.unwrap();
}
