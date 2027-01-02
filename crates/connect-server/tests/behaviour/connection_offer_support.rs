//! Public-interface helpers for the `connection.offer` behaviour tests.
//!
//! Everything here goes through the signed canonical client, the canonical
//! HTTP client or the HTTP administration client. Nothing reads or names a
//! database table, and nothing installs a fault hook. Server setup reuses the
//! shared isolated listener fixture, which provisions identities, endpoints
//! and signing keys before the first command is sent.
use super::*;

pub(super) const SESSION: &str = "native-session";

/// The one codec programme these tests offer: PCMU, 8 kHz mono.
pub(super) fn capabilities() -> Value {
    json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}

pub(super) fn offer_payload(stream: &str) -> Value {
    json!({"substrate":"quic","capabilities":capabilities(),"streams_offered":[{"id":stream,"kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]})
}

pub(super) fn offer_scope(cid: &str, connection: &str, operation: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(0),
    }
}

/// Read the next control frame, skipping the asynchronous hints the server
/// may interleave on the reliable stream at any time (lifecycle notices and
/// journal reconciliation hints). Bounded by an absolute deadline.
pub(super) async fn next_control(client: &mut CanonicalClient) -> Envelope {
    next_control_or_update(client, None).await
}

async fn next_control_or_update(client: &mut CanonicalClient, watched: Option<&str>) -> Envelope {
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let frame = tokio::time::timeout_at(until, client.receive())
            .await
            .expect("control reply deadline")
            .expect("control stream");
        let hint = matches!(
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
                | "conversation.event"
        ) || (frame.kind() == "operation.updated"
            && frame.scope(rvoip_uctp::v2::Scope::Reply).is_none());
        if !hint
            || (frame.kind() == "operation.updated"
                && watched.is_some_and(|op| {
                    frame.original()["operation_id"] == op
                        && frame.original()["payload"]["operation_id"] == op
                }))
        {
            return frame;
        }
    }
}

/// The server's half of a native offer: its signed `connection.answer` and
/// the callback `connection.offer` carrying the allocated substrate setup.
pub(super) struct Pending {
    pub(super) request_id: String,
    pub(super) answer: Envelope,
    pub(super) callback: Envelope,
    pub(super) scope: CommandScope,
}

impl Pending {
    pub(super) fn handle(&self) -> u16 {
        u16::try_from(
            self.answer.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                .as_u64()
                .expect("allocated stream handle"),
        )
        .unwrap()
    }
}

pub(super) async fn send_offer(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    stream: &str,
) -> String {
    client
        .send_value(
            "connection.offer",
            offer_payload(stream),
            offer_scope(cid, connection, operation),
        )
        .await
        .unwrap()
}

pub(super) async fn begin_offer(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    stream: &str,
) -> Pending {
    let request_id = send_offer(client, cid, connection, operation, stream).await;
    let answer = next_control(client).await;
    assert_eq!(
        answer.kind(),
        "connection.answer",
        "{:?}",
        answer.original()
    );
    assert_eq!(answer.original()["in_reply_to"], request_id);
    let callback = next_control(client).await;
    assert_eq!(
        callback.kind(),
        "connection.offer",
        "{:?}",
        callback.original()
    );
    Pending {
        request_id,
        answer,
        callback,
        scope: offer_scope(cid, connection, operation),
    }
}

pub(super) fn callback_answer(callback: &Envelope) -> rvoip_uctp::v2::payloads::ConnectionAnswer {
    let p = &callback.original()["payload"];
    let streams = p["substrate_setup"]["streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})
        })
        .collect::<Vec<_>>();
    serde_json::from_value(json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":capabilities(),"streams_answered":streams,"substrate_setup":p["substrate_setup"]})).unwrap()
}

pub(super) async fn confirm(client: &mut CanonicalClient, pending: &Pending) {
    client
        .answer_connection_offer(
            &pending.callback,
            callback_answer(&pending.callback),
            &pending.scope,
        )
        .await
        .unwrap();
}

/// Offer, answer and confirm one native audio connection.
pub(super) async fn offer_connection(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    stream: &str,
) -> Pending {
    let pending = begin_offer(client, cid, connection, operation, stream).await;
    confirm(client, &pending).await;
    pending
}

pub(super) fn http_config(f: &Fixture, credential: &str) -> ApplicationClientConfig {
    let mut config = canonical_http_config(f);
    config.credential = credential.into();
    config
}

pub(super) async fn http(f: &Fixture, credential: &str) -> CanonicalHttpClient {
    CanonicalHttpClient::open(http_config(f, credential))
        .await
        .unwrap()
}

/// The operation's state as its submitter reads it over HTTP, or `None` when
/// the server will not show it to that caller.
pub(super) async fn operation_state(
    f: &Fixture,
    credential: &str,
    cid: &str,
    operation: &str,
) -> Option<OperationState> {
    let mut client = http(f, credential).await;
    client
        .operation_get(
            operation,
            CommandScope {
                conversation_id: Some(cid.into()),
                ..Default::default()
            },
        )
        .await
        .ok()
        .map(|record| record.state)
}

/// The operation's whole public record (state, result and problem), as its
/// submitter reads it over HTTP.
pub(super) async fn operation_record(
    f: &Fixture,
    credential: &str,
    cid: &str,
    operation: &str,
) -> Option<Value> {
    let mut client = http(f, credential).await;
    client
        .operation_get(
            operation,
            CommandScope {
                conversation_id: Some(cid.into()),
                ..Default::default()
            },
        )
        .await
        .ok()
        .map(|record| serde_json::to_value(record).unwrap())
}

// The Session and assistant fixtures also use this host-only entry point.
// Other participants supply their own signing key as well as the HTTP token.
pub(super) async fn wait_operation(
    f: &Fixture,
    credential: &str,
    cid: &str,
    operation: &str,
    expected: OperationState,
) {
    let mut actor = f.client.clone();
    actor.credential = credential.into();
    wait_signed_operation(f, &actor, cid, operation, expected).await;
}

async fn read_connections(
    f: &Fixture,
    credential: &str,
    cid: &str,
) -> connect_client::Result<BTreeMap<String, String>> {
    let mut client = http(f, credential).await;
    let mut result = BTreeMap::new();
    let mut query = rvoip_uctp::v2::payloads::ConversationGet {
        page: None,
        limit: None,
    };
    let mut seen = std::collections::HashSet::new();
    loop {
        let page = client.conversation_snapshot(cid, query.clone()).await?;
        for item in page
            .items
            .iter()
            .filter(|item| item["kind"] == "connection")
        {
            let id = item["data"]["connection_id"].as_str().unwrap();
            let state = item["data"]["state"].as_str().unwrap();
            assert!(
                result.insert(id.to_owned(), state.to_owned()).is_none(),
                "repeated connection {id} in one snapshot"
            );
        }
        if !page.has_more {
            return Ok(result);
        }
        let next = page.next_page.expect("missing continuation");
        assert!(seen.insert(next.clone()), "repeated snapshot continuation");
        query.page = Some(next);
    }
}

/// Connection ID to lifecycle state, from the public Conversation snapshot.
pub(super) async fn connections(
    f: &Fixture,
    credential: &str,
    cid: &str,
) -> BTreeMap<String, String> {
    read_connections(f, credential, cid).await.unwrap()
}

#[derive(Debug, Clone, Copy)]
enum Expected<'a> {
    Operation(&'a str, Option<OperationState>),
    Connection(&'a str, &'a str),
}

enum Observation {
    Operation(OperationState),
    Connection,
}

fn unavailable(error: &connect_client::ClientError) -> bool {
    matches!(error, connect_client::ClientError::Application(e) if matches!(e.code.as_str(), "storage-unavailable" | "authority-busy"))
}

impl Expected<'_> {
    fn addressed(self, wire: &Value) -> bool {
        let kind = wire["payload"]["kind"].as_str();
        match self {
            Self::Operation(id, _) => {
                wire["operation_id"] == id && kind == Some("operation_updated")
            }
            Self::Connection(id, state) => {
                wire["connid"] == id
                    && kind.and_then(|k| k.strip_prefix("connection_")) == Some(state)
            }
        }
    }

    async fn observed(self, f: &Fixture, credential: &str, cid: &str) -> Option<Observation> {
        let current = match self {
            Self::Operation(id, expected) => http(f, credential)
                .await
                .operation_get(
                    id,
                    CommandScope {
                        conversation_id: Some(cid.into()),
                        ..Default::default()
                    },
                )
                .await
                .map(|value| {
                    let found = match expected {
                        Some(target) => value.state == target,
                        None => matches!(
                            value.state,
                            OperationState::Cancelled
                                | OperationState::Failed
                                | OperationState::Completed
                                | OperationState::Interrupted
                                | OperationState::Unknown
                        ),
                    };
                    found.then_some(Observation::Operation(value.state))
                }),
            Self::Connection(id, state) => read_connections(f, credential, cid).await.map(|all| {
                (all.get(id).map(String::as_str) == Some(state)).then_some(Observation::Connection)
            }),
        };
        match current {
            Ok(found) => found,
            Err(error) if unavailable(&error) => None,
            Err(error) => panic!("could not observe {self:?} in {cid}: {error:?}"),
        }
    }

    // Join the live journal on an independent signed stream, then reread to
    // close the race between the initial read and enrollment. A hint never
    // satisfies an assertion. Only an authoritative read by this actor can.
    async fn wait(self, f: &Fixture, actor: &CanonicalClientConfig, cid: &str) -> Observation {
        let until = tokio::time::Instant::now() + Duration::from_secs(8);
        let credential = &actor.credential;
        let observe = async {
            if let Some(result) = self.observed(f, credential, cid).await {
                return result;
            }
            let mut config = actor.clone();
            config.timeout_ms = 30_000;
            let mut peer = CanonicalClient::open(config).await.unwrap();
            let query =
                serde_json::from_value(json!({"live":true,"lease_seconds":30,"limit":10})).unwrap();
            let source = match peer.subscribe_conversation(cid, query).await {
                Ok(batch) => {
                    assert_eq!(batch.ack().unwrap().details.as_ref().unwrap()["live"], true);
                    Some(batch.request_id)
                }
                Err(error) if unavailable(&error) => None,
                Err(error) => panic!("could not subscribe for {self:?}: {error:?}"),
            };
            loop {
                if let Some(result) = self.observed(f, credential, cid).await {
                    return result;
                }
                let Some(request) = source.as_deref() else {
                    return std::future::pending().await;
                };
                loop {
                    let frame = peer.receive().await.expect("signed journal observation");
                    let wire = frame.original();
                    if frame.kind() == "conversation.event"
                        && wire["cid"] == cid
                        && wire["in_reply_to"] == request
                        && self.addressed(wire)
                    {
                        break;
                    }
                }
            }
        };
        // A missing notification or temporary enrollment refusal permits one
        // final HTTP read at the absolute deadline. The signed stream drops
        // on timeout, so a partially received frame is never reused.
        match tokio::time::timeout_at(until, observe).await {
            Ok(value) => value,
            Err(_) => self
                .observed(f, credential, cid)
                .await
                .unwrap_or_else(|| panic!("missed {self:?} in {cid}")),
        }
    }
}

pub(super) async fn wait_signed_operation(
    f: &Fixture,
    actor: &CanonicalClientConfig,
    cid: &str,
    operation: &str,
    expected: OperationState,
) {
    Expected::Operation(operation, Some(expected))
        .wait(f, actor, cid)
        .await;
}

/// A cancellation decision can leave an uncertain target. Read the outcome
/// of the original offer separately before submitting a late confirmation.
pub(super) async fn cancellation_outcome(
    f: &Fixture,
    actor: &CanonicalClientConfig,
    cid: &str,
    operation: &str,
) -> Option<OperationState> {
    let Observation::Operation(outcome) = Expected::Operation(operation, None)
        .wait(f, actor, cid)
        .await
    else {
        unreachable!("an offer outcome requires an operation receipt")
    };
    Some(outcome)
}

pub(super) async fn wait_connection(
    f: &Fixture,
    actor: &CanonicalClientConfig,
    cid: &str,
    connection: &str,
    state: &str,
) {
    Expected::Connection(connection, state)
        .wait(f, actor, cid)
        .await;
}

/// Run a connection-scoped command to its terminal receipt, answering any
/// re-offer the server asks for on the same original operation.
pub(super) async fn run_control(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    revision: Option<u64>,
    kind: &str,
    input: Value,
) -> Value {
    control_exchange(
        client,
        cid,
        connection,
        operation,
        revision,
        kind,
        input,
        async || false,
    )
    .await
}

/// A measured exchange can supply its own notification boundary. Retain the
/// same command, re-offer handling and signed terminal assertions.
pub(super) async fn run_control_after(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    revision: Option<u64>,
    kind: &str,
    input: Value,
    mut before_status: impl std::ops::AsyncFnMut(),
) -> Value {
    control_exchange(
        client,
        cid,
        connection,
        operation,
        revision,
        kind,
        input,
        async || {
            before_status().await;
            true
        },
    )
    .await
}

async fn control_exchange(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    revision: Option<u64>,
    kind: &str,
    input: Value,
    mut external_wake: impl std::ops::AsyncFnMut() -> bool,
) -> Value {
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(connection.into()),
        operation_id: Some(operation.into()),
        expected_revision: revision,
    };
    let mut reply_to = client.send_value(kind, input, scope.clone()).await.unwrap();
    let mut last = None::<Value>;
    // The first signed operation.get arms the server reader before observing
    // status. Remember an exact update even if it races the correlated ACK.
    let mut armed = false;
    let mut notified = false;
    let mut waiting = false;
    loop {
        assert!(
            tokio::time::Instant::now() < until,
            "{kind} {operation} deadline"
        );
        let frame = tokio::time::timeout_at(until, next_control_or_update(client, Some(operation)))
            .await
            .expect("control deadline");
        match frame.kind() {
            "connection.offer" => {
                client
                    .answer_connection_offer(&frame, callback_answer(&frame), &scope)
                    .await
                    .unwrap();
            }
            "operation.updated" if frame.scope(rvoip_uctp::v2::Scope::Reply).is_none() => {
                notified = true;
            }
            "operation.updated" => {
                assert_eq!(frame.original()["in_reply_to"], reply_to);
                let payload = frame.original()["payload"].clone();
                assert_eq!(payload["operation_id"], operation);
                let state = payload["state"].as_str().unwrap().to_owned();
                assert!(
                    !matches!(state.as_str(), "failed" | "cancelled" | "interrupted"),
                    "{kind} {operation} ended {state}: {payload}"
                );
                last = Some(payload);
            }
            "ack" => {
                assert_eq!(frame.original()["in_reply_to"], reply_to);
                if let Some(done) = last
                    .take()
                    .filter(|payload| payload["state"] == "completed")
                {
                    return done;
                }
                waiting = true;
                if external_wake().await || !armed {
                    notified = true;
                }
            }
            _ => panic!(
                "unexpected reply to {kind} {operation} (awaiting {reply_to}): {:?}",
                frame.original()
            ),
        }
        if waiting && notified {
            waiting = false;
            notified = false;
            armed = true;
            reply_to = client
                .send_value(
                    "operation.get",
                    json!({"operation_id":operation}),
                    CommandScope {
                        operation_id: None,
                        expected_revision: None,
                        ..scope.clone()
                    },
                )
                .await
                .unwrap();
        }
    }
}

pub(super) async fn subscribe(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
    to_stream: &str,
) {
    run_control(
        client,
        cid,
        connection,
        operation,
        Some(1),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":to_stream}]}),
    )
    .await;
}

pub(super) async fn end_connection(
    client: &mut CanonicalClient,
    cid: &str,
    connection: &str,
    operation: &str,
) -> Value {
    run_control(
        client,
        cid,
        connection,
        operation,
        None,
        "connection.end",
        json!({"reason_code":1000,"reason":"finished"}),
    )
    .await
}

/// Two members of one voice Session: the host (`f.client`) and a guest
/// (the fixture's peer identity), plus optional extra members.
pub(super) struct Room {
    pub(super) f: Fixture,
    pub(super) cid: String,
    pub(super) host: CanonicalClient,
    pub(super) guest: CanonicalClient,
    pub(super) guest_config: CanonicalClientConfig,
    pub(super) extras: Vec<(CanonicalClient, CanonicalClientConfig, String)>,
    pub(super) participants: BTreeMap<String, String>,
}

pub(super) fn guest_scope() -> Scope {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "stream.subscribe".into(),
        "stream.unsubscribe".into(),
        "connection.end".into(),
        "operation.cancel".into(),
    ]);
    scope
}

pub(super) async fn create_identity(f: &Fixture, alias: &str) -> String {
    let mut admin = ApplicationClient::open(http_config(f, &f.admin))
        .await
        .unwrap();
    let ProvisioningOutcome::Identity { identity_id, .. } = admin
        .provision(ProvisioningCommand::Identity {
            operation_id: format!("offer-identity-{alias}"),
            alias: alias.into(),
            kind: IdentityKind::External,
            display_name: None,
        })
        .await
        .unwrap()
    else {
        panic!("identity outcome")
    };
    identity_id
}

/// Build the room. `guest` and every extra get the given scopes; the host
/// keeps the fixture's full native scope.
pub(super) async fn room(guest: Scope, extras: Vec<Scope>) -> Room {
    room_with_audio(guest, extras, &["g.711-mu"]).await
}

/// Session grants bound any future codec change. Connection offers and
/// answers continue to advertise only PCMU at physical installation.
pub(super) async fn room_with_audio(guest: Scope, extras: Vec<Scope>, audio: &[&str]) -> Room {
    room_with_offer(guest, extras, json!({"audio":audio})).await
}

/// The same room with the given Session capabilities in the invitation and
/// in every acceptance.
pub(super) async fn room_with_offer(guest: Scope, extras: Vec<Scope>, capabilities: Value) -> Room {
    let answers = vec![Some(capabilities.clone()); extras.len() + 1];
    room_with_answers(guest, extras, capabilities, answers, &["audio"]).await
}

/// Everybody's device has the given media. Each invited person accepts with
/// the capabilities of their own, or leaves the invitation open.
pub(super) async fn room_with_answers(
    guest: Scope,
    extras: Vec<Scope>,
    capabilities: Value,
    answers: Vec<Option<Value>>,
    media: &[&str],
) -> Room {
    let media = || {
        media
            .iter()
            .map(|kind| kind.to_string())
            .collect::<Vec<_>>()
    };
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    identities::ready_endpoint_with_capabilities(&f, media()).await;
    let guest_config = identities::party_with_scope(&f, &f.peer.identity_id, 91, media(), guest);
    let mut configs = vec![(guest_config, f.peer.identity_id.clone())];
    for (index, scope) in extras.into_iter().enumerate() {
        let identity = create_identity(&f, &format!("offer-extra-{index}")).await;
        let config = identities::party_with_scope(&f, &identity, 92 + index, media(), scope);
        configs.push((config, identity));
    }
    let mut host = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut peers = Vec::new();
    let mut members = Vec::new();
    for (config, identity) in configs {
        let client = CanonicalClient::open(config.clone()).await.unwrap();
        members.push(identity.clone());
        peers.push((client, config, identity));
    }
    let mut input = connect_client::conversations::CreateRequest::persistent(members.clone());
    input.tenant_id = Some("tnt_default".into());
    let created = host.create_conversation("offer-room", input).await.unwrap();
    let mut participants = BTreeMap::new();
    for p in &created.participants {
        participants.insert(p.identity_id.clone(), p.participant_id.clone());
    }
    let mut invited = members
        .iter()
        .map(|identity| participants[identity].clone())
        .collect::<Vec<_>>();
    invited.sort();
    // Keep the signed caller's envelope ID. A decision is a reply to that
    // request, even when an independent guest command makes the decision.
    const INVITE: &str = "offer-invite";
    let sent = host
        .request_value(
            "session.invite",
            json!({"to":invited,"medium":"voice","intent":"conference","capabilities_offer":capabilities}),
            CommandScope {
                operation_id: Some(INVITE.into()),
                conversation_id: Some(created.id.clone()),
                session_id: Some(SESSION.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    sent.ack().unwrap();
    assert_eq!(sent.frames.len(), 2);
    assert_eq!(sent.frames[0].original()["in_reply_to"], sent.request_id);
    let rvoip_uctp::v2::Payload::OperationUpdated(update) = sent.frames[0].payload() else {
        panic!("expected the signed invitation receipt");
    };
    assert_eq!(update.operation_id.as_str(), INVITE);
    assert_eq!(update.command_type.as_deref(), Some("session.invite"));
    assert_eq!(update.state, OperationState::Completed);
    assert!(update.problem.is_none());
    let connect_protocol::Outcome::SessionControl(receipt) =
        serde_json::from_value(update.result.clone().unwrap()).unwrap()
    else {
        panic!("expected the invitation's Session receipt");
    };
    assert_eq!(receipt.operation_id, INVITE);
    assert_eq!(receipt.action, "session.invite");
    assert_eq!(receipt.session.id, SESSION);
    assert_eq!(receipt.session.conversation_id, created.id);
    assert_eq!(receipt.session.topology_revision, 0);

    // All intended recipients are live before the invite. Receive each
    // directed frame on its own route before any acceptance can race it.
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(update.record_id.as_ref().unwrap().as_str().as_bytes());
    let invitation = format!("sinv_{}", hex::encode(&digest[..16]));
    for (client, _, identity) in &mut peers {
        let incoming = client.receive_session_invitation().await.unwrap();
        let wire = incoming.original();
        assert_eq!(wire["operation_id"], invitation);
        assert_eq!(wire["cid"], created.id);
        assert_eq!(wire["sid"], SESSION);
        assert!(wire.get("in_reply_to").is_none() && wire.get("connid").is_none());
        assert_eq!(wire["payload"]["from"], participants[&f.client.identity_id]);
        assert_eq!(
            wire["payload"]["to"],
            json!([participants[identity.as_str()]])
        );
        assert_eq!(wire["payload"]["medium"], "voice");
        assert_eq!(wire["payload"]["intent"], "conference");
        assert_eq!(wire["payload"]["capabilities_offer"], capabilities);
    }
    let mut accepted = 0;
    for (index, (client, _, identity)) in peers.iter_mut().enumerate() {
        let Some(answer) = &answers[index] else {
            continue;
        };
        client
            .session_command(Request {
                operation_id: if index == 0 {
                    "offer-accept-guest".into()
                } else {
                    format!("offer-accept-extra-{}", index - 1)
                },
                conversation_id: created.id.clone(),
                session_id: SESSION.into(),
                by_participant: None,
                expected_revision: Some(accepted),
                action: Action::Accept {
                    capabilities: answer.clone(),
                },
            })
            .await
            .unwrap();
        accepted += 1;
        let relay = host.receive().await.unwrap();
        let wire = relay.original();
        assert_eq!(relay.kind(), "session.accept");
        assert_eq!(wire["in_reply_to"], sent.request_id);
        assert_eq!(wire["operation_id"], INVITE);
        assert_eq!(wire["cid"], created.id);
        assert_eq!(wire["sid"], SESSION);
        assert!(wire.get("connid").is_none() && relay.expected_revision().is_none());
        assert_eq!(wire["payload"]["by"], participants[identity.as_str()]);
        assert_eq!(&wire["payload"]["capabilities_answer"], answer);
    }
    let (guest, guest_config, _) = peers.remove(0);
    Room {
        f,
        cid: created.id,
        host,
        guest,
        guest_config,
        extras: peers,
        participants,
    }
}

/// Host and guest each hold one ready audio connection and each subscribes
/// to the other's stream, so audio flows both ways through the mixer.
pub(super) struct Call {
    pub(super) host_handle: u16,
    pub(super) guest_handle: u16,
}

pub(super) async fn establish_call(r: &mut Room) -> Call {
    let host = offer_connection(&mut r.host, &r.cid, "host-conn", "host-offer", "host-voice").await;
    let guest = offer_connection(
        &mut r.guest,
        &r.cid,
        "guest-conn",
        "guest-offer",
        "guest-voice",
    )
    .await;
    wait_operation(
        &r.f,
        &r.f.client.credential,
        &r.cid,
        "host-offer",
        OperationState::Completed,
    )
    .await;
    wait_signed_operation(
        &r.f,
        &r.guest_config,
        &r.cid,
        "guest-offer",
        OperationState::Completed,
    )
    .await;
    subscribe(
        &mut r.host,
        &r.cid,
        "host-conn",
        "host-hears-guest",
        "guest-voice",
    )
    .await;
    subscribe(
        &mut r.guest,
        &r.cid,
        "guest-conn",
        "guest-hears-host",
        "host-voice",
    )
    .await;
    Call {
        host_handle: host.handle(),
        guest_handle: guest.handle(),
    }
}

pub(super) fn rtp(handle: u16, sequence: u32) -> Vec<u8> {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: handle,
        seq: sequence,
        rtp: RtpMediaPayload {
            payload: (0..160)
                .map(|n| if n % 16 < 8 { 0x80 } else { 0x00 })
                .collect::<Vec<u8>>()
                .into(),
            payload_type: 0,
            sequence_number: sequence as u16,
            timestamp: sequence.wrapping_mul(160),
            ssrc: 0x4736_0b02,
        },
    })
    .unwrap()
    .to_vec()
}

/// What the receiver heard while `during` ran.
#[derive(Debug)]
pub(super) struct Heard {
    /// Non-silent PCMU packets received.
    pub(super) packets: usize,
    /// Longest interval without a non-silent packet, from the first one heard
    /// until the end of the window (so a stop at the end counts as a gap).
    pub(super) max_gap: Duration,
    /// Non-silent packets heard after `during` finished.
    pub(super) after: usize,
}

/// Send 20 ms PCMU frames from `sender` while `during` runs, plus a settle
/// period after it, and measure what `receiver` hears. Neither media client
/// sends or reads control while this runs; `during` uses other clients.
pub(super) async fn with_audio<T>(
    sender: &CanonicalClient,
    sender_handle: u16,
    receiver: &mut CanonicalClient,
    sequence: u32,
    during: impl std::future::Future<Output = T>,
) -> (T, Heard) {
    use rvoip_uctp::substrate::unpack_rtp_datagram;
    let finished = std::cell::Cell::new(None::<tokio::time::Instant>);
    let settle = Duration::from_millis(1500);
    let warmup = Duration::from_millis(600);
    let start = tokio::time::Instant::now();
    let send = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
        let mut seq = sequence;
        loop {
            tick.tick().await;
            if finished
                .get()
                .is_some_and(|at| tokio::time::Instant::now() >= at + settle)
            {
                break;
            }
            sender
                .send_native_media_datagram(&rtp(sender_handle, seq))
                .unwrap();
            seq = seq.wrapping_add(1);
        }
    };
    let receive = async {
        let mut heard = Heard {
            packets: 0,
            max_gap: Duration::ZERO,
            after: 0,
        };
        let mut last = None::<tokio::time::Instant>;
        loop {
            let now = tokio::time::Instant::now();
            if finished.get().is_some_and(|at| now >= at + settle) {
                if let Some(last) = last {
                    heard.max_gap = heard.max_gap.max(now - last);
                }
                return heard;
            }
            let Ok(bytes) = tokio::time::timeout(
                Duration::from_millis(40),
                receiver.receive_native_media_datagram(),
            )
            .await
            else {
                continue;
            };
            let bytes = bytes.unwrap();
            let Ok(packet) = unpack_rtp_datagram(&bytes) else {
                continue;
            };
            if packet.rtp.payload_type != 0
                || packet.rtp.payload.iter().all(|v| *v == 0xff || *v == 0x7f)
            {
                continue;
            }
            let now = tokio::time::Instant::now();
            // Ignore the mixer's start-up before the first measured frame.
            if now < start + warmup && last.is_none() {
                last = Some(now);
                heard.packets += 1;
                continue;
            }
            if let Some(last) = last {
                heard.max_gap = heard.max_gap.max(now - last);
            }
            last = Some(now);
            heard.packets += 1;
            if finished.get().is_some() {
                heard.after += 1;
            }
        }
    };
    let work = async {
        // Let audio flow before the signaling under test starts.
        tokio::time::sleep(warmup).await;
        let value = during.await;
        finished.set(Some(tokio::time::Instant::now()));
        value
    };
    let ((), heard, value) = tokio::join!(send, receive, work);
    (value, heard)
}

/// Audio heard on an otherwise idle call: the reference for continuity.
pub(super) async fn baseline(
    sender: &CanonicalClient,
    sender_handle: u16,
    receiver: &mut CanonicalClient,
    sequence: u32,
) -> Heard {
    with_audio(sender, sender_handle, receiver, sequence, async {
        tokio::time::sleep(Duration::from_millis(1000)).await
    })
    .await
    .1
}

/// Signaling must never block or disturb established media. The gap allowed
/// is a fixed bound on top of the idle call's own worst gap on this machine.
pub(super) fn assert_continuous(what: &str, idle: &Heard, during: &Heard) {
    eprintln!("{what}: idle {idle:?}, during {during:?}");
    assert!(
        idle.packets > 20,
        "{what}: idle call carried no audio: {idle:?}"
    );
    assert!(
        during.packets > 20,
        "{what}: no audio during signaling: {during:?}"
    );
    assert!(
        during.after > 10,
        "{what}: audio stopped after signaling: {during:?}"
    );
    let allowed = idle.max_gap + Duration::from_millis(120);
    assert!(
        during.max_gap <= allowed,
        "{what}: established audio gap {:?} exceeds idle {:?} + 120 ms",
        during.max_gap,
        idle.max_gap
    );
}
