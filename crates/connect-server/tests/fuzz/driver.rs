//! Executes a `connect_fuzz::Case` against the shared isolated listener
//! fixture and reports observations. Everything goes through the public
//! clients; credentials are issued and revoked through the fixture's Store
//! handle exactly as the behaviour tests do.
use super::*;
use connect_fuzz::case::{
    data_stream_name, stream_name, ADMIT, CONNECT, DATA, DROP, FILL, INBOX, KILL, MOVE, PREPARE,
    REVOKE, TALK,
};
use connect_fuzz::oracle::{matching_receipt, terminal};
use connect_fuzz::{Case, Finding, Observation, Outcome, Rev, Rules, Snapshot, Step, Transport};
use tokio::sync::Mutex;

#[path = "capacity.rs"]
mod capacity;
#[path = "data.rs"]
mod data;
#[path = "wake.rs"]
mod wake;
use data::{inbox, note};

const STEP_DEADLINE: Duration = Duration::from_secs(15);
const QUIET_DEADLINE: Duration = Duration::from_secs(20);
const MOVEMENTS: [&str; 4] = [
    "session.consult",
    "session.consult.return",
    "session.handoff",
    "connection.replace",
];

pub(super) struct Run {
    pub(super) observations: Vec<Observation>,
    /// Findings only the driver can make (setup or shutdown did not finish).
    pub(super) findings: Vec<Finding>,
}

/// The protocol's own table of refusal codes.
pub(super) fn rules() -> Rules {
    let mut codes = BTreeMap::new();
    for (name, status, category, _) in connect_protocol::canonical_http::PROBLEMS {
        codes.insert((*name).to_owned(), (*status, (*category).to_owned()));
    }
    Rules {
        codes,
        // The driver gets a consultation and a handoff admitted on a started
        // call. A device move and a return still need more of their protocol
        // than it speaks, so a denial of those proves nothing yet.
        admissible_movements: vec!["session.consult".into(), "session.handoff".into()],
    }
}

fn full_scope(movements: bool) -> Scope {
    let mut scope = guest_scope();
    scope
        .operations
        .extend(["connection.update", "dtmf.send"].map(str::to_owned));
    if movements {
        scope.operations.extend(MOVEMENTS.map(str::to_owned));
    }
    scope
}

struct Member {
    identity: String,
    participant: String,
    /// The device the actor speaks through now (another one after a move).
    config: std::sync::Mutex<CanonicalClientConfig>,
    /// A second device of the same person, not yet used: config and endpoint.
    spare: std::sync::Mutex<Option<(CanonicalClientConfig, String)>>,
    /// Verified message frames, retained to check their binding and content.
    inbox: std::sync::Mutex<Vec<data::Delivery>>,
    signed_scope: Scope,
    http_token: String,
    http_scope: Scope,
    signed: Mutex<Option<CanonicalClient>>,
    /// Added with the role "consultant"; in the Session only after `@admit`.
    consultant: bool,
}

struct World {
    /// Keeps the installation's directory for the length of the case.
    temp: tempfile::TempDir,
    config: CanonicalServerConfig,
    admin: String,
    http_address: std::net::SocketAddr,
    /// The server inside this test process; `None` while a `connect serve`
    /// child runs the installation (cases with a kill, until the kill).
    server: Option<RunningCanonicalServer>,
    child: Option<tokio::process::Child>,
    cid: String,
    members: Vec<Member>,
    records: std::sync::Mutex<BTreeMap<String, String>>,
    stream_revisions: std::sync::Mutex<BTreeMap<String, u64>>,
    /// Connection -> (actor, the handle its audio stream was given).
    handles: std::sync::Mutex<BTreeMap<String, (usize, u16)>>,
    /// Handoff preparations whose offer completed. The host's snapshot does
    /// not list them while they wait.
    prepared: std::sync::Mutex<std::collections::BTreeSet<String>>,
    /// The case's name of a moved connection -> the name the server gave it.
    moved: std::sync::Mutex<BTreeMap<String, String>>,
    /// A data case: every device offers a data stream beside its voice.
    data: bool,
    data_findings: std::sync::Mutex<Vec<Finding>>,
    /// Somebody left or was revoked: who must be ready is no longer known.
    disturbed: std::sync::atomic::AtomicBool,
}

impl World {
    fn http(&self, credential: &str) -> connect_client::application::ApplicationClientConfig {
        connect_client::application::ApplicationClientConfig {
            endpoint: self.http_address,
            credential: credential.into(),
            expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
            timeout_ms: 10_000,
        }
    }
    fn log(&self) -> String {
        let text =
            std::fs::read_to_string(self.temp.path().join("fuzz-server.log")).unwrap_or_default();
        let tail: Vec<&str> = text.lines().rev().take(12).collect();
        tail.into_iter().rev().collect::<Vec<_>>().join(" | ")
    }
}

/// The installation as its own `connect serve` process, so it can be killed.
async fn serve(
    temp: &Path,
    config: &CanonicalServerConfig,
) -> Result<tokio::process::Child, String> {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let path = temp.join("fuzz-server.toml");
    let log = temp.join("fuzz-server.log");
    std::fs::write(&path, toml::to_string(config).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"))
        .args(["serve", "--config"])
        .arg(&path)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::fs::File::create(&log).map_err(|e| e.to_string())?)
        .spawn()
        .map_err(|e| e.to_string())?;
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready = tokio::time::timeout(Duration::from_secs(60), async {
        while let Ok(Some(line)) = lines.next_line().await {
            if line.starts_with("http_json=") {
                return true;
            }
        }
        false
    })
    .await;
    if !matches!(ready, Ok(true)) {
        return Err(format!(
            "the server process did not become ready: {ready:?}"
        ));
    }
    // Keep draining, so the process can never block on this pipe.
    tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
    Ok(child)
}

fn permits(scope: &Scope, kind: &str) -> bool {
    // A credential names the right to send a message "send".
    let kind = if kind == "message.send" { "send" } else { kind };
    scope.operations.iter().any(|op| op == "*" || op == kind)
}

fn client_error(error: ClientError) -> Outcome {
    match error {
        ClientError::Application(error) => Outcome::Refused { code: error.code },
        ClientError::Authentication => Outcome::Refused {
            code: "unauthorized".into(),
        },
        ClientError::Timeout => Outcome::Timeout,
        ClientError::Protocol | ClientError::Configuration => Outcome::NotSent {
            why: error.to_string(),
        },
        ClientError::SessionEnd(update) => {
            reply(&serde_json::to_value(&*update).unwrap_or_default())
        }
        other => Outcome::Lost {
            why: other.to_string(),
        },
    }
}

fn reply(payload: &Value) -> Outcome {
    Outcome::Reply {
        state: payload["state"].as_str().unwrap_or("none").to_owned(),
        record: payload["record_id"].as_str().map(str::to_owned),
        problem: payload
            .get("problem")
            .filter(|problem| !problem.is_null())
            .map(|problem| problem["reason"].as_str().unwrap_or("problem").to_owned()),
    }
}

fn refusal(payload: &Value) -> Outcome {
    let problem = connect_protocol::canonical_http::Problem {
        code: u16::try_from(payload["code"].as_u64().unwrap_or(0)).unwrap_or(0),
        category: payload["category"].as_str().unwrap_or_default().to_owned(),
        reason: payload["reason"].as_str().unwrap_or_default().to_owned(),
    };
    Outcome::Refused {
        code: problem.server_code().map(str::to_owned).unwrap_or_else(|| {
            format!(
                "unknown:{}/{}/{}",
                problem.code, problem.category, problem.reason
            )
        }),
    }
}

fn batch_outcome(frames: &[Envelope], operation: Option<&str>) -> Outcome {
    if let Some(error) = frames.iter().find(|frame| frame.kind() == "error") {
        return refusal(&error.original()["payload"]);
    }
    let update = frames.iter().rev().find(|frame| {
        frame.kind() == "operation.updated"
            && operation.is_none_or(|id| frame.original()["payload"]["operation_id"] == id)
    });
    match update {
        Some(update) => reply(&update.original()["payload"]),
        None => Outcome::Reply {
            state: "acked".into(),
            record: None,
            problem: None,
        },
    }
}

fn resolve(world: &World, value: &Value) -> Value {
    match value {
        Value::String(text) => {
            if let Some(actor) = text
                .strip_prefix("$p")
                .and_then(|n| n.parse::<usize>().ok())
            {
                return json!(world
                    .members
                    .get(actor)
                    .map(|member| member.participant.clone())
                    .unwrap_or_else(|| "par_nobody".into()));
            }
            if let Some(real) = world.moved.lock().unwrap().get(text) {
                return json!(real);
            }
            if let Some(operation) = text.strip_prefix("$record:") {
                return json!(world
                    .records
                    .lock()
                    .unwrap()
                    .get(operation)
                    .cloned()
                    .unwrap_or_else(|| "rec_unknown".into()));
            }
            value.clone()
        }
        Value::Array(items) => {
            Value::Array(items.iter().map(|item| resolve(world, item)).collect())
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, item)| (key.clone(), resolve(world, item)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The public snapshot as the host reads it, and the Session's revision.
async fn snapshot(world: &World) -> Option<(Snapshot, u64)> {
    let host = &world.members[0];
    let mut client = CanonicalHttpClient::open(world.http(&host.http_token))
        .await
        .ok()?;
    // The room may hold more than one page (a filled journal does).
    let mut items = Vec::new();
    let mut next = None::<String>;
    for _ in 0..64 {
        let query = match &next {
            Some(page) => json!({"page": page}),
            None => json!({}),
        };
        let page = tokio::time::timeout(
            Duration::from_secs(10),
            client.conversation_snapshot(&world.cid, serde_json::from_value(query).ok()?),
        )
        .await
        .ok()?
        .ok()?;
        items.extend(page.items);
        match (page.has_more, page.next_page) {
            (true, Some(page)) => next = Some(page),
            _ => break,
        }
    }
    let mut seen = Snapshot::default();
    let mut revision = 0;
    let mut public = None;
    for item in &items {
        match item["kind"].as_str() {
            Some("session") if item["data"]["id"] == SESSION => {
                public = item["data"]["state"].as_str().map(str::to_owned);
                revision = item["data"]["topology_revision"].as_u64().unwrap_or(0);
            }
            Some("connection") => {
                if let (Some(id), Some(state)) = (
                    item["data"]["connection_id"].as_str(),
                    item["data"]["state"].as_str(),
                ) {
                    let moved = world.moved.lock().unwrap();
                    let name = moved
                        .iter()
                        .find(|(_, real)| real.as_str() == id)
                        .map(|(alias, _)| alias.clone())
                        .unwrap_or_else(|| id.to_owned());
                    // A completed move and its resource preparations can change
                    // the stream revision on either side. Reuse this snapshot.
                    if world.data {
                        if let Some(rev) = item["data"]["stream_revision"].as_u64() {
                            world
                                .stream_revisions
                                .lock()
                                .unwrap()
                                .insert(id.into(), rev);
                        }
                    }
                    seen.connections.insert(name, state.to_owned());
                }
            }
            _ => {}
        }
    }
    for name in world.prepared.lock().unwrap().iter() {
        seen.connections
            .entry(name.clone())
            .or_insert_with(|| "prepared".into());
    }
    // The public state is "accepted" until audio flows both ways for
    // everybody, then "active". "active" is claimed for the chart only while
    // every member of the room proper still has a ready connection: a member
    // who dropped puts the Session into its reconnect grace, which the
    // snapshot does not show. Nothing is claimed after somebody left or was
    // revoked while the call had not started.
    let of = |actor: usize| {
        let prefix = format!("a{actor}-");
        seen.connections
            .iter()
            .filter(move |(name, _)| name.starts_with(&prefix))
    };
    let all_ready = world
        .members
        .iter()
        .enumerate()
        .filter(|(_, member)| !member.consultant)
        .all(|(actor, _)| of(actor).any(|(_, state)| state == "ready"));
    let _ = of;
    let disturbed = world.disturbed.load(std::sync::atomic::Ordering::Relaxed);
    seen.session = match public.as_deref() {
        Some("ended") => Some("ended".into()),
        Some("active") if all_ready => Some("active".into()),
        Some("accepted" | "ready") if !disturbed => Some("negotiating".into()),
        _ => None,
    };
    Some((seen, revision))
}

/// A plain read by the host: does the server still answer at all?
async fn alive(world: &World) -> bool {
    let host = &world.members[0];
    let read = async {
        let mut client = CanonicalHttpClient::open(world.http(&host.http_token)).await?;
        client
            .conversation_snapshot(&world.cid, serde_json::from_value(json!({})).unwrap())
            .await
    };
    match tokio::time::timeout(Duration::from_secs(10), read).await {
        Ok(Ok(_)) | Ok(Err(ClientError::Application(_))) => true,
        Ok(Err(_)) | Err(_) => false,
    }
}

fn scope_for(world: &World, step: &Step, topology: u64) -> CommandScope {
    let connection_scoped = matches!(
        step.kind.as_str(),
        "stream.subscribe" | "stream.unsubscribe" | "connection.update"
    );
    let current = if connection_scoped {
        step.connection
            .as_ref()
            .and_then(|name| world.stream_revisions.lock().unwrap().get(name).copied())
            .unwrap_or(1)
    } else {
        topology
    };
    let expected_revision = match step.revision {
        Rev::None => None,
        Rev::Current => Some(current),
        Rev::Stale if current > 0 => Some(current - 1),
        Rev::Stale | Rev::Future => Some(current + 5),
    };
    CommandScope {
        conversation_id: Some(world.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: step.connection.clone(),
        operation_id: step.operation.clone(),
        expected_revision,
    }
}

async fn signed_client<'a>(
    member: &Member,
    slot: &'a mut Option<CanonicalClient>,
) -> Result<&'a mut CanonicalClient, Outcome> {
    if slot.is_none() {
        let opened = tokio::time::timeout(
            STEP_DEADLINE,
            CanonicalClient::open(member.config.lock().unwrap().clone()),
        )
        .await;
        match opened {
            Ok(Ok(client)) => *slot = Some(client),
            Ok(Err(error)) => return Err(client_error(error)),
            Err(_) => return Err(Outcome::Timeout),
        }
    }
    Ok(slot.as_mut().unwrap())
}

fn retire(slot: &mut Option<CanonicalClient>) {
    if let Some(client) = slot.take() {
        client.close();
    }
}

/// Offer, answer and confirm one audio connection, tolerating every refusal.
/// What a device of this case can do: PCMU, and JSON data in a data case.
fn device_capabilities(world: &World) -> Value {
    let mut can = capabilities();
    if world.data {
        can["data_protocols"] = json!(["json"]);
    }
    can
}

/// A device's offer for the connection `name`: its voice, and in a data case
/// a data stream it writes and reads.
fn device_offer(world: &World, name: &str) -> Value {
    let mut offer = offer_payload(&stream_name(name));
    if world.data {
        offer["capabilities"] = device_capabilities(world);
        offer["streams_offered"]
            .as_array_mut()
            .unwrap()
            .push(json!({
            "id": data_stream_name(name), "kind": "data", "direction": "sendrecv",
            "codec_preferences": ["json"]}));
    }
    offer
}

fn device_answer(world: &World, callback: &Envelope) -> rvoip_uctp::v2::payloads::ConnectionAnswer {
    if !world.data {
        return callback_answer(callback);
    }
    let p = &callback.original()["payload"];
    let streams = p["substrate_setup"]["streams"]
        .as_array()
        .map(|all| {
            all.iter()
                .map(|s| {
                    let direction = match s["direction"].as_str() {
                        Some("sendonly") => "recvonly",
                        Some("recvonly") => "sendonly",
                        _ => "sendrecv",
                    };
                    json!({"id": s["strm_id"], "kind": s["kind"], "direction": direction, "codec": s["codec"]})
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    serde_json::from_value(
        json!({"by_participant": p["by_participant"], "substrate": "quic",
        "capabilities": device_capabilities(world), "streams_answered": streams,
        "substrate_setup": p["substrate_setup"]}),
    )
    .unwrap()
}

/// The actor sends chat messages until the installation says that its
/// journal has no room for another one.
async fn fill(world: &World, member: &Member) -> Outcome {
    for n in 0..1500 {
        let name = format!("fuzz-fill-{n}");
        let work = async {
            let mut client = CanonicalHttpClient::open(world.http(&member.http_token)).await?;
            let mut draft = connect_client::MessageDraft::text_all(&name);
            draft.msg_id = Some(name.clone());
            client
                .send_message(&format!("send-{name}"), &world.cid, &name, draft)
                .await
        };
        match tokio::time::timeout(STEP_DEADLINE, work).await {
            Ok(Ok(_)) => {}
            Ok(Err(ClientError::Application(error))) if error.code == "capacity-exceeded" => {
                if std::env::var_os("CONNECT_FUZZ_TRACE").is_some() {
                    eprintln!("fuzz journal full after {n} messages");
                }
                return Outcome::Done;
            }
            Ok(Err(error)) => return client_error(error),
            Err(_) => return Outcome::Timeout,
        }
    }
    Outcome::NotSent {
        why: "the journal limit was never reached".into(),
    }
}

/// Close the installation and open it again with a small journal limit. The
/// room and its accepted invitation are in the journal; nobody is connected.
async fn limit_the_journal(world: &mut World, limit: u64) -> Result<(), String> {
    for member in &world.members {
        retire(&mut *member.signed.lock().await);
    }
    let server = world.server.take().ok_or("no server to restart")?;
    world.config.bind = server.address;
    world.config.http_bind = Some(world.http_address);
    world.config.limits.journal_events = limit as _;
    server.shutdown().await.map_err(|e| format!("{e:?}"))?;
    let started = tokio::time::timeout(
        Duration::from_secs(90),
        RunningCanonicalServer::start(world.config.clone()),
    )
    .await;
    match started {
        Ok(Ok(server)) => {
            world.server = Some(server);
            Ok(())
        }
        Ok(Err(error)) => Err(format!(
            "no start with a journal limit of {limit}: {error:?}"
        )),
        Err(_) => Err(format!(
            "no start within 90 s with a journal limit of {limit}"
        )),
    }
}

/// The host adds data to the Session's media.
async fn upgrade(world: &World, member: &Member, step: &Step, topology: u64) -> Outcome {
    let command = Request {
        operation_id: step.operation.clone().unwrap_or_else(|| "data".into()),
        conversation_id: world.cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(topology),
        action: Action::Upgrade {
            media: vec!["data".into()],
        },
    };
    let mut slot = member.signed.lock().await;
    let client = match signed_client(member, &mut slot).await {
        Ok(client) => client,
        Err(outcome) => return outcome,
    };
    match tokio::time::timeout(STEP_DEADLINE, client.session_command(command)).await {
        Ok(Ok(_)) => Outcome::Done,
        Ok(Err(error)) => {
            if !matches!(error, ClientError::Application(_)) {
                retire(&mut slot);
            }
            client_error(error)
        }
        Err(_) => {
            retire(&mut slot);
            Outcome::Timeout
        }
    }
}

async fn connect(world: &World, member: &Member, step: &Step) -> Outcome {
    let (Some(connection), Some(operation)) = (&step.connection, &step.operation) else {
        return Outcome::NotSent {
            why: "connect needs names".into(),
        };
    };
    let mut slot = member.signed.lock().await;
    let client = match signed_client(member, &mut slot).await {
        Ok(client) => client,
        Err(outcome) => return outcome,
    };
    let scope = offer_scope(&world.cid, connection, operation);
    let mut offer = device_offer(world, connection);
    if step.kind == PREPARE {
        offer["handoff_preparation"] = json!({"profile": "connect-handoff-preparation-v1"});
    }
    let request = match client
        .send_value("connection.offer", offer, scope.clone())
        .await
    {
        Ok(id) => id,
        Err(error) => {
            retire(&mut slot);
            return client_error(error);
        }
    };
    let until = tokio::time::Instant::now() + STEP_DEADLINE;
    let mut last = None;
    loop {
        let frame = match tokio::time::timeout_at(until, client.receive()).await {
            Ok(Ok(frame)) => frame,
            Ok(Err(error)) => {
                retire(&mut slot);
                return client_error(error);
            }
            Err(_) => {
                // A cancelled receive retires this physical peer.
                retire(&mut slot);
                return last.unwrap_or(Outcome::Timeout);
            }
        };
        note(member, &frame);
        let wire = frame.original();
        let ours = wire["in_reply_to"] == request.as_str();
        match frame.kind() {
            "connection.answer" if ours => {
                let handle = wire["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                    .as_u64()
                    .and_then(|handle| u16::try_from(handle).ok());
                if let Some(handle) = handle {
                    let actor = world
                        .members
                        .iter()
                        .position(|other| std::ptr::eq(other, member))
                        .unwrap_or(0);
                    world
                        .handles
                        .lock()
                        .unwrap()
                        .insert(connection.clone(), (actor, handle));
                }
            }
            "connection.offer" if wire["connid"] == connection.as_str() => {
                let answered = client
                    .answer_connection_offer(&frame, device_answer(world, &frame), &scope)
                    .await;
                if let Err(error) = answered {
                    retire(&mut slot);
                    return client_error(error);
                }
                world
                    .stream_revisions
                    .lock()
                    .unwrap()
                    .insert(connection.clone(), 1);
                drop(slot);
                return offered(world, member, operation).await;
            }
            "error" if ours => return refusal(&wire["payload"]),
            "operation.updated" if ours => {
                let seen = reply(&wire["payload"]);
                if matches!(&seen, Outcome::Reply { state, .. } if matches!(state.as_str(), "failed" | "cancelled" | "interrupted" | "completed" | "unknown"))
                {
                    return seen;
                }
                last = Some(seen);
            }
            "ack" if ours => {
                if let Some(seen) = last.take() {
                    return seen;
                }
            }
            _ => {}
        }
    }
}

/// The offer's own record once the server has finished installing it.
async fn offered(world: &World, member: &Member, operation: &str) -> Outcome {
    match wake::observe(
        world,
        member,
        operation,
        None,
        wake::Phase::Finish,
        Duration::from_secs(10),
    )
    .await
    {
        Ok(status) => reply(&status),
        Err(outcome) => outcome,
    }
}

/// A connection-scoped command over the signed peer, seen through: the
/// server may ask the device for new media parameters before it finishes,
/// and the device answers as a real one does.
async fn control(
    world: &World,
    member: &Member,
    step: &Step,
    payload: Value,
    scope: CommandScope,
) -> Outcome {
    let (Some(connection), Some(operation)) = (&step.connection, &step.operation) else {
        return Outcome::NotSent {
            why: "a connection command needs names".into(),
        };
    };
    let mut slot = member.signed.lock().await;
    let client = match signed_client(member, &mut slot).await {
        Ok(client) => client,
        Err(outcome) => return outcome,
    };
    let request = match client.send_value(&step.kind, payload, scope.clone()).await {
        Ok(id) => id,
        Err(error) => {
            if !matches!(error, ClientError::Application(_) | ClientError::Protocol) {
                retire(&mut slot);
            }
            return client_error(error);
        }
    };
    let until = tokio::time::Instant::now() + STEP_DEADLINE;
    let mut last = None;
    let mut acked = false;
    loop {
        let terminal = matches!(&last, Some(Outcome::Reply { state, .. }) if !matches!(state.as_str(), "accepted" | "preparing" | "ready" | "committing"));
        if acked && (terminal || last.is_none()) {
            return last.unwrap_or(Outcome::Reply {
                state: "acked".into(),
                record: None,
                problem: None,
            });
        }
        let frame = match tokio::time::timeout_at(until, client.receive()).await {
            Ok(Ok(frame)) => frame,
            Ok(Err(error)) => {
                retire(&mut slot);
                return client_error(error);
            }
            Err(_) => {
                retire(&mut slot);
                return last.unwrap_or(Outcome::Timeout);
            }
        };
        note(member, &frame);
        let wire = frame.original();
        let ours = wire["in_reply_to"] == request.as_str();
        match frame.kind() {
            "connection.offer" if wire["connid"] == connection.as_str() => {
                let answered = client
                    .answer_connection_offer(&frame, device_answer(world, &frame), &scope)
                    .await;
                if let Err(error) = answered {
                    retire(&mut slot);
                    return client_error(error);
                }
            }
            "error" if ours => return refusal(&wire["payload"]),
            "operation.updated" if wire["payload"]["operation_id"] == operation.as_str() => {
                if let Some(revision) = wire["payload"]["result"]["stream_revision"].as_u64() {
                    world
                        .stream_revisions
                        .lock()
                        .unwrap()
                        .insert(connection.clone(), revision);
                }
                last = Some(reply(&wire["payload"]));
            }
            "ack" if ours => acked = true,
            _ => {}
        }
    }
}

fn audio(handle: u16, sequence: u32, ssrc: u32) -> Vec<u8> {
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
            ssrc,
        },
    })
    .map(|bytes| bytes.to_vec())
    .unwrap_or_default()
}

fn audible(bytes: &[u8]) -> bool {
    rvoip_uctp::substrate::unpack_rtp_datagram(bytes).is_ok_and(|packet| {
        packet.rtp.payload_type == 0 && !packet.rtp.payload.iter().all(|v| *v == 0xff || *v == 0x7f)
    })
}

/// The speakers send audible audio on every ready connection of theirs while
/// every actor with an open peer listens. Who heard at least a fifth of a
/// second of it?
async fn talk(world: &World, step: &Step, pre: Option<&Snapshot>) -> Outcome {
    let speakers: Vec<usize> = step.payload["speakers"]
        .as_array()
        .map(|all| {
            all.iter()
                .filter_map(|n| n.as_u64().map(|n| n as usize))
                .collect()
        })
        .unwrap_or_default();
    let length = Duration::from_millis(step.payload["ms"].as_u64().unwrap_or(700).min(10_000));
    let ready = |name: &str| {
        // A prepared connection is not "ready" in the call, yet its device
        // sends: that is how it proves its audio before a handoff.
        // (The host's snapshot does not list it at all while it waits.)
        pre.is_some_and(|seen| {
            seen.connections.get(name).is_none_or(|state| {
                !matches!(state.as_str(), "retired" | "ended" | "failed" | "closed")
            })
        })
    };
    if std::env::var_os("CONNECT_FUZZ_TRACE").is_some() {
        eprintln!("fuzz talk sees {:?}", pre.map(|seen| &seen.connections));
    }
    let sending: Vec<(usize, u16)> = world
        .handles
        .lock()
        .unwrap()
        .iter()
        .filter(|(name, (actor, _))| speakers.contains(actor) && ready(name))
        .map(|(_, entry)| *entry)
        .collect();
    let mut slots = Vec::new();
    for member in &world.members {
        slots.push(member.signed.lock().await);
    }
    let mut readers = Vec::new();
    for (actor, slot) in slots.iter().enumerate() {
        if let Some(reader) = slot.as_ref().and_then(|c| c.claim_native_datagrams().ok()) {
            readers.push((actor, reader));
        }
    }
    let until = tokio::time::Instant::now() + length;
    let send = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut sequence = 1u32;
        while tokio::time::Instant::now() < until {
            tick.tick().await;
            for (actor, handle) in &sending {
                if let Some(client) = slots[*actor].as_ref() {
                    let packet = audio(*handle, sequence, 0x4736_0b00 + *actor as u32);
                    let _ = client.send_native_media_datagram(&packet);
                }
            }
            sequence = sequence.wrapping_add(1);
        }
    };
    let listen = futures_util::future::join_all(readers.iter_mut().map(|(actor, reader)| {
        let actor = *actor;
        async move {
            let mut heard = 0usize;
            while let Ok(Ok(bytes)) = tokio::time::timeout_at(until, reader.receive()).await {
                heard += usize::from(audible(&bytes));
            }
            (actor, heard)
        }
    }));
    let ((), counts) = futures_util::future::join(send, listen).await;
    let mut sent: Vec<usize> = sending.iter().map(|entry| entry.0).collect();
    sent.dedup();
    Outcome::Heard {
        listening: counts.iter().map(|(actor, _)| *actor).collect(),
        listeners: counts
            .into_iter()
            .filter(|(_, heard)| *heard >= 10)
            .map(|(actor, _)| actor)
            .collect(),
        sent,
    }
}

/// The operation's record as its submitter reads it over HTTP.
async fn record(
    world: &World,
    member: &Member,
    operation: &str,
    connection: &str,
    original: &str,
) -> Option<Value> {
    let read = async {
        let mut client = CanonicalHttpClient::open(world.http(&member.http_token)).await?;
        client
            .request_value(
                "operation.get",
                json!({"operation_id": operation}),
                CommandScope {
                    conversation_id: Some(world.cid.clone()),
                    session_id: None,
                    connection_id: Some(connection.to_owned()),
                    operation_id: None,
                    expected_revision: None,
                },
            )
            .await
    };
    let batch = tokio::time::timeout(Duration::from_secs(10), read)
        .await
        .ok()?
        .ok()?;
    batch.ack().ok()?;
    let mut updates = batch
        .frames
        .iter()
        .filter(|frame| frame.kind() == "operation.updated");
    let payload = &updates.next()?.original()["payload"];
    (updates.next().is_none()
        && payload["operation_id"] == operation
        && payload["record_id"] == original)
        .then(|| payload.clone())
}

/// A device move, as the device move tests drive one: the command, then the
/// new device allocates, starts media with the offer it allocated with,
/// answers the server's parameters, proves that isolated audio reaches it and
/// confirms. On completion the actor goes on with the new device.
async fn relocate(world: &World, member: &Member, step: &Step, topology: u64) -> Outcome {
    use connect_protocol::transitions::{TransitionCommand, TransitionIntent};
    let (Some(own), Some(operation), Some(alias), Some(retained)) = (
        &step.connection,
        &step.operation,
        step.payload["as"].as_str(),
        step.payload["retained_connid"].as_str(),
    ) else {
        return Outcome::NotSent {
            why: "a move needs its names".into(),
        };
    };
    let real = |name: &str| {
        world
            .moved
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .unwrap_or_else(|| name.to_owned())
    };
    let Some((config, endpoint)) = member.spare.lock().unwrap().take() else {
        return Outcome::NotSent {
            why: "no second device left".into(),
        };
    };
    let own = real(own);
    let command = TransitionCommand {
        operation_id: operation.clone(),
        conversation_id: world.cid.clone(),
        session_id: SESSION.into(),
        connection_id: Some(own.clone()),
        expected_revision: topology,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint.clone()),
            candidate_connid: None,
            retained_connid: real(retained),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let put_back = |config: CanonicalClientConfig, endpoint: String| {
        *member.spare.lock().unwrap() = Some((config, endpoint));
    };
    let asked = async {
        let mut client = CanonicalHttpClient::open(world.http(&member.http_token)).await?;
        client.transition(command.clone()).await
    };
    let root = match tokio::time::timeout(STEP_DEADLINE, asked).await {
        Ok(Ok(root)) => root,
        Ok(Err(error)) => {
            put_back(config, endpoint);
            return client_error(error);
        }
        Err(_) => {
            put_back(config, endpoint);
            return Outcome::Timeout;
        }
    };
    let Some(original) = root.record_id.as_ref().map(|id| id.as_str()) else {
        put_back(config, endpoint);
        return client_error(ClientError::Protocol);
    };
    // A Preparing notice grants nothing. Only the authorized original
    // with the captured preparation marker permits the allocation.
    match wake::observe(
        world,
        member,
        operation,
        Some((&own, original)),
        wake::Phase::Prepare,
        Duration::from_secs(10),
    )
    .await
    {
        Ok(seen) if seen["state"] == "preparing" && seen["native_replacement_prepared"] == true => {
        }
        Ok(seen) => return reply(&seen),
        Err(outcome) => return outcome,
    }
    let offer = device_offer(world, alias);
    let work = async {
        let mut device = CanonicalClient::open(config.clone()).await?;
        let typed = || serde_json::from_value(offer.clone()).map_err(|_| ClientError::Protocol);
        device
            .allocate_native_replacement_target(&command, &root, typed()?)
            .await?;
        let (request, scope) = device
            .begin_native_replacement_media(&command, &root, typed()?)
            .await?;
        let mut handle = None;
        loop {
            let frame = device.receive().await?;
            note(member, &frame);
            let wire = frame.original();
            match frame.kind() {
                "connection.answer" if wire["in_reply_to"] == request.as_str() => {
                    handle = wire["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                        .as_u64()
                        .and_then(|handle| u16::try_from(handle).ok());
                }
                "connection.offer" => {
                    let response = device.native_replacement_answer(&frame)?;
                    device
                        .answer_connection_offer(&frame, response, &scope)
                        .await?;
                    break;
                }
                "error" if wire["in_reply_to"] == request.as_str() => {
                    return Ok((device, None, scope, Some(refusal(&wire["payload"]))));
                }
                _ => {}
            }
        }
        let readiness = device.native_replacement_readiness()?;
        let probe = readiness.audio().stream_local_id;
        // Neutral audio out, and count what comes back on the probe stream.
        let end = tokio::time::Instant::now() + Duration::from_secs(8);
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        let (mut sequence, mut heard) = (1u32, 0u64);
        while heard < 10 && tokio::time::Instant::now() < end {
            tokio::select! {
                _ = tick.tick() => {
                    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
                    if let Ok(packet) = pack_rtp_datagram(&RtpDatagram {
                        flags: 0,
                        stream_local_id: probe,
                        seq: sequence,
                        rtp: RtpMediaPayload {
                            payload: vec![0xffu8; 160].into(),
                            payload_type: readiness.audio().payload_type,
                            sequence_number: sequence as u16,
                            timestamp: sequence.wrapping_mul(160),
                            ssrc: 0x0200_0002,
                        },
                    }) {
                        let _ = device.send_native_media_datagram(&packet);
                    }
                    sequence = sequence.wrapping_add(1);
                }
                bytes = device.receive_native_media_datagram() => {
                    let bytes = bytes?;
                    if rvoip_uctp::substrate::unpack_rtp_datagram(&bytes)
                        .is_ok_and(|packet| packet.stream_local_id == probe)
                    {
                        heard += 1;
                    }
                }
            }
        }
        if heard == 0 {
            return Ok((device, handle, scope, Some(Outcome::Timeout)));
        }
        let ready = readiness.with_decoded(heard * 160, None)?;
        device.confirm_native_replacement_ready(&ready).await?;
        Ok::<_, ClientError>((device, handle, scope, None))
    };
    let (device, handle, scope) = match tokio::time::timeout(Duration::from_secs(30), work).await {
        Ok(Ok((device, handle, scope, None))) => (device, handle, scope),
        Ok(Ok((device, _, _, Some(early)))) => {
            device.close();
            return match record(world, member, operation, &own, original).await {
                Some(seen) if early == Outcome::Timeout => reply(&seen),
                _ => early,
            };
        }
        Ok(Err(error)) => {
            // The new device was refused: the move's own record says how
            // the move ended (bounded by the final read of open operations).
            return match record(world, member, operation, &own, original).await {
                Some(seen) => reply(&seen),
                None => client_error(error),
            };
        }
        Err(_) => return Outcome::Timeout,
    };
    let last = match wake::observe(
        world,
        member,
        operation,
        Some((&own, original)),
        wake::Phase::Finish,
        STEP_DEADLINE,
    )
    .await
    {
        Ok(seen) => seen,
        Err(outcome) => {
            device.close();
            return outcome;
        }
    };
    if last["state"] == "completed" {
        let actor = world
            .members
            .iter()
            .position(|other| std::ptr::eq(other, member))
            .unwrap_or(0);
        if let Some(connection) = &scope.connection_id {
            world
                .moved
                .lock()
                .unwrap()
                .insert(alias.to_owned(), connection.clone());
        }
        if let Some(handle) = handle {
            world
                .handles
                .lock()
                .unwrap()
                .insert(alias.to_owned(), (actor, handle));
        }
        if let (Some(connection), Some(revision)) = (
            &scope.connection_id,
            last["result"]["readiness"]["stream_revision"].as_u64(),
        ) {
            world
                .stream_revisions
                .lock()
                .unwrap()
                .insert(connection.clone(), revision);
        }
        *member.config.lock().unwrap() = config;
        let mut slot = member.signed.lock().await;
        retire(&mut slot);
        *slot = Some(device);
    } else {
        device.close();
    }
    reply(&last)
}

/// The host invites a consultant into the Session and the consultant
/// accepts, both over their signed peers as the handoff tests do.
async fn admit(world: &World, member: &Member, step: &Step) -> Outcome {
    let operation = step.operation.clone().unwrap_or_else(|| "admit".into());
    let capabilities = json!({"audio":["g.711-mu"]});
    let request = |operation_id: String, revision: u64, action: Action| Request {
        operation_id,
        conversation_id: world.cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(revision),
        action,
    };
    let host = &world.members[0];
    for (who, invite) in [(host, true), (member, false)] {
        let Some((_, revision)) = snapshot(world).await else {
            return Outcome::Timeout;
        };
        let command = if invite {
            request(
                operation.clone(),
                revision,
                Action::Invite {
                    participants: vec![member.participant.clone()],
                    medium: "voice".into(),
                    intent: "conference".into(),
                    capabilities: capabilities.clone(),
                },
            )
        } else {
            request(
                format!("{operation}-accept"),
                revision,
                Action::Accept {
                    capabilities: capabilities.clone(),
                },
            )
        };
        let mut slot = who.signed.lock().await;
        let client = match signed_client(who, &mut slot).await {
            Ok(client) => client,
            Err(outcome) => return outcome,
        };
        match tokio::time::timeout(STEP_DEADLINE, client.session_command(command)).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                if !matches!(error, ClientError::Application(_)) {
                    retire(&mut slot);
                }
                return client_error(error);
            }
            Err(_) => {
                retire(&mut slot);
                return Outcome::Timeout;
            }
        }
    }
    Outcome::Done
}

async fn wire(world: &World, member: &Member, index: usize, step: &Step, topology: u64) -> Outcome {
    let payload = resolve(world, &step.payload);
    let mut scope = scope_for(world, step, topology);
    if step.transport == Transport::Signed
        && matches!(
            step.kind.as_str(),
            "stream.subscribe" | "stream.unsubscribe" | "connection.update"
        )
    {
        return control(world, member, step, payload, scope).await;
    }
    if step.kind == "operation.get" {
        scope.session_id = None;
    }
    let operation = step
        .operation
        .clone()
        .or_else(|| payload["operation_id"].as_str().map(str::to_owned));
    let result = match step.transport {
        Transport::Http => {
            let work = async {
                let mut client = CanonicalHttpClient::open(world.http(&member.http_token)).await?;
                client.request_value(&step.kind, payload, scope).await
            };
            match tokio::time::timeout(STEP_DEADLINE, work).await {
                Ok(result) => result,
                Err(_) => return Outcome::Timeout,
            }
        }
        Transport::Signed => {
            let mut slot = member.signed.lock().await;
            let client = match signed_client(member, &mut slot).await {
                Ok(client) => client,
                Err(outcome) => return outcome,
            };
            match tokio::time::timeout(
                STEP_DEADLINE,
                client.request_value(&step.kind, payload, scope),
            )
            .await
            {
                Ok(Ok(batch)) => Ok(batch),
                Ok(Err(error)) => {
                    if !matches!(error, ClientError::Application(_)) {
                        retire(&mut slot);
                    }
                    Err(error)
                }
                Err(_) => {
                    retire(&mut slot);
                    return Outcome::Timeout;
                }
            }
        }
    };
    match result {
        Ok(batch) => {
            if step.kind == "operation.get" && std::env::var_os("CONNECT_FUZZ_TRACE").is_some() {
                for frame in &batch.frames {
                    eprintln!("fuzz record {}", frame.original()["payload"]);
                }
            }
            if world.data && step.transport == Transport::Signed {
                for frame in &batch.frames {
                    note(member, frame);
                    let update = &frame.original()["payload"];
                    if frame.kind() == "operation.updated"
                        && operation
                            .as_deref()
                            .is_some_and(|id| update["operation_id"] == id)
                        && update["state"] == "completed"
                    {
                        data::check_admission(
                            world,
                            index,
                            step,
                            update.get("result"),
                            "signed reply",
                        );
                    }
                }
            }
            let outcome = batch_outcome(&batch.frames, operation.as_deref());
            if let Some(update) = batch
                .frames
                .iter()
                .rev()
                .find(|frame| frame.kind() == "operation.updated")
            {
                if let (Some(connection), Some(revision)) = (
                    &step.connection,
                    update.original()["payload"]["result"]["stream_revision"].as_u64(),
                ) {
                    world
                        .stream_revisions
                        .lock()
                        .unwrap()
                        .insert(connection.clone(), revision);
                }
            }
            outcome
        }
        Err(error) => client_error(error),
    }
}

async fn revoke(world: &World, member: &Member) -> Outcome {
    let Some(server) = &world.server else {
        return Outcome::NotSent {
            why: "no revocation while the server is its own process".into(),
        };
    };
    let store = server.store.clone();
    let admin_token = world.admin.clone();
    let tokens = [
        member.http_token.clone(),
        member.config.lock().unwrap().credential.clone(),
    ];
    let done = tokio::task::spawn_blocking(move || {
        let admin = store.authenticate(&admin_token)?;
        for token in tokens {
            let id = store.authenticate(&token)?.credential_id;
            store.revoke(&admin, &id)?;
        }
        Ok::<_, connect_protocol::Error>(())
    })
    .await;
    match done {
        Ok(Ok(())) => Outcome::Done,
        Ok(Err(error)) => Outcome::Lost { why: error.code },
        Err(error) => Outcome::Lost {
            why: error.to_string(),
        },
    }
}

async fn step(
    world: &World,
    index: usize,
    step: &Step,
    pre: Option<(Snapshot, u64)>,
) -> Observation {
    let member = &world.members[step.actor];
    let topology = pre.as_ref().map(|seen| seen.1).unwrap_or(0);
    // Later steps name a moved connection as the case does; the server knows
    // it by the name it chose.
    let named = step;
    let mapped = Step {
        connection: step.connection.as_ref().map(|name| {
            world
                .moved
                .lock()
                .unwrap()
                .get(name)
                .cloned()
                .unwrap_or_else(|| name.clone())
        }),
        ..step.clone()
    };
    let step = if named.kind == MOVE { named } else { &mapped };
    let in_scope = match (step.is_wire(), step.transport) {
        (false, _) => true,
        (true, Transport::Http) => permits(&member.http_scope, &step.kind),
        (true, Transport::Signed) => permits(&member.signed_scope, &step.kind),
    };
    let outcome = match step.kind.as_str() {
        CONNECT | PREPARE => connect(world, member, step).await,
        TALK => talk(world, step, pre.as_ref().map(|seen| &seen.0)).await,
        ADMIT => admit(world, member, step).await,
        MOVE => relocate(world, member, step, topology).await,
        DATA => upgrade(world, member, step, topology).await,
        INBOX => inbox(member, step).await,
        FILL => fill(world, member).await,
        DROP => {
            retire(&mut *member.signed.lock().await);
            world
                .disturbed
                .store(true, std::sync::atomic::Ordering::Relaxed);
            Outcome::Done
        }
        REVOKE => revoke(world, member).await,
        kind if kind.starts_with('@') => Outcome::NotSent {
            why: format!("{kind} is not for this driver"),
        },
        _ => wire(world, member, index, step, topology).await,
    };
    if let (
        Some(operation),
        Outcome::Reply {
            record: Some(record),
            ..
        },
    ) = (&step.operation, &outcome)
    {
        world
            .records
            .lock()
            .unwrap()
            .entry(operation.clone())
            .or_insert_with(|| record.clone());
    }
    // Only a consultant's waiting device makes a handoff well formed: the
    // passing handoff tests name no other kind of target.
    if step.kind == PREPARE
        && member.consultant
        && matches!(&outcome, Outcome::Reply { state, .. } if state == "completed")
    {
        if let Some(connection) = &step.connection {
            world.prepared.lock().unwrap().insert(connection.clone());
        }
    }
    if matches!(step.kind.as_str(), "session.update" | REVOKE)
        && matches!(outcome, Outcome::Reply { .. } | Outcome::Done)
    {
        world
            .disturbed
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
    if std::env::var_os("CONNECT_FUZZ_TRACE").is_some() {
        eprintln!(
            "fuzz step {index} a{} {:?} {} {:?} {:?} pre={:?} -> {outcome:?}",
            step.actor,
            step.transport,
            step.kind,
            step.connection,
            step.operation,
            pre.as_ref().map(|seen| &seen.0.session)
        );
    }
    Observation {
        step: index,
        outcome,
        pre: pre.map(|seen| seen.0),
        alive: true,
        settled: None,
        in_scope,
        after_restart: false,
    }
}

async fn build(case: &Case) -> World {
    let ordinary = 2 + case.extras;
    let mut scopes: Vec<Scope> = (0..ordinary)
        .map(|actor| full_scope(!case.unscoped.contains(&actor)))
        .collect();
    let mut r = if case.data {
        let offer = json!({"audio":["g.711-mu"],"data":["reliable-ordered"]});
        room_with_offer(scopes[1].clone(), scopes[2..].to_vec(), offer).await
    } else {
        room(scopes[1].clone(), scopes[2..].to_vec()).await
    };
    let store = r.f.server.store.clone();
    let expires = chrono::Utc::now().timestamp() + 3600;
    let mut participants = r.participants.clone();
    let mut late = Vec::new();
    for index in 0..case.consultants {
        // As the handoff tests add an agent: a person with the role
        // "consultant", whose device may subscribe and hand the call on.
        let name = format!("fuzz-consultant-{index}");
        let admin = store.authenticate(&r.f.admin).unwrap().credential_id;
        let ProvisioningOutcome::Identity { identity_id, .. } = store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Identity {
                    operation_id: format!("{name}-identity"),
                    alias: name.clone(),
                    kind: IdentityKind::Human,
                    display_name: None,
                },
            )
            .unwrap()
        else {
            panic!("identity outcome")
        };
        let rooms = r.host.list_conversations(Default::default()).await.unwrap();
        let revision = rooms
            .conversations
            .into_iter()
            .find(|room| room.id == r.cid)
            .unwrap()
            .revision;
        let added = r
            .host
            .participant_change(
                &r.cid,
                &format!("add-{name}"),
                Some(revision),
                serde_json::from_value(json!({"type":"conversation.participant.add",
                    "payload":{"identity_id":identity_id,"kind":"human","role":"consultant"}}))
                .unwrap(),
            )
            .await
            .unwrap();
        let connect_client::membership::MembershipOutcome::Participant { participant, .. } = added
        else {
            panic!("membership outcome")
        };
        participants.insert(identity_id.clone(), participant.participant_id);
        let scope = full_scope(true);
        let config = identities::party_with_scope(
            &r.f,
            &identity_id,
            120 + index,
            vec!["audio".into()],
            scope.clone(),
        );
        let client = CanonicalClient::open(config.clone()).await.unwrap();
        scopes.push(scope);
        late.push((identity_id, config, client));
    }
    let mut parts = vec![
        (r.f.client.identity_id.clone(), r.f.client.clone(), r.host),
        (r.f.peer.identity_id.clone(), r.guest_config, r.guest),
    ];
    for (client, config, identity) in r.extras {
        parts.push((identity, config, client));
    }
    parts.extend(late);
    let mut members = Vec::new();
    let can: Vec<String> = if case.data {
        vec!["audio".into(), "data".into()]
    } else {
        vec!["audio".into()]
    };
    for (actor, (identity, config, client)) in parts.into_iter().enumerate() {
        let device_scope = store.authenticate(&config.credential).unwrap().scope;
        // A second device for everybody in the room proper, as the device
        // move tests provision one: same person, own endpoint, own key.
        let spare = (actor < ordinary).then(|| {
            identities::provision_native_party(
                &r.f,
                &identity,
                200 + actor,
                can.clone(),
                device_scope.clone(),
                expires,
            )
        });
        // In a data case everybody starts on a device that can carry data.
        let (config, client) = if case.data && actor < ordinary {
            client.close();
            let config = identities::provision_native_party(
                &r.f,
                &identity,
                300 + actor,
                can.clone(),
                device_scope.clone(),
                expires,
            )
            .0;
            (config, None)
        } else {
            (config, Some(client))
        };
        let http_scope = scopes[actor].clone();
        let http_token = store
            .issue(&identity, http_scope.clone(), expires)
            .unwrap()
            .token;
        let signed_scope = store.authenticate(&config.credential).unwrap().scope;
        members.push(Member {
            participant: participants[&identity].clone(),
            spare: std::sync::Mutex::new(spare),
            inbox: Default::default(),
            identity,
            config: std::sync::Mutex::new(config),
            signed_scope,
            http_token,
            http_scope,
            signed: Mutex::new(client),
            consultant: actor >= ordinary,
        });
    }
    let f = r.f;
    World {
        temp: f.temp,
        config: f.config,
        admin: f.admin,
        http_address: f.server.http_address.unwrap(),
        server: Some(f.server),
        child: None,
        cid: r.cid,
        members,
        records: Default::default(),
        stream_revisions: Default::default(),
        handles: Default::default(),
        prepared: Default::default(),
        moved: Default::default(),
        data: case.data,
        data_findings: Default::default(),
        disturbed: Default::default(),
    }
}

/// Read each receipt as its submitter. When a receipt is pending there is
/// one more observation at the shared settlement deadline. Neither an
/// unreadable status nor a different record proves completion.
async fn settle(
    world: &World,
    case: &Case,
    observations: &mut [Observation],
    revoked: &[usize],
    steps: std::ops::Range<usize>,
) {
    let quiet = std::env::var("CONNECT_FUZZ_QUIET")
        .ok()
        .and_then(|text| text.parse().ok())
        .map(Duration::from_secs)
        .unwrap_or(QUIET_DEADLINE);
    let until = tokio::time::Instant::now() + quiet;
    let submitted = observations.to_vec();
    for seen in observations.iter_mut() {
        if !steps.contains(&seen.step) {
            continue;
        }
        let step = &case.steps[seen.step];
        // An answer lost in a kill proves nothing either way: the record,
        // when there is one, is judged like an admitted operation's.
        let lost = matches!(seen.outcome, Outcome::Lost { .. } | Outcome::Timeout);
        let (Some(operation), true) = (
            &step.operation,
            matches!(seen.outcome, Outcome::Reply { .. })
                || lost
                || matches!(&seen.outcome, Outcome::Refused { code } if code == "capacity-exceeded"),
        ) else {
            continue;
        };
        if revoked.contains(&step.actor) || (step.is_wire() && step.kind == "operation.get") {
            continue;
        }

        let member = &world.members[step.actor];
        let read = || async {
            let mut client = CanonicalHttpClient::open(world.http(&member.http_token)).await?;
            client
                .operation_get(
                    operation,
                    CommandScope {
                        conversation_id: Some(world.cid.clone()),
                        ..Default::default()
                    },
                )
                .await
        };
        let mut final_read = false;
        loop {
            let state = match tokio::time::timeout(Duration::from_secs(10), read()).await {
                Ok(Ok(record)) => {
                    if matches!(&seen.outcome, Outcome::Refused { code } if code == "capacity-exceeded")
                        && record.operation_id.as_str() == operation
                        && capacity::later_receipt(
                            case,
                            &submitted,
                            seen.step,
                            operation,
                            record.record_id.as_ref().map(|id| id.as_str()),
                        )
                    {
                        None
                    } else if !matching_receipt(
                        operation,
                        &seen.outcome,
                        record.operation_id.as_str(),
                        record.record_id.as_ref().map(|id| id.as_str()),
                    ) {
                        Some("mismatched-receipt".to_owned())
                    } else {
                        if record.state == OperationState::Completed
                            && matches!(&seen.outcome, Outcome::Reply { .. })
                        {
                            data::check_admission(
                                world,
                                seen.step,
                                step,
                                record.result.as_ref(),
                                "operation.get",
                            );
                        }
                        serde_json::to_value(record.state)
                            .ok()
                            .and_then(|state| state.as_str().map(str::to_owned))
                    }
                }
                _ => None,
            };
            if std::env::var_os("CONNECT_FUZZ_TRACE").is_some() {
                eprintln!("fuzz settled step {} {operation}: {state:?}", seen.step);
            }
            if final_read
                || state
                    .as_deref()
                    .is_none_or(|value| terminal(value) || value == "mismatched-receipt")
                || tokio::time::Instant::now() >= until
            {
                // A first read proved admission even if the original response
                // was lost. A missing second read cannot erase that evidence.
                seen.settled = state.or_else(|| seen.settled.take());
                break;
            }
            seen.settled = state;
            tokio::time::sleep_until(until).await;
            final_read = true;
        }
    }
}

/// End the Session, as any member still entitled may. A movement may wait
/// for a person's device for as long as the caller's authority lasts, so
/// "finished" is only owed once the Session itself has ended.
async fn end_session(world: &World, revoked: &[usize]) -> bool {
    for (actor, member) in world.members.iter().enumerate() {
        let Some((seen, revision)) = snapshot(world).await else {
            return false;
        };
        if seen.session.as_deref() == Some("ended") {
            return true;
        }
        if revoked.contains(&actor) {
            continue;
        }
        let work = async {
            let mut client = CanonicalHttpClient::open(world.http(&member.http_token)).await?;
            client
                .request_value(
                    "session.end",
                    json!({"reason_code": 1000, "reason": "the case is over"}),
                    CommandScope {
                        conversation_id: Some(world.cid.clone()),
                        session_id: Some(SESSION.into()),
                        connection_id: None,
                        operation_id: Some(format!("fuzz-final-end-{actor}")),
                        expected_revision: Some(revision),
                    },
                )
                .await
        };
        let _ = tokio::time::timeout(STEP_DEADLINE, work).await;
    }
    snapshot(world)
        .await
        .is_some_and(|(seen, _)| seen.session.as_deref() == Some("ended"))
}

/// Hand the installation to a `connect serve` child, on the same addresses.
async fn hand_to_a_process(world: &mut World) -> Result<(), String> {
    for member in &world.members {
        retire(&mut *member.signed.lock().await);
    }
    let server = world.server.take().ok_or("no server to hand over")?;
    world.config.bind = server.address;
    world.config.http_bind = Some(world.http_address);
    // Short, so that a case can wait for the lost call's grace to pass.
    world.config.session_reconnect_grace_seconds = 3;
    server.shutdown().await.map_err(|e| format!("{e:?}"))?;
    world.child = Some(serve(world.temp.path(), &world.config).await?);
    Ok(())
}

/// Kill the server process after `delay`, without any warning to it.
async fn kill(child: &mut tokio::process::Child, delay: Duration) -> Result<(), String> {
    tokio::time::sleep(delay).await;
    if let Ok(Some(status)) = child.try_wait() {
        return Err(format!(
            "the server process had already stopped by itself: {status}"
        ));
    }
    child.kill().await.map_err(|e| e.to_string())
}

pub(super) async fn run(case: &Case, replay: Option<&std::path::Path>) -> Run {
    let mut world = build(case).await;
    let mut observations: Vec<Observation> = Vec::new();
    let mut findings = Vec::new();
    let mut revoked = Vec::new();
    let mut restarted = false;
    let mut index = 0;
    if let Some(limit) = case.journal {
        if let Err(why) = limit_the_journal(&mut world, limit).await {
            findings.push(Finding {
                check: "C1".into(),
                step: 0,
                what: why,
            });
            return Run {
                observations,
                findings,
            };
        }
    }
    if case.steps.iter().any(|step| step.kind == KILL) {
        if let Err(why) = hand_to_a_process(&mut world).await {
            findings.push(Finding {
                check: "C1".into(),
                step: 0,
                what: format!("{why}: {}", world.log()),
            });
            return Run {
                observations,
                findings,
            };
        }
    }
    while index < case.steps.len() {
        let first = &case.steps[index];
        let together = first.with_next && index + 1 < case.steps.len();
        let pre = snapshot(&world).await;
        if first.kind == KILL {
            let Some(mut child) = world.child.take() else {
                // A second kill in one case: the server is in this process.
                observations.push(Observation {
                    step: index,
                    outcome: Outcome::NotSent {
                        why: "one kill per case".into(),
                    },
                    pre: pre.map(|seen| seen.0),
                    alive: alive(&world).await,
                    settled: None,
                    in_scope: true,
                    after_restart: restarted,
                });
                index += 1;
                continue;
            };
            let delay = Duration::from_millis(first.payload["after_ms"].as_u64().unwrap_or(0));
            let (killed, raced) = if together {
                let second = &case.steps[index + 1];
                let (killed, raced) = futures_util::future::join(
                    kill(&mut child, delay),
                    step(&world, index + 1, second, pre.clone()),
                )
                .await;
                (killed, Some(raced))
            } else {
                (kill(&mut child, delay).await, None)
            };
            for member in &world.members {
                retire(&mut *member.signed.lock().await);
            }
            if let Err(why) = &killed {
                findings.push(Finding {
                    check: "C1".into(),
                    step: index,
                    what: format!("{why}: {}", world.log()),
                });
            }
            let started = tokio::time::timeout(
                Duration::from_secs(90),
                RunningCanonicalServer::start(world.config.clone()),
            )
            .await;
            let outcome = match started {
                Ok(Ok(server)) => {
                    world.server = Some(server);
                    Outcome::Done
                }
                Ok(Err(error)) => Outcome::Lost {
                    why: format!("the successor did not open the killed server's state: {error:?}"),
                },
                Err(_) => Outcome::Timeout,
            };
            restarted = true;
            let answers = world.server.is_some() && alive(&world).await;
            if let Outcome::Lost { why } = &outcome {
                findings.push(Finding {
                    check: "C7".into(),
                    step: index,
                    what: why.clone(),
                });
            }
            observations.push(Observation {
                step: index,
                outcome,
                pre: pre.map(|seen| seen.0),
                alive: answers,
                settled: None,
                in_scope: true,
                after_restart: false,
            });
            index += 1;
            if let Some(mut raced) = raced {
                raced.alive = answers;
                observations.push(raced);
                index += 1;
            }
            if !answers {
                break;
            }
            continue;
        }
        let mut batch = if together {
            let second = &case.steps[index + 1];
            let (a, b) = futures_util::future::join(
                step(&world, index, first, pre.clone()),
                step(&world, index + 1, second, pre),
            )
            .await;
            vec![a, b]
        } else {
            vec![step(&world, index, first, pre).await]
        };
        index += batch.len();
        let answers = alive(&world).await;
        for seen in &mut batch {
            seen.alive = answers;
            seen.after_restart = restarted;
            if case.steps[seen.step].kind == REVOKE && seen.outcome == Outcome::Done {
                revoked.push(case.steps[seen.step].actor);
            }
        }
        for seen in &batch {
            capacity::check_refusal(&world, case, seen, &mut findings).await;
        }
        observations.extend(batch);
        if !answers {
            if world.child.is_some() {
                findings.push(Finding {
                    check: "C1".into(),
                    step: index - 1,
                    what: format!("server process log: {}", world.log()),
                });
            }
            break;
        }
    }
    if case.data {
        data::verify_deliveries(case, &world, &observations, &mut findings);
    }
    let last = case.steps.len().saturating_sub(1);
    if observations.last().is_none_or(|seen| seen.alive) {
        // After a kill nothing admitted before it may stay open, whether or
        // not anybody can still end the Session. Preserve the result of
        // this check even when the subsequent end changes the record.
        let after_restart = if restarted {
            let killed = case
                .steps
                .iter()
                .position(|step| step.kind == KILL)
                .unwrap_or(0);
            // The command sent into the kill counts as before it.
            let before = killed + 1 + usize::from(case.steps[killed].with_next);
            settle(&world, case, &mut observations, &revoked, 0..before).await;
            before
        } else {
            0
        };
        // The invited consultant's departure alone must settle the original.
        // Do not let automatic Session teardown mask a missing withdrawal.
        if replay.and_then(|p| p.file_name()).and_then(|n| n.to_str())
            == Some("consultant-leaves-before-answer.json")
        {
            if let Some(Observation {
                outcome:
                    Outcome::Reply {
                        record: Some(original),
                        ..
                    },
                ..
            }) = observations.iter().find(|o| o.step == 4)
            {
                let consult = &case.steps[4];
                let result = wake::observe(
                    &world,
                    &world.members[consult.actor],
                    consult.operation.as_deref().unwrap(),
                    None,
                    wake::Phase::Finish,
                    Duration::from_secs(3),
                )
                .await;
                if !matches!(&result, Ok(status) if status["record_id"] == original.as_str() && status["state"] == "failed")
                {
                    findings.push(Finding {
                        check: "C5".into(),
                        step: 4,
                        what: "withdrawal did not settle the original before Session cleanup"
                            .into(),
                    });
                } else if std::env::var_os("CONNECT_FUZZ_TRACE").is_some() {
                    eprintln!("fuzz withdrawal settled before Session cleanup");
                }
            }
        }
        let ended = end_session(&world, &revoked).await;
        if std::env::var_os("CONNECT_FUZZ_TRACE").is_some() {
            eprintln!("fuzz end: Session ended={ended} restarted={restarted}");
        }
        if ended {
            settle(
                &world,
                case,
                &mut observations,
                &revoked,
                after_restart..case.steps.len(),
            )
            .await;
        } else {
            findings.push(Finding {
                check: if restarted { "C7" } else { "C5" }.into(),
                step: last,
                what: "the public snapshot did not confirm Session end; settlement is unverified"
                    .into(),
            });
        }
    }
    findings.append(&mut world.data_findings.lock().unwrap());
    for member in &world.members {
        retire(&mut *member.signed.lock().await);
    }
    if let Some(mut child) = world.child.take() {
        // A case whose kill step was never reached.
        let _ = child.kill().await;
    }
    let Some(server) = world.server.take() else {
        return Run {
            observations,
            findings,
        };
    };
    match tokio::time::timeout(Duration::from_secs(60), server.shutdown()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => findings.push(Finding {
            check: "C1".into(),
            step: last,
            what: format!("the server did not shut down cleanly after the case: {error:?}"),
        }),
        Err(_) => findings.push(Finding {
            check: "C1".into(),
            step: last,
            what: "the server did not shut down within 60 seconds after the case".into(),
        }),
    }
    Run {
        observations,
        findings,
    }
}

/// Exercise real signed controls and HTTP replacement without the replay
/// harness's list of expected findings. A local payload error proves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_journal_refuses_new_controls_but_ends_the_live_connection() {
    let case = Case::from_json(include_str!("regressions/full-journal-in-a-call.json")).unwrap();
    let result = run(&case, None).await;
    assert!(result.findings.is_empty(), "{:?}", result.findings);
    let observed = |kind: &str| {
        result
            .observations
            .iter()
            .find(|seen| case.steps[seen.step].kind == kind)
            .unwrap_or_else(|| panic!("no observation for {kind}"))
    };
    assert_eq!(observed(FILL).outcome, Outcome::Done);
    for kind in [MOVE, "connection.update"] {
        let refusal = observed(kind);
        assert_eq!(
            refusal.outcome,
            Outcome::Refused {
                code: "capacity-exceeded".into()
            },
            "{kind}"
        );
        assert_eq!(refusal.settled, None, "{kind} left a receipt");
    }
    let end = observed("connection.end");
    assert_eq!(end.settled.as_deref(), Some("completed"), "{end:?}");
}

fn invited_consultant_leaves(case: &Case) -> bool {
    let [_, _, _, _, consult, leave] = case.steps.as_slice() else {
        return false;
    };
    let guest = format!("$p{}", leave.actor);
    consult.actor != leave.actor
        && !case.steps.iter().any(|step| step.with_next)
        && consult.kind == "session.consult"
        && consult.payload["private_participants"] == json!([format!("$p{}", consult.actor), guest])
        && leave.kind == "session.update"
        && leave.payload["kind"] == "participant-leave"
        && leave.payload["details"]["participant_id"] == guest
}

#[test]
fn only_the_invited_consultants_own_departure_proves_withdrawal() {
    let case = Case::from_json(include_str!(
        "regressions/consultant-leaves-before-answer.json"
    ))
    .unwrap();
    assert!(invited_consultant_leaves(&case));
    let mut other = case.clone();
    other.steps[5].actor = 2;
    other.steps[5].payload["details"]["participant_id"] = json!("$p2");
    assert!(!invited_consultant_leaves(&other));
    let mut changed = case.clone();
    changed.steps[5].payload["kind"] = json!("participant-remove");
    assert!(!invited_consultant_leaves(&changed));
    let mut changed = case;
    changed.steps[5].payload["details"]["participant_id"] = json!("$p1");
    assert!(!invited_consultant_leaves(&changed));
}

/// A fixed regression is evidence only when it exercised the whole scenario.
pub(super) fn verify_replay(
    path: &std::path::Path,
    case: &Case,
    run: &[Observation],
) -> Result<(), String> {
    let observation = |at: usize, kind: &str| {
        case.steps
            .get(at)
            .filter(|s| s.kind == kind)
            .and_then(|_| run.iter().find(|o| o.step == at))
            .ok_or_else(|| format!("missing {kind} at step {at}"))
    };
    match path.file_name().and_then(|name| name.to_str()) {
        Some("data-to-a-moved-device.json") => data::prove_move(case, run)?,
        Some("consultant-leaves-before-answer.json") => {
            if !invited_consultant_leaves(case) {
                return Err("C5: expected the invited consultant to leave before answering".into());
            }
            let consult = observation(4, "session.consult")?;
            let leave = observation(5, "session.update")?;
            if !matches!(&consult.outcome, Outcome::Reply { state, record: Some(_), .. } if state == "accepted")
                || !matches!(&leave.outcome, Outcome::Reply { state, .. } if state == "completed")
                || consult.settled.as_deref() != Some("failed")
            {
                return Err(format!("C5: expected an admitted consultation, completed departure and failed original, got {consult:?}, {leave:?}"));
            }
        }
        Some(name @ ("offer-at-full-journal.json" | "reuse-after-refused-offer.json")) => {
            let reuse = name == "reuse-after-refused-offer.json";
            if !capacity::valid_offer_case(case, reuse) {
                return Err("C11: invalid full-journal offer or changed reuse sequence".into());
            }
            if reuse {
                let leave = observation(2, "session.update")?;
                if !matches!(&leave.outcome, Outcome::Reply {state, record: Some(_), ..} if state == "completed")
                    || leave.settled.as_deref() != Some("completed")
                {
                    return Err(
                        "C11: reuse must complete the participant leave on its own receipt".into(),
                    );
                }
            }
            let fill = observation(0, FILL)?;
            let offer = observation(1, CONNECT)?;
            if fill.outcome != Outcome::Done
                || !matches!(&offer.outcome, Outcome::Refused { code } if code == "capacity-exceeded")
            {
                return Err(format!(
                    "C11: expected full journal then capacity refusal, got {fill:?}, {offer:?}"
                ));
            }
        }
        _ => {}
    }
    Ok(())
}
