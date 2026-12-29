//! Executes a `connect_fuzz::Case` against the shared isolated listener
//! fixture and reports observations. Everything goes through the public
//! clients; credentials are issued and revoked through the fixture's Store
//! handle exactly as the behaviour tests do.
use super::*;
use connect_fuzz::case::{stream_name, CONNECT, PREPARE, REVOKE};
use connect_fuzz::{Case, Finding, Observation, Outcome, Rev, Rules, Snapshot, Step, Transport};
use tokio::sync::Mutex;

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
        // Handoff, device move and return are refused `forbidden` in every
        // state for the commands this driver builds so far (they need the
        // full preparation protocol). Until the driver can get one admitted,
        // a denial of them proves nothing about the state.
        admissible_movements: vec!["session.consult".into()],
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
    config: CanonicalClientConfig,
    signed_scope: Scope,
    http_token: String,
    http_scope: Scope,
    signed: Mutex<Option<CanonicalClient>>,
}

struct World {
    f: Fixture,
    cid: String,
    members: Vec<Member>,
    records: std::sync::Mutex<BTreeMap<String, String>>,
    stream_revisions: std::sync::Mutex<BTreeMap<String, u64>>,
    /// Somebody left or was revoked: who must be ready is no longer known.
    disturbed: std::sync::atomic::AtomicBool,
}

fn permits(scope: &Scope, kind: &str) -> bool {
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
    let mut client = CanonicalHttpClient::open(http_config(&world.f, &host.http_token))
        .await
        .ok()?;
    let page = tokio::time::timeout(
        Duration::from_secs(10),
        client.conversation_snapshot(&world.cid, serde_json::from_value(json!({})).ok()?),
    )
    .await
    .ok()?
    .ok()?;
    let mut seen = Snapshot::default();
    let mut revision = 0;
    let mut public = None;
    for item in &page.items {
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
                    seen.connections.insert(id.to_owned(), state.to_owned());
                }
            }
            _ => {}
        }
    }
    // The snapshot shows the Session's invitation phase, not the chart's
    // `Session.engagement`. Name only what the snapshot proves: ended; active
    // while every member has a ready connection (the chart's
    // `allAcceptedReady`); negotiating while an accepted member has never
    // offered one and nobody has left or been revoked; otherwise unknown.
    let of = |actor: usize| {
        let prefix = format!("a{actor}-");
        seen.connections
            .iter()
            .filter(move |(name, _)| name.starts_with(&prefix))
    };
    let everyone = 0..world.members.len();
    let all_ready = everyone
        .clone()
        .all(|actor| of(actor).any(|(_, state)| state == "ready"));
    let somebody_never_came = everyone.clone().any(|actor| of(actor).next().is_none());
    let disturbed = world.disturbed.load(std::sync::atomic::Ordering::Relaxed);
    seen.session = match public.as_deref() {
        Some("ended") => Some("ended".into()),
        Some("accepted") if all_ready => Some("active".into()),
        Some("accepted") if somebody_never_came && !disturbed => Some("negotiating".into()),
        _ => None,
    };
    Some((seen, revision))
}

/// A plain read by the host: does the server still answer at all?
async fn alive(world: &World) -> bool {
    let host = &world.members[0];
    let read = async {
        let mut client = CanonicalHttpClient::open(http_config(&world.f, &host.http_token)).await?;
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
        let opened =
            tokio::time::timeout(STEP_DEADLINE, CanonicalClient::open(member.config.clone())).await;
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
    let mut offer = offer_payload(&stream_name(connection));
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
        let wire = frame.original();
        let ours = wire["in_reply_to"] == request.as_str();
        match frame.kind() {
            "connection.offer" if wire["connid"] == connection.as_str() => {
                let answered = client
                    .answer_connection_offer(&frame, callback_answer(&frame), &scope)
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
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let read = async {
            let mut client =
                CanonicalHttpClient::open(http_config(&world.f, &member.http_token)).await?;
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
        let seen = match tokio::time::timeout(Duration::from_secs(10), read).await {
            Ok(Ok(record)) => reply(&serde_json::to_value(&record).unwrap_or_default()),
            Ok(Err(error)) => return client_error(error),
            Err(_) => return Outcome::Timeout,
        };
        let open = matches!(&seen, Outcome::Reply { state, .. } if matches!(state.as_str(), "accepted" | "preparing" | "ready" | "committing"));
        if !open || tokio::time::Instant::now() >= until {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wire(world: &World, member: &Member, step: &Step, topology: u64) -> Outcome {
    let payload = resolve(world, &step.payload);
    let mut scope = scope_for(world, step, topology);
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
                let mut client =
                    CanonicalHttpClient::open(http_config(&world.f, &member.http_token)).await?;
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
    let store = world.f.server.store.clone();
    let admin_token = world.f.admin.clone();
    let tokens = [member.http_token.clone(), member.config.credential.clone()];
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
    let in_scope = match (step.is_wire(), step.transport) {
        (false, _) => true,
        (true, Transport::Http) => permits(&member.http_scope, &step.kind),
        (true, Transport::Signed) => permits(&member.signed_scope, &step.kind),
    };
    let outcome = match step.kind.as_str() {
        CONNECT | PREPARE => connect(world, member, step).await,
        REVOKE => revoke(world, member).await,
        kind if kind.starts_with('@') => Outcome::NotSent {
            why: format!("{kind} is not for this driver"),
        },
        _ => wire(world, member, step, topology).await,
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
    let scopes: Vec<Scope> = (0..case.actors())
        .map(|actor| full_scope(!case.unscoped.contains(&actor)))
        .collect();
    let r = room(scopes[1].clone(), scopes[2..].to_vec()).await;
    let store = r.f.server.store.clone();
    let expires = chrono::Utc::now().timestamp() + 3600;
    let mut parts = vec![
        (r.f.client.identity_id.clone(), r.f.client.clone(), r.host),
        (r.f.peer.identity_id.clone(), r.guest_config, r.guest),
    ];
    for (client, config, identity) in r.extras {
        parts.push((identity, config, client));
    }
    let mut members = Vec::new();
    for (actor, (identity, config, client)) in parts.into_iter().enumerate() {
        let http_scope = scopes[actor].clone();
        let http_token = store
            .issue(&identity, http_scope.clone(), expires)
            .unwrap()
            .token;
        let signed_scope = store.authenticate(&config.credential).unwrap().scope;
        members.push(Member {
            participant: r.participants[&identity].clone(),
            identity,
            config,
            signed_scope,
            http_token,
            http_scope,
            signed: Mutex::new(Some(client)),
        });
    }
    World {
        f: r.f,
        cid: r.cid,
        members,
        records: Default::default(),
        stream_revisions: Default::default(),
        disturbed: Default::default(),
    }
}

/// When the case has gone quiet, read every admitted operation as its
/// submitter until it is closed or the deadline passes.
async fn settle(world: &World, case: &Case, observations: &mut [Observation], revoked: &[usize]) {
    let quiet = std::env::var("CONNECT_FUZZ_QUIET")
        .ok()
        .and_then(|text| text.parse().ok())
        .map(Duration::from_secs)
        .unwrap_or(QUIET_DEADLINE);
    let until = tokio::time::Instant::now() + quiet;
    for seen in observations.iter_mut() {
        let step = &case.steps[seen.step];
        let (Some(operation), Outcome::Reply { .. }) = (&step.operation, &seen.outcome) else {
            continue;
        };
        if revoked.contains(&step.actor) || (step.is_wire() && step.kind == "operation.get") {
            continue;
        }
        let member = &world.members[step.actor];
        loop {
            let read = async {
                let mut client =
                    CanonicalHttpClient::open(http_config(&world.f, &member.http_token)).await?;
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
            let state = match tokio::time::timeout(Duration::from_secs(10), read).await {
                Ok(Ok(record)) => serde_json::to_value(record.state)
                    .ok()
                    .and_then(|state| state.as_str().map(str::to_owned)),
                _ => None,
            };
            let open = matches!(
                state.as_deref(),
                Some("accepted" | "preparing" | "ready" | "committing")
            );
            if !open || tokio::time::Instant::now() >= until {
                seen.settled = state;
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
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
            let mut client =
                CanonicalHttpClient::open(http_config(&world.f, &member.http_token)).await?;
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

pub(super) async fn run(case: &Case) -> Run {
    let world = build(case).await;
    let mut observations: Vec<Observation> = Vec::new();
    let mut findings = Vec::new();
    let mut revoked = Vec::new();
    let mut index = 0;
    while index < case.steps.len() {
        let first = &case.steps[index];
        let together = first.with_next && index + 1 < case.steps.len();
        let pre = snapshot(&world).await;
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
            if case.steps[seen.step].kind == REVOKE && seen.outcome == Outcome::Done {
                revoked.push(case.steps[seen.step].actor);
            }
        }
        observations.extend(batch);
        if !answers {
            break;
        }
    }
    let last = case.steps.len().saturating_sub(1);
    if observations.last().is_none_or(|seen| seen.alive) && end_session(&world, &revoked).await {
        settle(&world, case, &mut observations, &revoked).await;
    }
    for member in &world.members {
        retire(&mut *member.signed.lock().await);
    }
    match tokio::time::timeout(Duration::from_secs(60), world.f.server.shutdown()).await {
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
