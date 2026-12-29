#![recursion_limit = "256"]
//! Seeded cases against the provider message worker of the installed program.
//!
//! One installation with a Vapi chat route, as an operator sets it up in the
//! configuration file. The provider is a local stand-in that follows a seeded
//! script: slow answers, refusals, answers that are no JSON. Several keys of
//! the same person send questions to the assistant; some keys run out while
//! the provider is still answering or while a question waits. The program may
//! be stopped or killed and started again in between.
//!
//! What must hold when the case has gone quiet:
//!
//! - P1: the program still runs and answers.
//! - P2: no delivery is left "sending"; one may wait ("pending") only behind
//!   one whose outcome is uncertain.
//! - P3: the provider was asked at most once for each question, restarts
//!   included.
//! - P4: no question reached the provider after its sender's key had ended.
//! - P5: a later question from a key that is still good is accepted.
//! - P6: no answer appears twice, and none for a question whose delivery
//!   failed or is uncertain.
//!
//! `explore` is ignored by default. `CONNECT_FUZZ_SEED` first seed (default
//! 1), `CONNECT_FUZZ_CASES` number of seeds (default 5), `CONNECT_FUZZ_REPLAY`
//! a case file to run instead, `CONNECT_FUZZ_OUT` where failing cases are
//! written (default `target/fuzz-findings`), `CONNECT_FUZZ_TRACE=1` prints
//! what happened.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]
use connect_client::{
    application::{ApplicationClient, ApplicationClientConfig},
    canonical::CanonicalHttpClient,
    ClientError, MessageDraft,
};
use connect_fuzz::Rng;
use connect_protocol::{
    credential_issuance::CredentialIssueRequest, messages::MessageAudience, provisioning::*,
    Operation, Outcome, ProviderDelivery,
};
use connect_server::cli::canonical_init;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::io::{AsyncBufReadExt, BufReader};
use wiremock::{
    matchers::{header, method, path},
    Mock, MockServer, Request, Respond, ResponseTemplate,
};

const ASSISTANT: &str = "12345678-1234-1234-1234-123456789012";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Reply {
    /// 200 with the assistant's answer.
    Answer,
    /// 500.
    Broken,
    /// 429.
    Busy,
    /// 200 with a body that is no JSON.
    Garbled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Scripted {
    delay_ms: u64,
    reply: Reply,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Question {
    /// Index into `keys`.
    key: usize,
    /// Pause before this question is sent.
    after_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Restart {
    /// SIGTERM, wait, start again.
    Stop,
    /// SIGKILL, start again.
    Kill,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Case {
    format: u32,
    seed: u64,
    /// The provider's n-th answer; the last one repeats.
    script: Vec<Scripted>,
    /// How many seconds each key of the person lasts.
    keys: Vec<i64>,
    questions: Vec<Question>,
    /// Restart the program after this many questions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restart: Option<(usize, Restart)>,
}

fn generate(seed: u64) -> Case {
    let mut rng = Rng::new(seed);
    let script = (0..3 + rng.below(4))
        .map(|_| Scripted {
            delay_ms: match rng.weighted(&[40, 35, 25]) {
                0 => rng.below(300) as u64,
                1 => 1500 + rng.below(2500) as u64,
                _ => 4000 + rng.below(2500) as u64,
            },
            reply: match rng.weighted(&[70, 12, 8, 10]) {
                0 => Reply::Answer,
                1 => Reply::Broken,
                2 => Reply::Busy,
                _ => Reply::Garbled,
            },
        })
        .collect();
    let keys: Vec<i64> = (0..2 + rng.below(3))
        .map(|_| {
            if rng.chance(55) {
                2 + rng.below(4) as i64
            } else {
                600
            }
        })
        .collect();
    let questions = (0..2 + rng.below(5))
        .map(|_| Question {
            key: rng.below(keys.len()),
            after_ms: match rng.weighted(&[50, 35, 15]) {
                0 => rng.below(200) as u64,
                1 => 500 + rng.below(1500) as u64,
                _ => 2500 + rng.below(2500) as u64,
            },
        })
        .collect::<Vec<_>>();
    let restart = rng.chance(35).then(|| {
        (
            1 + rng.below(questions.len()),
            if rng.chance(50) {
                Restart::Stop
            } else {
                Restart::Kill
            },
        )
    });
    Case {
        format: 1,
        seed,
        script,
        keys,
        questions,
        restart,
    }
}

fn free_port() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

/// The installed program, serving the installation's configuration file.
struct Program(tokio::process::Child);
impl Program {
    async fn serve(state: &Path, provider: Option<&str>) -> Result<Self, String> {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_connect"));
        command
            .args(["serve", "--config"])
            .arg(state.join("server.toml"))
            .env_remove("CONNECT_SECRET_REFERENCES")
            .env_remove("CONNECT_SMS_AUTHORITY_URL");
        if let Some(base) = provider {
            command
                .env("CONNECT_VAPI_API_BASE_URL", base)
                .env("ROUTE_TEST_VAPI", "fake-vapi");
        }
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(state.with_extension("log"))
            .unwrap();
        let mut child = command
            .kill_on_drop(true)
            .stdout(Stdio::piped())
            .stderr(log)
            .spawn()
            .unwrap();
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
            return Err(format!("the program did not become ready ({ready:?})"));
        }
        // Keep draining, so the program can never block on this pipe.
        tokio::spawn(async move { while let Ok(Some(_)) = lines.next_line().await {} });
        Ok(Self(child))
    }
    fn signal(&self, signal: rustix::process::Signal) {
        if let Some(id) = self.0.id() {
            let pid = rustix::process::Pid::from_raw(id as i32).unwrap();
            let _ = rustix::process::kill_process(pid, signal);
        }
    }
    /// SIGTERM and wait; says how it ended when that was not a clean exit.
    async fn stop(mut self) -> Option<String> {
        self.signal(rustix::process::Signal::TERM);
        match tokio::time::timeout(Duration::from_secs(30), self.0.wait()).await {
            Ok(Ok(status)) if status.success() => None,
            Ok(status) => Some(format!("asked to stop, the program ended with {status:?}")),
            Err(_) => {
                self.signal(rustix::process::Signal::KILL);
                Some("asked to stop, the program was still running after 30 s".into())
            }
        }
    }
    async fn kill(mut self) {
        self.signal(rustix::process::Signal::KILL);
        let _ = self.0.wait().await;
    }
    /// How the program ended, if it has.
    fn ended(&mut self) -> Option<String> {
        self.0
            .try_wait()
            .ok()
            .flatten()
            .map(|status| format!("{status:?}"))
    }
}

/// One installation as `connect init` leaves it, with a person, an assistant,
/// their room and a verified chat endpoint of the assistant.
struct Installation {
    _temp: tempfile::TempDir,
    state: PathBuf,
    operator: ApplicationClientConfig,
    person: String,
    assistant: String,
    conversation: String,
    assistant_participant: String,
}

impl Installation {
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let state = temp.path().join("installation");
        canonical_init::initialize_with_http(&state, true, free_port(), Some(free_port())).unwrap();
        let program = Program::serve(&state, None).await.unwrap();
        let operator =
            ApplicationClientConfig::load(&state.join("operator.application.toml")).unwrap();
        let mut admin = ApplicationClient::open(operator.clone()).await.unwrap();
        let person = admin.resolve("connect:reviews@local").await.unwrap().id;
        let ProvisioningOutcome::Identity {
            identity_id: assistant,
            ..
        } = admin
            .provision(ProvisioningCommand::Identity {
                operation_id: "route-assistant".into(),
                alias: "route-assistant".into(),
                kind: IdentityKind::Ai,
                display_name: None,
            })
            .await
            .unwrap()
        else {
            panic!("identity")
        };
        let mut create = connect_client::conversations::CreateRequest::persistent(vec![
            person.clone(),
            assistant.clone(),
        ]);
        create.tenant_id = Some("tnt_default".into());
        let room = CanonicalHttpClient::open(operator.clone())
            .await
            .unwrap()
            .create_conversation("route-room", create)
            .await
            .unwrap();
        let assistant_participant = room
            .participants
            .iter()
            .find(|p| p.identity_id == assistant)
            .unwrap()
            .participant_id
            .clone();
        let delegate = admin
            .issue_scoped_credential(CredentialIssueRequest {
                operation_id: "delegate-assistant".into(),
                identity_id: assistant.clone(),
                operations: vec!["send".into(), "history".into(), "context_view".into()],
                recipients: vec![person.clone(), assistant.clone()],
                expires_at: chrono::Utc::now().timestamp() + 600,
            })
            .await
            .unwrap();
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = admin
            .provision(ProvisioningCommand::Endpoint {
                operation_id: "endpoint-chat".into(),
                identity_id: assistant.clone(),
                device: DeviceSpec {
                    id: "chat-device".into(),
                    kind: "service".into(),
                    platform: "route-test".into(),
                },
                transport: EndpointTransport::VapiChat,
                address: ASSISTANT.into(),
                capabilities: vec!["messaging".into()],
                secret_ref: Some("ROUTE_TEST_VAPI".into()),
            })
            .await
            .unwrap()
        else {
            panic!("endpoint")
        };
        admin
            .provision(ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify-chat".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "local-stand-in".into(),
            })
            .await
            .unwrap();
        assert!(program.stop().await.is_none());
        let settings = format!(
            r#"
[provider_messages]
operator_credential_id = "{operator}"

[[provider_messages.accounts]]
connector = "vapi"
secret_reference = "ROUTE_TEST_VAPI"

[[provider_messages.endpoints]]
route_id = "assistant-chat"
connector = "vapi"
transport = "vapi-chat"
endpoint_id = "{endpoint_id}"
account_credential_id = "{operator}"
secret_reference = "ROUTE_TEST_VAPI"

[[provider_messages.routes]]
id = "assistant-chat"
connector = "vapi"
identity_id = "{assistant}"
credential_id = "{credential}"
conversation_id = "{conversation}"
target = "{ASSISTANT}"
incoming_to = "all"
enabled = true
"#,
            operator = delegate.issuer_credential_id,
            credential = delegate.credential_id,
            conversation = room.id,
        );
        let file = state.join("server.toml");
        let mut text = std::fs::read_to_string(&file).unwrap();
        text.push_str(&settings);
        std::fs::write(&file, text).unwrap();
        Self {
            _temp: temp,
            state,
            operator,
            person,
            assistant,
            conversation: room.id,
            assistant_participant,
        }
    }
    fn log(&self) -> String {
        let text = std::fs::read_to_string(self.state.with_extension("log")).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        lines[lines.len().saturating_sub(12)..].join(" | ")
    }
    /// The deliveries of the person's questions, as a key of the person reads
    /// them.
    async fn deliveries(
        &self,
        reader: &ApplicationClientConfig,
    ) -> Result<Vec<ProviderDelivery>, String> {
        let read = async {
            let mut client = ApplicationClient::open(reader.clone())
                .await
                .map_err(|e| e.to_string())?;
            let status = Operation::ProviderStatus {
                conversation_id: self.conversation.clone(),
            };
            match client
                .execute(status.try_into().map_err(|_| "status".to_owned())?)
                .await
            {
                Ok(Outcome::ProviderStatus { deliveries }) => Ok(deliveries),
                other => Err(format!("{other:?}")),
            }
        };
        tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .unwrap_or_else(|_| Err("no answer within 10 s".into()))
    }
}

/// The provider's stand-in: the n-th request gets the n-th scripted reply, and
/// every request is noted with the question it carries and when it came.
struct Stand {
    script: Vec<Scripted>,
    seen: Arc<Mutex<Vec<(Option<usize>, Instant)>>>,
}

/// The number in the first `question-<n>` of the text.
fn question_in(text: &str) -> Option<usize> {
    let rest = &text[text.find("question-")? + "question-".len()..];
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

impl Respond for Stand {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body = String::from_utf8_lossy(&request.body);
        // The newest question is the last one named in the request.
        let question = body
            .rmatch_indices("question-")
            .next()
            .and_then(|(at, _)| question_in(&body[at..]));
        let mut seen = self.seen.lock().unwrap();
        let scripted = &self.script[seen.len().min(self.script.len() - 1)];
        seen.push((question, Instant::now()));
        let template = match scripted.reply {
            Reply::Answer => ResponseTemplate::new(200).set_body_json(json!({
                "id": format!("chat-{}", seen.len()),
                "output": [{"role": "assistant", "content":
                    format!("answer-to-{}", question.map_or("nothing".into(), |n| n.to_string()))}]
            })),
            Reply::Broken => ResponseTemplate::new(500).set_body_string("stand-in is broken"),
            Reply::Busy => ResponseTemplate::new(429).set_body_string("slow down"),
            Reply::Garbled => ResponseTemplate::new(200).set_body_string("<html>not json</html>"),
        };
        template.set_delay(Duration::from_millis(scripted.delay_ms))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Finding {
    check: String,
    what: String,
}

fn trace() -> bool {
    std::env::var_os("CONNECT_FUZZ_TRACE").is_some()
}

async fn run(case: &Case) -> Vec<Finding> {
    let mut findings = Vec::new();
    let mut found = |check: &str, what: String| {
        findings.push(Finding {
            check: check.into(),
            what,
        })
    };
    let installation = Installation::new().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(header("authorization", "Bearer fake-vapi"))
        .and(path(format!("/assistant/{ASSISTANT}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": ASSISTANT,
            "model": {"messages": [{"role": "system", "content": "Context: {{connect_context}}"}]}
        })))
        .mount(&mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/chat"))
        .respond_with(Stand {
            script: case.script.clone(),
            seen: seen.clone(),
        })
        .mount(&mock)
        .await;
    let mut program = match Program::serve(&installation.state, Some(&mock.uri())).await {
        Ok(program) => program,
        Err(why) => {
            found("P1", format!("{why}: {}", installation.log()));
            return findings;
        }
    };
    let mut admin = ApplicationClient::open(installation.operator.clone())
        .await
        .unwrap();
    // Every key of the person, with the moment it ends.
    let mut keys = Vec::new();
    for (index, seconds) in case.keys.iter().enumerate() {
        let expires_at = chrono::Utc::now().timestamp() + seconds;
        let issued = admin
            .issue_scoped_credential(CredentialIssueRequest {
                operation_id: format!("key-{index}"),
                identity_id: installation.person.clone(),
                operations: vec!["send".into(), "history".into(), "context_view".into()],
                recipients: vec![installation.person.clone(), installation.assistant.clone()],
                expires_at,
            })
            .await
            .unwrap();
        let mut client = installation.operator.clone();
        client.credential = issued.credential.clone();
        // The key is good up to the end of that second.
        let ends = Instant::now() + Duration::from_secs((*seconds).max(0) as u64 + 1);
        keys.push((client, ends));
    }
    // A key of the same person that outlasts the case reads the outcomes.
    let reader = {
        let issued = admin
            .issue_scoped_credential(CredentialIssueRequest {
                operation_id: "key-reader".into(),
                identity_id: installation.person.clone(),
                operations: vec![
                    "send".into(),
                    "history".into(),
                    "context_view".into(),
                    "provider_status".into(),
                ],
                recipients: vec![installation.person.clone(), installation.assistant.clone()],
                expires_at: chrono::Utc::now().timestamp() + 3600,
            })
            .await
            .unwrap();
        let mut client = installation.operator.clone();
        client.credential = issued.credential.clone();
        client
    };
    let mut accepted = Vec::new();
    for (index, question) in case.questions.iter().enumerate() {
        if let Some((at, how)) = &case.restart {
            if *at == index {
                match how {
                    Restart::Stop => {
                        if let Some(why) = program.stop().await {
                            found("P1", format!("{why}: {}", installation.log()));
                        }
                    }
                    Restart::Kill => program.kill().await,
                }
                program = match Program::serve(&installation.state, Some(&mock.uri())).await {
                    Ok(program) => program,
                    Err(why) => {
                        found(
                            "P1",
                            format!("after a restart {why}: {}", installation.log()),
                        );
                        return findings;
                    }
                };
            }
        }
        tokio::time::sleep(Duration::from_millis(question.after_ms)).await;
        let (key, _) = &keys[question.key];
        let send = async {
            CanonicalHttpClient::open(key.clone())
                .await?
                .send_message(
                    &format!("say-{index}"),
                    &installation.conversation,
                    &format!("message-{index}"),
                    MessageDraft::text(
                        MessageAudience::Participants(vec![installation
                            .assistant_participant
                            .clone()]),
                        format!("question-{index}"),
                    ),
                )
                .await
        };
        let outcome = tokio::time::timeout(Duration::from_secs(15), send).await;
        if trace() {
            let told = match &outcome {
                Ok(Ok(_)) => "accepted".to_owned(),
                Ok(Err(error)) => format!("{error}"),
                Err(_) => "no answer".to_owned(),
            };
            eprintln!("fuzz question {index} with key {}: {told}", question.key);
        }
        match outcome {
            Ok(Ok(_)) => accepted.push(index),
            Ok(Err(ClientError::Application(_) | ClientError::Authentication)) => {}
            Ok(Err(error)) => {
                if let Some(status) = program.ended() {
                    found(
                        "P1",
                        format!(
                            "the program ended ({status}) at question {index}: {}",
                            installation.log()
                        ),
                    );
                    return findings;
                }
                found(
                    "P1",
                    format!("question {index} got no proper answer: {error}"),
                );
            }
            Err(_) => found("P1", format!("question {index} got no answer within 15 s")),
        }
    }
    // Quiet: every scripted delay has passed and nothing is in flight.
    let longest = case.script.iter().map(|s| s.delay_ms).max().unwrap_or(0);
    let until = Instant::now() + Duration::from_millis(longest) + Duration::from_secs(15);
    let mut deliveries = Vec::new();
    let mut unread;
    loop {
        match installation.deliveries(&reader).await {
            Ok(now) => {
                unread = None;
                let moving = now.iter().any(|d| d.state == "sending")
                    || (now.iter().any(|d| d.state == "pending")
                        && !now.iter().any(|d| d.state == "uncertain"))
                    || accepted.iter().any(|index| {
                        !now.iter()
                            .any(|d| d.message_id == format!("message-{index}"))
                    });
                deliveries = now;
                if !moving {
                    break;
                }
            }
            Err(why) => unread = Some(why),
        }
        if Instant::now() >= until {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // The provider's own answers come back after their scripted delays, also
    // those to questions whose delivery is settled already (a key that ended).
    // What the program does with such a late answer belongs to the case.
    let due = {
        let asked = seen.lock().unwrap();
        asked
            .iter()
            .enumerate()
            .map(|(n, (_, when))| {
                *when + Duration::from_millis(case.script[n.min(case.script.len() - 1)].delay_ms)
            })
            .max()
    };
    if let Some(due) = due {
        let wait = (due + Duration::from_secs(2)).saturating_duration_since(Instant::now());
        tokio::time::sleep(wait).await;
        if let Ok(now) = installation.deliveries(&reader).await {
            deliveries = now;
        }
    }
    if trace() {
        for d in &deliveries {
            eprintln!(
                "fuzz delivery {} {} {:?}",
                d.message_id, d.state, d.refusal_code
            );
        }
        eprintln!("fuzz provider saw {:?}", seen.lock().unwrap());
    }
    // P1: the program still runs and answers.
    if let Some(status) = program.ended() {
        found(
            "P1",
            format!(
                "the program ended by itself ({status}): {}",
                installation.log()
            ),
        );
        return findings;
    }
    if let Some(why) = unread {
        found("P1", format!("the delivery list could not be read: {why}"));
    }
    // P5: a later question from a good key is accepted.
    let later = async {
        CanonicalHttpClient::open(reader.clone())
            .await?
            .send_message(
                "say-later",
                &installation.conversation,
                "message-later",
                MessageDraft::text(
                    MessageAudience::Participants(vec![installation.assistant_participant.clone()]),
                    "the later one",
                ),
            )
            .await
    };
    match tokio::time::timeout(Duration::from_secs(15), later).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => found("P5", format!("a later question was not accepted: {error}")),
        Err(_) => found("P5", "a later question got no answer within 15 s".into()),
    }
    // P2: nothing is left in flight.
    let uncertain = deliveries.iter().any(|d| d.state == "uncertain");
    for d in &deliveries {
        let stuck = match d.state.as_str() {
            "sending" => true,
            "pending" => !uncertain,
            _ => false,
        };
        if stuck {
            found(
                "P2",
                format!(
                    "delivery of {} is still {} after every provider answer was due",
                    d.message_id, d.state
                ),
            );
        }
    }
    for index in &accepted {
        if !deliveries
            .iter()
            .any(|d| d.message_id == format!("message-{index}"))
        {
            found("P2", format!("accepted question {index} has no delivery"));
        }
    }
    // P3, P4: what the provider was asked.
    let asked = seen.lock().unwrap().clone();
    for index in 0..case.questions.len() {
        let times: Vec<Instant> = asked
            .iter()
            .filter(|(question, _)| *question == Some(index))
            .map(|(_, when)| *when)
            .collect();
        if times.len() > 1 {
            found(
                "P3",
                format!(
                    "the provider was asked {} times for question {index}",
                    times.len()
                ),
            );
        }
        let ends = keys[case.questions[index].key].1;
        if let Some(late) = times
            .iter()
            .find(|when| **when > ends + Duration::from_secs(1))
        {
            found(
                "P4",
                format!(
                    "question {index} reached the provider {:?} after its sender's key had ended",
                    late.duration_since(ends)
                ),
            );
        }
    }
    // P6: answers in the room.
    let history = async {
        CanonicalHttpClient::open(reader.clone())
            .await?
            .history(
                &installation.conversation,
                serde_json::from_value(json!({"limit":100})).unwrap(),
            )
            .await
    };
    match tokio::time::timeout(Duration::from_secs(10), history).await {
        Ok(Ok(page)) => {
            for index in 0..case.questions.len() {
                let answer = format!("answer-to-{index}");
                let times = page.messages.iter().filter(|m| m.body == answer).count();
                let state = deliveries
                    .iter()
                    .find(|d| d.message_id == format!("message-{index}"))
                    .map(|d| d.state.as_str());
                if times > 1 {
                    found(
                        "P6",
                        format!("the answer to question {index} is in the room {times} times"),
                    );
                }
                if times > 0 && matches!(state, Some("failed" | "uncertain") | None) {
                    found(
                        "P6",
                        format!(
                            "the answer to question {index} is in the room, its delivery reads {state:?}"
                        ),
                    );
                }
            }
        }
        other => found(
            "P1",
            format!(
                "the room's history could not be read: {:?}",
                other.map(|r| r.map(|_| ()))
            ),
        ),
    }
    if let Some(why) = program.stop().await {
        found("P1", format!("{why}: {}", installation.log()));
    }
    findings
}

fn env_number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(default)
}

fn out_dir() -> PathBuf {
    std::env::var_os("CONNECT_FUZZ_OUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/fuzz-findings"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "exploration; run with --ignored"]
async fn explore() {
    let cases: Vec<(String, Case)> = match std::env::var_os("CONNECT_FUZZ_REPLAY") {
        Some(file) => {
            let text = std::fs::read_to_string(&file).unwrap();
            vec![("replay".into(), serde_json::from_str(&text).unwrap())]
        }
        None => {
            let first = env_number("CONNECT_FUZZ_SEED", 1);
            (first..first + env_number("CONNECT_FUZZ_CASES", 5))
                .map(|seed| (format!("seed{seed}"), generate(seed)))
                .collect()
        }
    };
    let mut total = 0;
    for (label, case) in cases {
        let started = Instant::now();
        let findings = run(&case).await;
        eprintln!(
            "FUZZ PROVIDERS {label}: {} findings in {:?}",
            findings.len(),
            started.elapsed()
        );
        if findings.is_empty() {
            continue;
        }
        total += findings.len();
        let dir = out_dir();
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join(format!("providers-{label}-{}.json", findings[0].check));
        std::fs::write(&file, serde_json::to_string_pretty(&case).unwrap()).unwrap();
        for finding in &findings {
            eprintln!("FUZZ FINDING {label} {} {}", finding.check, finding.what);
        }
        eprintln!("FUZZ REPLAY {}", file.display());
    }
    assert_eq!(
        total,
        0,
        "{total} findings; replay files are in {:?}",
        out_dir()
    );
}

/// The hand-found case, kept as a fixed seedless case: a key that lasts three
/// seconds asks, the provider answers after five, another key asks later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_that_ends_during_a_slow_answer_leaves_the_program_running() {
    let case = Case {
        format: 1,
        seed: 0,
        script: vec![
            Scripted {
                delay_ms: 5000,
                reply: Reply::Answer,
            },
            Scripted {
                delay_ms: 100,
                reply: Reply::Answer,
            },
        ],
        keys: vec![3, 600],
        questions: vec![
            Question {
                key: 0,
                after_ms: 0,
            },
            Question {
                key: 1,
                after_ms: 500,
            },
        ],
        restart: None,
    };
    let findings = run(&case).await;
    assert!(findings.is_empty(), "{findings:?}");
}

#[test]
fn the_generator_is_a_function_of_the_seed_and_varies() {
    assert_eq!(generate(7), generate(7));
    let cases: Vec<Case> = (1..60).map(generate).collect();
    assert!(cases.iter().any(|case| case.restart.is_some()));
    assert!(cases.iter().any(|case| case.keys.iter().any(|s| *s < 600)));
    assert!(cases
        .iter()
        .any(|case| case.script.iter().any(|s| s.reply != Reply::Answer)));
    assert_eq!(question_in("x question-12 y"), Some(12));
}
